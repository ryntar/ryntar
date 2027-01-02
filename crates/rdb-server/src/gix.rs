//! Spatial index of `geo_point` fields (plan task 9.1): every point of a segment's `geo_point` field as an entry
//! (key, row) of a value index (`vix.rs`) in a file of its own, `{base}.{tag}gx{col}` (`col`: the field's
//! latitude column; the longitude is `col + 1`), keyed by the Morton code of the point in Lucene's 32-bit
//! encoding ([`key`]). The value index gives everything a points tree needs: entries sorted by key in leaves of
//! 512 with bit-packed rows, O(log) counts of any key range, rows of key ranges added to a bitmap in bulk.
//!
//! **Keys.** The latitude and longitude encodings (`geo::encode`, the values every geo comparison of the server
//! quantizes to), offset to unsigned, interleaved bit by bit with the longitude bit first: a key range
//! `[p << (64 − L), (p + 1) << (64 − L))` is a quadtree cell, a rectangle in encoded space, and a geohash cell of
//! `n` characters is the key prefix of `5n` bits. Keys are stored as `(m ^ 1 << 63) as i64` so that signed key
//! order is the code's unsigned order.
//!
//! **Search** ([`search`]). A region ([`Region`]) relates a cell (a rectangle in encoded space) to itself
//! (disjoint, within, crossing) and classifies one encoded point (in, out, or "maybe": the answer depends on
//! the exact coordinates the column holds, which the caller then reads). The search walks the quadtree from the
//! root, two bits (one longitude, one latitude) per level: an empty or disjoint cell is skipped, a cell within
//! the region contributes its key range, a crossing cell is split until it holds at most [`SCAN`] entries,
//! whose points are then classified one by one. Regions are conservative: "within" and "in" are given only when
//! every point the encoded cell can stand for (with a step of slack for rounding) satisfies the query predicate
//! exactly as the legacy evaluation computes it; anything uncertain is "crosses" or "maybe".
//!
//! **Files.** Written at flush and at merge from the columns of the new segment (both columns and their
//! multi-value structures: the further points of a row are in the `.mv` structures of both columns, in the same
//! order), through the value index's sorter and writer. A segment written before this part has no file: its
//! queries read the columns (`exec::leaf_geo`) until it is merged; nothing is written into a published segment
//! at open. A merged segment whose file is missing gets it before publication.

use crate::col::Col;
use crate::error::EsResult;
use crate::geo;
use crate::index::Seg;
use crate::mapping::{FType, FieldDef};
use crate::multival::{MultiCol, MvVals};
use crate::segparts::{BuildCx, MergeCx, PartOut, Rebuild, RebuildCx, SegPart};
use crate::vix::{ValueIndex, VxKind, VxWriter};
use crate::vixpart::Sorter;
use rdb_common::sync::Arc;
use rdb_format::storage::Storage;
use rdb_format::SegmentReader;

/// Crossing cells with at most this many entries are classified point by point (tests: small, so that small
/// segments have cells within and crossing regions).
#[cfg(not(test))]
pub const SCAN: u64 = 64;
#[cfg(test)]
pub const SCAN: u64 = 4;
/// Marks a geo index in the segment's cache of value indexes (keyed by column).
const CACHE_FLAG: u32 = 1 << 31;
const SIGN: u64 = 1 << 63;

// ---------------------------------------------------------------------------------------------------------------
// Keys

#[inline]
fn spread(x: u32) -> u64 {
    let mut v = x as u64;
    v = (v | v << 16) & 0x0000_FFFF_0000_FFFF;
    v = (v | v << 8) & 0x00FF_00FF_00FF_00FF;
    v = (v | v << 4) & 0x0F0F_0F0F_0F0F_0F0F;
    v = (v | v << 2) & 0x3333_3333_3333_3333;
    (v | v << 1) & 0x5555_5555_5555_5555
}

#[inline]
fn squash(v: u64) -> u32 {
    let mut v = v & 0x5555_5555_5555_5555;
    v = (v | v >> 1) & 0x3333_3333_3333_3333;
    v = (v | v >> 2) & 0x0F0F_0F0F_0F0F_0F0F;
    v = (v | v >> 4) & 0x00FF_00FF_00FF_00FF;
    v = (v | v >> 8) & 0x0000_FFFF_0000_FFFF;
    ((v | v >> 16) & 0xFFFF_FFFF) as u32
}

/// The key of an encoded point (latitude, longitude).
#[inline]
pub fn key(lat: i32, lon: i32) -> i64 {
    let m = spread(lat as u32 ^ 0x8000_0000) | spread(lon as u32 ^ 0x8000_0000) << 1;
    (m ^ SIGN) as i64
}

/// The encoded point (latitude, longitude) of a key.
#[inline]
pub fn point(k: i64) -> (i32, i32) {
    let m = k as u64 ^ SIGN;
    ((squash(m) ^ 0x8000_0000) as i32, (squash(m >> 1) ^ 0x8000_0000) as i32)
}

/// A rectangle in encoded space, bounds included.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cell {
    pub lat0: i32,
    pub lat1: i32,
    pub lon0: i32,
    pub lon1: i32,
}

impl Cell {
    /// The cell of the first `level` bits (even, at most 64) of the Morton code `prefix` (in the low bits), and
    /// its key range.
    pub(crate) fn of(level: u32, prefix: u64) -> (Cell, i64, i64) {
        let (lo, hi) = if level == 0 {
            (0u64, u64::MAX)
        } else if level >= 64 {
            (prefix, prefix)
        } else {
            let lo = prefix << (64 - level);
            (lo, lo | (u64::MAX >> level))
        };
        let dec = |u: u32| (u ^ 0x8000_0000) as i32;
        let c = Cell {
            lat0: dec(squash(lo)),
            lat1: dec(squash(hi)),
            lon0: dec(squash(lo >> 1)),
            lon1: dec(squash(hi >> 1)),
        };
        (c, (lo ^ SIGN) as i64, (hi ^ SIGN) as i64)
    }

    /// The degrees every point encoded into this cell can have: (south, north, west, east), with one step of
    /// slack on each side for the rounding of the encoding.
    pub fn degrees(&self) -> (f64, f64, f64, f64) {
        (
            (self.lat0 as f64 - 1.0) * geo::LAT_STEP,
            (self.lat1 as f64 + 2.0) * geo::LAT_STEP,
            (self.lon0 as f64 - 1.0) * geo::LON_STEP,
            (self.lon1 as f64 + 2.0) * geo::LON_STEP,
        )
    }

    /// The cell of one encoded point.
    #[inline]
    pub fn point(lat: i32, lon: i32) -> Cell {
        Cell {
            lat0: lat,
            lat1: lat,
            lon0: lon,
            lon1: lon,
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Regions

/// How a cell relates to a region.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rel {
    /// no point of the cell is in the region
    Disjoint,
    /// every point of the cell is in the region
    Within,
    /// not known for every point
    Crosses,
}

/// How one encoded point relates to a region.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hit {
    In,
    Out,
    /// depends on the exact coordinates (read them from the columns)
    Maybe,
}

/// A query region over encoded points (see the module documentation).
pub trait Region: Sync {
    fn relate(&self, c: &Cell) -> Rel;
    fn test(&self, lat: i32, lon: i32) -> Hit;
}

/// Encoded rectangles: `geo_bounding_box` (two longitude ranges across the date line) and `geohash`/`geotile`
/// cells, exactly as the legacy comparisons on the encoded point.
pub struct BoxRegion {
    lat: (i64, i64),
    lons: Vec<(i64, i64)>,
}

impl BoxRegion {
    /// `geo::point_in_box(.., top, left, bottom, right)` over encoded points.
    pub fn bbox(top: f64, left: f64, bottom: f64, right: f64) -> BoxRegion {
        let lat = (geo::enc_lat(bottom), geo::enc_lat(top));
        let (w, e) = (geo::enc_lon(left), geo::enc_lon(right));
        let lons = if left <= right {
            vec![(w, e)]
        } else {
            vec![(w, i64::MAX), (i64::MIN, e)]
        };
        BoxRegion { lat, lons }
    }

    /// `GridCell::holds(rect, ..)` with `rect` = (min_lat, max_lat, min_lon, max_lon).
    pub fn rect(r: (i64, i64, i64, i64)) -> BoxRegion {
        BoxRegion {
            lat: (r.0, r.1),
            lons: vec![(r.2, r.3)],
        }
    }
}

impl Region for BoxRegion {
    fn relate(&self, c: &Cell) -> Rel {
        let (a, b) = (c.lat0 as i64, c.lat1 as i64);
        if b < self.lat.0 || a > self.lat.1 {
            return Rel::Disjoint;
        }
        let lat_in = a >= self.lat.0 && b <= self.lat.1;
        let (w, e) = (c.lon0 as i64, c.lon1 as i64);
        let mut any = false;
        for &(x, y) in &self.lons {
            if w >= x && e <= y && lat_in {
                return Rel::Within;
            }
            any |= !(e < x || w > y);
        }
        if any {
            Rel::Crosses
        } else {
            Rel::Disjoint
        }
    }

    #[inline]
    fn test(&self, lat: i32, lon: i32) -> Hit {
        let (la, lo) = (lat as i64, lon as i64);
        if la >= self.lat.0 && la <= self.lat.1 && self.lons.iter().any(|&(x, y)| lo >= x && lo <= y) {
            Hit::In
        } else {
            Hit::Out
        }
    }
}

/// Smallest angle (radians) between (lat, lon) and any point of the box (south, north, west, east) in degrees.
pub(crate) fn min_angle(lat: f64, lon: f64, s: f64, n: f64, w: f64, e: f64) -> f64 {
    if lon >= w && lon <= e {
        return if lat < s {
            (s - lat).to_radians()
        } else if lat > n {
            (lat - n).to_radians()
        } else {
            0.0
        };
    }
    // nearest on one of the meridian edges: cos d = A sin φ + B cos φ = |(A, B)| cos(φ − φ0)
    let (p0, p1) = (s.to_radians(), n.to_radians());
    let a = lat.to_radians().sin();
    let mut best = std::f64::consts::PI;
    for edge in [w, e] {
        let b = lat.to_radians().cos() * (edge - lon).to_radians().cos();
        let phi0 = a.atan2(b);
        let gap = |x: f64| {
            let d = (x - phi0).rem_euclid(2.0 * std::f64::consts::PI);
            d.min(2.0 * std::f64::consts::PI - d)
        };
        let phi = if phi0 >= p0 && phi0 <= p1 {
            phi0
        } else if gap(p0) <= gap(p1) {
            p0
        } else {
            p1
        };
        let cosd = a * phi.sin() + b * phi.cos();
        best = best.min(cosd.clamp(-1.0, 1.0).acos());
    }
    best
}

/// An upper bound of the angle (radians) between (lat, lon) and any point of the box: to the box's center, then
/// along the center's parallel and a meridian.
pub(crate) fn max_angle(lat: f64, lon: f64, s: f64, n: f64, w: f64, e: f64) -> f64 {
    let (ml, mo) = ((s + n) / 2.0, (w + e) / 2.0);
    let to_center = geo::haversine_m(lat, lon, ml, mo) / geo::EARTH_MEAN_RADIUS_M;
    to_center + ((n - s) / 2.0).to_radians() + ml.to_radians().cos().abs() * ((e - w) / 2.0).to_radians()
}

/// The points in a circle (`geo::in_circle`), whose latitude is within `band` of the center's. Its rounding is less than
/// the meter on both sides of the edge within which a point is uncertain.
pub struct CircleRegion {
    lat: f64,
    lon: f64,
    meters: f64,
    band: f64,
    tol: f64,
    /// a bound (degrees) on the longitude difference of a point within the circle (`INFINITY`: none)
    lon_band: f64,
    /// `cos` of the center's latitude in radians, as `geo::haversine_m` computes it
    cos_lat: f64,
    /// bounds on the haversine term `a` of `geo::haversine_m` (d = 2R·asin(√a)) below which a point is surely
    /// nearer than `meters - tol` and above which it is surely farther than `meters + tol` (`NAN`: unused)
    a_in: f64,
    a_out: f64,
}

impl CircleRegion {
    pub fn new(lat: f64, lon: f64, meters: f64, band: f64) -> CircleRegion {
        let tol = 1.0 + meters * 1e-9;
        // on the sphere the points within angle ρ of a center at latitude φ differ in longitude by at most
        // asin(sin ρ / cos φ) (with a margin)
        let rho = (meters + tol) / geo::EARTH_MEAN_RADIUS_M;
        let x = rho.sin() / lat.to_radians().cos();
        let lon_band = if rho < 1.0 && x < 0.9 {
            x.asin().to_degrees() * 1.01 + 1e-6
        } else {
            f64::INFINITY
        };
        // d ≤ x ⟺ a ≤ sin²(x / 2R) while x / 2R < π/2; the margins dwarf the rounding of sqrt and asin
        let hav = |x: f64| {
            let h = x / (2.0 * geo::EARTH_MEAN_RADIUS_M);
            if x > 0.0 && h < 1.5 {
                h.sin().powi(2)
            } else {
                f64::NAN
            }
        };
        CircleRegion {
            lat,
            lon,
            meters,
            band,
            tol,
            lon_band,
            cos_lat: lat.to_radians().cos(),
            a_in: hav(meters - tol) * (1.0 - 1e-9),
            a_out: hav(meters + tol) * (1.0 + 1e-9),
        }
    }
}

impl Region for CircleRegion {
    fn relate(&self, c: &Cell) -> Rel {
        let (s, n, w, e) = c.degrees();
        if n < self.lat - self.band || s > self.lat + self.band {
            return Rel::Disjoint;
        }
        let r = geo::EARTH_MEAN_RADIUS_M;
        if min_angle(self.lat, self.lon, s, n, w, e) * r > self.meters + self.tol {
            return Rel::Disjoint;
        }
        let band_in = s >= self.lat - self.band + 1e-9 && n <= self.lat + self.band - 1e-9;
        if band_in && max_angle(self.lat, self.lon, s, n, w, e) * r + self.tol < self.meters {
            return Rel::Within;
        }
        Rel::Crosses
    }

    #[inline]
    fn test(&self, lat: i32, lon: i32) -> Hit {
        let (s, n, _, _) = Cell::point(lat, lon).degrees();
        if n < self.lat - self.band || s > self.lat + self.band {
            return Hit::Out;
        }
        let la = (lat as f64 + 0.5) * geo::LAT_STEP;
        let lo = (lon as f64 + 0.5) * geo::LON_STEP;
        let dlon = (lo - self.lon).abs();
        if dlon.min(360.0 - dlon) > self.lon_band {
            return Hit::Out;
        }
        let band_in = s >= self.lat - self.band + 1e-9 && n <= self.lat + self.band - 1e-9;
        // the haversine term of `geo::haversine_m`, decided without its arcsine when far from both bounds
        let dp = (la - self.lat).to_radians();
        let dl = (lo - self.lon).to_radians();
        let a = (dp / 2.0).sin().powi(2) + self.cos_lat * la.to_radians().cos() * (dl / 2.0).sin().powi(2);
        if a > self.a_out {
            return Hit::Out;
        }
        if a < self.a_in {
            return if band_in { Hit::In } else { Hit::Maybe };
        }
        let d = geo::haversine_m(self.lat, self.lon, la, lo);
        if d > self.meters + self.tol {
            return Hit::Out;
        }
        if d < self.meters - self.tol && band_in {
            return Hit::In;
        }
        Hit::Maybe
    }
}

/// Points of polygons with holes (`geo::point_in_shape` behind the shape's bounding box), lines and points of
/// a shape included: the legacy `geo_shape` predicate on a `geo_point` field. A cell no edge comes near has one
/// answer for all its points: that of its center.
pub struct PolyRegion(std::sync::Arc<geo::Outline>);

/// Margin in degrees beyond the slack of a cell within which an edge makes the cell uncertain.
const EDGE_MARGIN: f64 = 1e-9;

impl PolyRegion {
    pub fn new(outline: std::sync::Arc<geo::Outline>) -> PolyRegion {
        PolyRegion(outline)
    }

    /// Whether some edge meets the box (south, north, west, east) widened by the margin.
    fn edge_near(&self, s: f64, n: f64, w: f64, e: f64) -> bool {
        let (s, n, w, e) = (s - EDGE_MARGIN, n + EDGE_MARGIN, w - EDGE_MARGIN, e + EDGE_MARGIN);
        self.0.any_near(s, n, |a, b| seg_meets_box(a, b, w, e, s, n))
    }

    fn classify(&self, s: f64, n: f64, w: f64, e: f64) -> Option<bool> {
        let (a, b, c, d) = self.0.bbox;
        if n < a - EDGE_MARGIN || s > b + EDGE_MARGIN || e < c - EDGE_MARGIN || w > d + EDGE_MARGIN {
            return Some(false);
        }
        if self.edge_near(s, n, w, e) {
            return None;
        }
        let (la, lo) = ((s + n) / 2.0, (w + e) / 2.0);
        Some(self.0.holds(la, lo))
    }
}

/// Whether the segment a-b ((x, y) = (lon, lat)) meets the box [x0, x1] × [y0, y1] (Liang–Barsky).
fn seg_meets_box(a: (f64, f64), b: (f64, f64), x0: f64, x1: f64, y0: f64, y1: f64) -> bool {
    if a.0.max(b.0) < x0 || a.0.min(b.0) > x1 || a.1.max(b.1) < y0 || a.1.min(b.1) > y1 {
        return false;
    }
    let (dx, dy) = (b.0 - a.0, b.1 - a.1);
    let (mut t0, mut t1) = (0.0f64, 1.0f64);
    for (p, q) in [(-dx, a.0 - x0), (dx, x1 - a.0), (-dy, a.1 - y0), (dy, y1 - a.1)] {
        if p == 0.0 {
            if q < 0.0 {
                return false;
            }
        } else {
            let r = q / p;
            if p < 0.0 {
                t0 = t0.max(r);
            } else {
                t1 = t1.min(r);
            }
            if t0 > t1 {
                return false;
            }
        }
    }
    true
}

impl Region for PolyRegion {
    fn relate(&self, c: &Cell) -> Rel {
        let (s, n, w, e) = c.degrees();
        match self.classify(s, n, w, e) {
            Some(true) => Rel::Within,
            Some(false) => Rel::Disjoint,
            None => Rel::Crosses,
        }
    }

    #[inline]
    fn test(&self, lat: i32, lon: i32) -> Hit {
        let (s, n, w, e) = Cell::point(lat, lon).degrees();
        match self.classify(s, n, w, e) {
            Some(true) => Hit::In,
            Some(false) => Hit::Out,
            None => Hit::Maybe,
        }
    }
}

/// The points whose doc-value coordinates lie in an H3 cell (the legacy `geo_grid` predicate with `geohex`:
/// `quantize`, then `to_cell` at the cell's resolution), exact per point. Cells are bounded by caps around the
/// cell's center: points farther than the outer cap are out, cells inside the inner cap are within (the
/// factors are checked against `to_cell` by the tests below).
pub struct HexRegion {
    cell: h3o::CellIndex,
    res: h3o::Resolution,
    lat: f64,
    lon: f64,
    outer: f64,
    inner: f64,
    /// the cell's boundary as a ring in degrees ((lon, lat), closed), when it is a plain polygon there (not
    /// across the antimeridian, away from the poles): its edges, great-circle arcs, are cut into short
    /// pieces that stay within `margin` degrees of the arcs
    ring: Option<Vec<(f64, f64)>>,
    /// (min_lat, max_lat, min_lon, max_lon) of `ring`
    bbox: (f64, f64, f64, f64),
    margin: f64,
}

/// Pieces an edge of a cell's boundary is cut into.
const HEX_PIECES: usize = 32;

/// The unit vector of a point in degrees.
fn unit(lat: f64, lon: f64) -> [f64; 3] {
    let (y, x) = (lat.to_radians(), lon.to_radians());
    [y.cos() * x.cos(), y.cos() * x.sin(), y.sin()]
}

/// The point in degrees (lat, lon) of a vector.
fn degrees_of(v: [f64; 3]) -> (f64, f64) {
    let h = (v[0] * v[0] + v[1] * v[1]).sqrt();
    (v[2].atan2(h).to_degrees(), v[1].atan2(v[0]).to_degrees())
}

/// The point a fraction `t` along the great-circle arc a-b.
fn along(a: [f64; 3], b: [f64; 3], t: f64) -> [f64; 3] {
    let dot = (a[0] * b[0] + a[1] * b[1] + a[2] * b[2]).clamp(-1.0, 1.0);
    let w = dot.acos();
    if w < 1e-15 {
        return a;
    }
    let (p, q) = (((1.0 - t) * w).sin() / w.sin(), (t * w).sin() / w.sin());
    [p * a[0] + q * b[0], p * a[1] + q * b[1], p * a[2] + q * b[2]]
}

/// The distance in the plane of degrees from point `p` to the segment a-b.
fn to_segment(p: (f64, f64), a: (f64, f64), b: (f64, f64)) -> f64 {
    let (dx, dy) = (b.0 - a.0, b.1 - a.1);
    let len = dx * dx + dy * dy;
    let t = if len == 0.0 {
        0.0
    } else {
        (((p.0 - a.0) * dx + (p.1 - a.1) * dy) / len).clamp(0.0, 1.0)
    };
    ((a.0 + t * dx - p.0).powi(2) + (a.1 + t * dy - p.1).powi(2)).sqrt()
}

impl HexRegion {
    pub fn new(cell: h3o::CellIndex) -> HexRegion {
        let c = h3o::LatLng::from(cell);
        let (lat, lon) = (c.lat(), c.lng());
        let (mut lo, mut hi) = (f64::INFINITY, 0.0f64);
        let verts: Vec<(f64, f64)> = cell.boundary().iter().map(|v| (v.lat(), v.lng())).collect();
        for &(y, x) in &verts {
            let d = geo::haversine_m(lat, lon, y, x);
            lo = lo.min(d);
            hi = hi.max(d);
        }
        let mut r = HexRegion {
            cell,
            res: cell.resolution(),
            lat,
            lon,
            outer: hi * 1.25 + 1000.0,
            inner: (lo * 0.7 - 1000.0).max(0.0),
            ring: None,
            bbox: (0.0, 0.0, 0.0, 0.0),
            margin: 0.0,
        };
        let plain = verts.len() >= 3
            && verts.iter().all(|&(y, _)| y.abs() < 80.0)
            && verts
                .iter()
                .zip(verts.iter().cycle().skip(1))
                .all(|(a, b)| (a.1 - b.1).abs() < 90.0);
        if plain {
            let mut ring: Vec<(f64, f64)> = Vec::with_capacity(verts.len() * HEX_PIECES + 1);
            let mut dev = 0.0f64;
            for i in 0..verts.len() {
                let (a, b) = (verts[i], verts[(i + 1) % verts.len()]);
                let (ua, ub) = (unit(a.0, a.1), unit(b.0, b.1));
                for k in 0..HEX_PIECES {
                    let (t0, t1) = (k as f64 / HEX_PIECES as f64, (k + 1) as f64 / HEX_PIECES as f64);
                    let p0 = degrees_of(along(ua, ub, t0));
                    let p1 = degrees_of(along(ua, ub, t1));
                    ring.push((p0.1, p0.0));
                    // how far the arc strays from the piece
                    for j in 1..8 {
                        let m = degrees_of(along(ua, ub, t0 + (t1 - t0) * j as f64 / 8.0));
                        dev = dev.max(to_segment((m.1, m.0), (p0.1, p0.0), (p1.1, p1.0)));
                    }
                }
            }
            ring.push(ring[0]);
            let fold =
                |(a, b, c, d): (f64, f64, f64, f64), &(x, y): &(f64, f64)| (a.min(y), b.max(y), c.min(x), d.max(x));
            r.bbox = ring.iter().fold((f64::MAX, f64::MIN, f64::MAX, f64::MIN), fold);
            r.margin = dev * 4.0 + 1e-6;
            r.ring = Some(ring);
        }
        r
    }

    /// From the ring: the box (south, north, west, east) lies inside the cell (`Some(true)`), outside it
    /// (`Some(false)`), or near its boundary (`None`, also without a ring).
    fn classify(&self, s: f64, n: f64, w: f64, e: f64) -> Option<bool> {
        let ring = self.ring.as_ref()?;
        let m = self.margin;
        let (a, b, c, d) = self.bbox;
        if n < a - m || s > b + m || e < c - m || w > d + m {
            return Some(false);
        }
        let (s, n, w, e) = (s - m, n + m, w - m, e + m);
        if ring.windows(2).any(|p| seg_meets_box(p[0], p[1], w, e, s, n)) {
            return None;
        }
        Some(geo::point_in_ring((w + e) / 2.0, (s + n) / 2.0, ring))
    }
}

impl Region for HexRegion {
    fn relate(&self, c: &Cell) -> Rel {
        let (s, n, w, e) = c.degrees();
        let r = geo::EARTH_MEAN_RADIUS_M;
        if min_angle(self.lat, self.lon, s, n, w, e) * r > self.outer {
            return Rel::Disjoint;
        }
        if max_angle(self.lat, self.lon, s, n, w, e) * r < self.inner {
            return Rel::Within;
        }
        match self.classify(s, n, w, e) {
            Some(true) => Rel::Within,
            Some(false) => Rel::Disjoint,
            None => Rel::Crosses,
        }
    }

    #[inline]
    fn test(&self, lat: i32, lon: i32) -> Hit {
        let (la, lo) = (lat as f64 * geo::LAT_STEP, lon as f64 * geo::LON_STEP);
        if h3o::LatLng::new(la, lo).is_ok_and(|p| p.to_cell(self.res) == self.cell) {
            Hit::In
        } else {
            Hit::Out
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Search

/// What [`search`] found: key ranges whose entries all match, and single entries.
#[derive(Debug, Default)]
pub struct Found {
    /// ascending, disjoint key ranges of cells within the region
    pub ranges: Vec<(i64, i64)>,
    /// entries in `ranges`
    pub range_entries: u64,
    /// rows of single entries in the region (unordered, a row may repeat)
    pub hits: Vec<u32>,
    /// totals of the encoded latitudes and longitudes of `hits`
    pub hit_sums: (i64, i64),
    /// rows of single entries that need the row's exact coordinates (unordered, may repeat)
    pub maybe: Vec<u32>,
}

impl Found {
    /// Entries known to match.
    pub fn entries(&self) -> u64 {
        self.range_entries + self.hits.len() as u64
    }
}

/// An estimate of the entries of `vx` in the region from the cells of a few levels: the entries of cells
/// within it, and those of the cells across its edge where the descent stopped (at most about `budget`
/// cells per level).
pub fn estimate(vx: &ValueIndex, r: &dyn Region, budget: usize) -> (u64, u64) {
    let (mut sure, mut across) = (0u64, 0u64);
    let mut level_cells: Vec<(u32, u64)> = vec![(0, 0)];
    while !level_cells.is_empty() {
        let mut next = Vec::new();
        let last = level_cells.len() * 4 > budget;
        for (level, prefix) in level_cells {
            let (cell, lo, hi) = Cell::of(level, prefix);
            let n = vx.count(Some(lo), Some(hi));
            if n == 0 {
                continue;
            }
            match r.relate(&cell) {
                Rel::Disjoint => {}
                Rel::Within => sure += n,
                Rel::Crosses if last || level >= 64 || n <= SCAN => across += n,
                Rel::Crosses => next.extend((0..4u64).map(|q| (level + 2, prefix << 2 | q))),
            }
        }
        level_cells = next;
    }
    (sure, across)
}

/// The entries of `vx` in the region (see the module documentation).
pub fn search(vx: &ValueIndex, r: &dyn Region) -> Found {
    let mut f = Found::default();
    // (level, prefix, entries before the cell, entries in it): a cell's children are counted from the
    // ranks of their three inner bounds
    let mut stack: Vec<(u32, u64, u64, u64)> = vec![(0, 0, 0, vx.count(None, None))];
    while let Some((level, prefix, before, n)) = stack.pop() {
        if n == 0 {
            continue;
        }
        crate::util::paced(64);
        let (cell, lo, hi) = Cell::of(level, prefix);
        match r.relate(&cell) {
            Rel::Disjoint => {}
            Rel::Within => {
                match f.ranges.last_mut() {
                    Some(last) if last.1.checked_add(1) == Some(lo) => last.1 = hi,
                    _ => f.ranges.push((lo, hi)),
                }
                f.range_entries += n;
            }
            // (one point, which any number of rows may have)
            Rel::Crosses if level >= 64 => {
                let (la, lon) = point(lo);
                match r.test(la, lon) {
                    Hit::In => {
                        match f.ranges.last_mut() {
                            Some(last) if last.1.checked_add(1) == Some(lo) => last.1 = hi,
                            _ => f.ranges.push((lo, hi)),
                        }
                        f.range_entries += n;
                    }
                    Hit::Out => {}
                    Hit::Maybe => vx.for_each(lo, hi, |_, row| {
                        crate::util::paced(1);
                        f.maybe.push(row);
                    }),
                }
            }
            Rel::Crosses if n <= SCAN => vx.for_each(lo, hi, |k, row| {
                let (la, lo) = point(k);
                match r.test(la, lo) {
                    Hit::In => {
                        f.hits.push(row);
                        f.hit_sums.0 += la as i64;
                        f.hit_sums.1 += lo as i64;
                    }
                    Hit::Out => {}
                    Hit::Maybe => f.maybe.push(row),
                }
            }),
            Rel::Crosses => {
                let mut ranks = [before, 0, 0, 0, before + n];
                for (c, r) in ranks.iter_mut().enumerate().take(4).skip(1) {
                    *r = vx.rank(Cell::of(level + 2, prefix << 2 | c as u64).1);
                }
                // children in reverse key order: the stack visits them in key order
                for c in (0..4usize).rev() {
                    stack.push((
                        level + 2,
                        prefix << 2 | c as u64,
                        ranks[c],
                        ranks[c + 1].saturating_sub(ranks[c]),
                    ));
                }
            }
        }
    }
    f
}

// ---------------------------------------------------------------------------------------------------------------
// The part

fn ext(col: u32) -> String {
    format!("gx{col}")
}

/// Path of the geo index of the field whose latitude column is `col`.
pub fn path_of(seg: &Seg, col: u32) -> String {
    format!("{}.{}", seg.base, seg.suffix(&ext(col)))
}

/// The geo index of the `geo_point` field whose latitude column is `col` (opened once, then cached in the
/// segment). `None`: no row of the segment has a point, or the segment was written before geo indexes.
pub fn open(seg: &Seg, col: u32) -> EsResult<Option<Arc<ValueIndex>>> {
    seg.reads(col, crate::usage::POINTS);
    let ck = col | CACHE_FLAG;
    if let Some(v) = seg.vix_cache.lock().unwrap_or_else(|e| e.into_inner()).get(&ck) {
        return Ok(v.clone());
    }
    let path = path_of(seg, col);
    let v = if seg.storage().exists(&path)? {
        Some(Arc::new(ValueIndex::open(seg.storage(), &path)?))
    } else {
        None
    };
    let mut c = seg.vix_cache.lock().unwrap_or_else(|e| e.into_inner());
    Ok(c.entry(ck).or_insert(v).clone())
}

/// The latitude columns of the `geo_point` fields a segment has, ascending.
fn columns(defs: &[FieldDef], reader: &SegmentReader) -> Vec<u32> {
    let mut out: Vec<u32> = defs
        .iter()
        .filter(|d| matches!(d.ty, FType::GeoPoint))
        .filter(|d| reader.column_type(d.col).is_some() && reader.column_type(d.col + 1).is_some())
        .map(|d| d.col)
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

#[inline]
fn bit(valid: &[u64], i: usize) -> bool {
    valid.get(i / 64).is_some_and(|w| w >> (i % 64) & 1 == 1)
}

/// Writes the geo index of the field at `col` from the segment's columns (`reader`, `rows`) and multi-value
/// structures, to `path`. Nothing is written when no row has a point.
fn derive(
    storage: &Arc<dyn Storage>,
    path: &str,
    reader: &Arc<SegmentReader>,
    rows: u32,
    col: u32,
    mlat: Option<&MultiCol>,
    mlon: Option<&MultiCol>,
) -> EsResult<()> {
    let (Some(la), Some(lo)) = (
        Col::from_reader(reader, col, rows)?,
        Col::from_reader(reader, col + 1, rows)?,
    ) else {
        return Ok(());
    };
    let mut s = Sorter::new(storage, path);
    let (mut lav, mut lov, mut va, mut vo) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let br = la.block_rows();
    for b in 0..la.blocks() {
        let n = la.rows_in_block(b);
        if la.block_meta(b).null_count as usize >= n {
            continue;
        }
        la.decode_f64(b, &mut lav, &mut va)?;
        lo.decode_f64(b, &mut lov, &mut vo)?;
        let first = (b * br) as u32;
        for i in 0..n {
            if bit(&va, i) && bit(&vo, i) {
                let (y, x) = geo::encode(lav[i], lov[i]);
                s.push(key(y, x), first + i as u32)?;
            }
        }
    }
    // the further points of multi-valued rows (the sorter orders them)
    if let (Some(a), Some(o)) = (mlat, mlon) {
        if let (MvVals::F(av), MvVals::F(ov)) = (a.vals(), o.vals()) {
            for (row, range) in a.iter() {
                for j in range {
                    let (y, x) = geo::encode(av.get(j), ov.get(j));
                    s.push(key(y, x), row)?;
                }
            }
        }
    }
    let mut w = VxWriter::new(storage, path, VxKind::I64)?;
    s.finish(&mut w)?;
    w.finish()
}

/// Geo indexes as a segment part (see the module documentation).
pub struct GixPart;

impl SegPart for GixPart {
    fn name(&self) -> &'static str {
        "gix"
    }

    fn suffixes(&self, seg: &Seg) -> EsResult<Vec<String>> {
        crate::segparts::numbered(seg, "gx", "")
    }

    fn build(&self, cx: &BuildCx<'_>) -> EsResult<PartOut> {
        if cx.child.is_some() {
            return Ok(PartOut::default());
        }
        for col in columns(cx.defs, cx.reader) {
            let m = |c: u32| cx.multi.get(&c).map(|m| &**m);
            derive(
                cx.storage,
                &cx.file(&ext(col)),
                cx.reader,
                cx.rows,
                col,
                m(col),
                m(col + 1),
            )?;
        }
        Ok(PartOut::default())
    }

    fn merge(&self, cx: &MergeCx<'_>) -> EsResult<PartOut> {
        if cx.child.is_some() {
            return Ok(PartOut::default());
        }
        let rows = cx.gather.len() as u32;
        for col in columns(cx.defs, cx.reader) {
            let m = |c: u32| cx.multi.get(&c).map(|m| &**m);
            derive(
                cx.storage,
                &cx.file(&ext(col)),
                cx.reader,
                rows,
                col,
                m(col),
                m(col + 1),
            )?;
        }
        Ok(PartOut::default())
    }

    fn rebuild(&self, cx: &RebuildCx<'_>) -> EsResult<()> {
        // opening never writes into a published segment: old segments get geo indexes when merged
        let seg = cx.seg;
        if cx.why != Rebuild::Merged || seg.child.is_some() {
            return Ok(());
        }
        let defs = crate::index::column_defs(&cx.index.mapping());
        for col in columns(&defs, &seg.reader) {
            let path = path_of(seg, col);
            if seg.storage().exists(&path)? {
                continue;
            }
            let m = |c: u32| seg.multi.get(&c).map(|m| &**m);
            derive(seg.storage(), &path, &seg.reader, seg.rows, col, m(col), m(col + 1))?;
            seg.vix_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&(col | CACHE_FLAG));
        }
        Ok(())
    }

    fn remove(&self, seg: &Seg, files: &crate::segparts::DirFiles<'_>) {
        // the indexes and whatever an interrupted build left behind (temporary files, sort runs)
        let Some((dir, name, list)) = files.get() else {
            return;
        };
        let lead = format!("{name}.{}", seg.suffix("gx"));
        for f in list {
            let file = f.rsplit('/').next().unwrap_or(f);
            if !file.starts_with(&lead) {
                continue;
            }
            let p = if f.contains('/') {
                f.clone()
            } else {
                format!("{dir}/{f}")
            };
            let _ = seg.storage().delete(&p);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn unit(&mut self) -> f64 {
            (self.next() >> 11) as f64 / (1u64 << 53) as f64
        }
        fn lat(&mut self) -> f64 {
            self.unit() * 180.0 - 90.0
        }
        fn lon(&mut self) -> f64 {
            self.unit() * 360.0 - 180.0
        }
    }

    #[test]
    fn keys_round_trip_and_order_cells() {
        let mut g = Rng(7);
        for _ in 0..10_000 {
            let (a, b) = (g.next() as i32, g.next() as i32);
            assert_eq!(point(key(a, b)), (a, b));
        }
        assert_eq!(point(key(i32::MIN, i32::MAX)), (i32::MIN, i32::MAX));
        // every point of a cell has its key in the cell's range, and the cell holds it
        for _ in 0..2000 {
            let (a, b) = (g.next() as i32, g.next() as i32);
            let k = key(a, b);
            for level in (0..=64).step_by(2) {
                let m = k as u64 ^ SIGN;
                let prefix = if level == 0 { 0 } else { m >> (64 - level) };
                let (c, lo, hi) = Cell::of(level, prefix);
                assert!(lo <= k && k <= hi);
                assert!(
                    c.lat0 <= a && a <= c.lat1 && c.lon0 <= b && b <= c.lon1,
                    "{level} {c:?} {a} {b}"
                );
            }
        }
        // a geohash cell is a key prefix
        let (y, x) = geo::encode(57.64911, 10.40744);
        let m = key(y, x) as u64 ^ SIGN;
        for len in 1..=12u32 {
            assert_eq!((m >> 4) >> (60 - 5 * len), geo::geohash_cell(57.64911, 10.40744, len));
        }
    }

    /// Every "within" cell and "in" point must satisfy `exact` for each point the encoding stands for, every
    /// "disjoint" cell and "out" point must not: checked on raw points.
    fn check_region(r: &dyn Region, exact: &dyn Fn(f64, f64) -> bool, g: &mut Rng, near: (f64, f64, f64)) {
        check_points(r, exact, g, near, 20_000)
    }

    fn check_points(r: &dyn Region, exact: &dyn Fn(f64, f64) -> bool, g: &mut Rng, near: (f64, f64, f64), n: usize) {
        let (clat, clon, spread) = near;
        for _ in 0..n {
            let lat = (clat + (g.unit() - 0.5) * spread).clamp(-90.0, 90.0);
            let mut lon = clon + (g.unit() - 0.5) * spread;
            if lon > 180.0 {
                lon -= 360.0;
            }
            if lon < -180.0 {
                lon += 360.0;
            }
            let (y, x) = geo::encode(lat, lon);
            let want = exact(lat, lon);
            match r.test(y, x) {
                Hit::In => assert!(want, "in but not exact at {lat} {lon}"),
                Hit::Out => assert!(!want, "out but exact at {lat} {lon}"),
                Hit::Maybe => {}
            }
            let k = key(y, x) as u64 ^ SIGN;
            for level in (0..=64).step_by(2) {
                let prefix = if level == 0 { 0 } else { k >> (64 - level) };
                let (c, _, _) = Cell::of(level, prefix);
                match r.relate(&c) {
                    Rel::Within => assert!(want, "within cell {level} {c:?} but not exact at {lat} {lon}"),
                    Rel::Disjoint => assert!(!want, "disjoint cell {level} {c:?} but exact at {lat} {lon}"),
                    Rel::Crosses => {}
                }
            }
        }
    }

    #[test]
    fn circles_are_conservative() {
        let mut g = Rng(11);
        for &(lat, lon, m) in &[
            (55.0, 7.0, 400_000.0),
            (55.0, 7.0, 73_204.78),
            (89.9, 10.0, 50_000.0),
            (-89.0, -170.0, 300_000.0),
            (0.0, 179.9, 100_000.0),
            (10.0, -179.95, 20_000.0),
            (0.0, 0.0, 19_000_000.0),
            (45.0, 45.0, 1.0),
        ] {
            let band = geo::circle_band(m);
            let r = CircleRegion::new(lat, lon, m, band);
            let exact = |y: f64, x: f64| geo::in_circle(lat, lon, m, y, x);
            let spread = (m / 111_194.9 * 3.0).clamp(1e-3, 360.0);
            check_region(&r, &exact, &mut g, (lat, lon, spread));
        }
    }

    #[test]
    fn polygons_are_conservative() {
        let mut g = Rng(5);
        let shapes: Vec<Vec<Vec<Vec<(f64, f64)>>>> = vec![
            vec![vec![vec![
                (-0.1, 49.0),
                (5.0, 48.0),
                (15.0, 49.0),
                (14.0, 60.0),
                (-0.1, 61.0),
                (-0.1, 49.0),
            ]]],
            // with a hole
            vec![vec![
                vec![(0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0), (0.0, 0.0)],
                vec![(2.0, 2.0), (8.0, 2.0), (8.0, 8.0), (2.0, 8.0), (2.0, 2.0)],
            ]],
            // a point and a line
            vec![vec![vec![(3.0, 4.0)]], vec![vec![(1.0, 1.0), (2.0, 2.0)]]],
        ];
        for sh in &shapes {
            let r = PolyRegion::new(std::sync::Arc::new(geo::Outline::new(sh)));
            let (a, b, c, d) = geo::bbox(sh);
            let exact = |y: f64, x: f64| y >= a && y <= b && x >= c && x <= d && geo::point_in_shape(y, x, sh);
            let (cy, cx) = ((a + b) / 2.0, (c + d) / 2.0);
            check_region(&r, &exact, &mut g, (cy, cx, (b - a).max(d - c) * 1.5 + 1e-6));
            // points exactly on vertices
            for p in sh.iter().flatten().flatten() {
                let (y, x) = geo::encode(p.1, p.0);
                if r.test(y, x) == Hit::In {
                    assert!(exact(p.1, p.0));
                }
                assert_ne!(r.test(y, x), Hit::Out, "a vertex is uncertain or in");
            }
        }
    }

    #[test]
    fn boxes_are_exact() {
        let mut g = Rng(3);
        for &(top, left, bottom, right) in &[
            (61.0, -0.1, 48.0, 15.0),
            (10.0, 170.0, -10.0, -170.0),
            (90.0, -180.0, -90.0, 180.0),
        ] {
            let r = BoxRegion::bbox(top, left, bottom, right);
            let exact = |y: f64, x: f64| geo::point_in_box(y, x, top, left, bottom, right);
            check_region(&r, &exact, &mut g, ((top + bottom) / 2.0, (left + right) / 2.0, 400.0));
            for _ in 0..1000 {
                let (y, x) = (g.lat(), g.lon());
                let (ey, ex) = geo::encode(y, x);
                assert_ne!(r.test(ey, ex), Hit::Maybe);
            }
        }
    }

    #[test]
    fn hex_caps_hold_their_cells() {
        let mut g = Rng(13);
        for res in 0..=8u8 {
            let resolution = h3o::Resolution::try_from(res).unwrap();
            for nth in 0..20 {
                let p = h3o::LatLng::new(g.lat(), g.lon()).unwrap();
                let cell = p.to_cell(resolution);
                let r = HexRegion::new(cell);
                let exact = |y: f64, x: f64| {
                    let (y, x) = geo::quantize(y, x);
                    h3o::LatLng::new(y, x).is_ok_and(|p| p.to_cell(resolution) == cell)
                };
                let spread = r.outer / 111_194.9 * 2.5;
                check_region(&r, &exact, &mut g, (r.lat, r.lon, spread.min(360.0)));
                // points right at the boundary: along its arcs, moved a little
                if nth >= 6 {
                    continue;
                }
                let verts: Vec<(f64, f64)> = cell.boundary().iter().map(|v| (v.lat(), v.lng())).collect();
                for i in 0..verts.len() {
                    let (a, b) = (verts[i], verts[(i + 1) % verts.len()]);
                    for _ in 0..12 {
                        let (y, x) = degrees_of(along(unit(a.0, a.1), unit(b.0, b.1), g.unit()));
                        let d = [1e-7, 1e-5, 1e-3, 1e-2][(g.unit() * 4.0) as usize % 4];
                        check_points(&r, &exact, &mut g, (y, x, d), 12);
                    }
                }
            }
        }
    }

    /// Any number of rows at one point are one question to the region, and none of them is lost.
    #[test]
    fn many_rows_at_one_point_are_asked_once() {
        struct Point(Hit, std::sync::atomic::AtomicUsize);
        impl Region for Point {
            fn relate(&self, c: &Cell) -> Rel {
                let holds = c.lat0 <= 5 && 5 <= c.lat1 && c.lon0 <= 7 && 7 <= c.lon1;
                if holds {
                    Rel::Crosses
                } else {
                    Rel::Disjoint
                }
            }
            fn test(&self, _: i32, _: i32) -> Hit {
                self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.0
            }
        }
        let st: Arc<dyn rdb_format::storage::Storage> = Arc::new(rdb_format::storage::MemStorage::new());
        let mut w = VxWriter::new(&st, "x", VxKind::I64).unwrap();
        for row in 0..1000 {
            w.push(key(5, 7), row).unwrap();
        }
        w.finish().unwrap();
        let vx = ValueIndex::open(&st, "x").unwrap();
        for hit in [Hit::In, Hit::Maybe, Hit::Out] {
            let r = Point(hit, Default::default());
            let f = search(&vx, &r);
            let (sure, maybe) = match hit {
                Hit::In => (1000, 0),
                Hit::Maybe => (0, 1000),
                Hit::Out => (0, 0),
            };
            assert_eq!((f.range_entries, f.maybe.len()), (sure, maybe));
            assert_eq!(r.1.into_inner(), 1);
        }
    }
}
