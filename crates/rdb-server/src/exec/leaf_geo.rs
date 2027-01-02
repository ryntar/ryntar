//! Geo queries over `geo_point` fields (plan task 9.2): `geo_bounding_box`, `geo_distance` (arc), `geo_grid`
//! (geohash, geotile, geohex), and `geo_shape` with a polygon or a circle (intersects, within, disjoint).
//!
//! The per-point predicate ([`Pred::test`]) is the legacy one (`ShardCtx::eval`, `query.rs`) on the exact
//! coordinates the columns hold, and so is the per-row combination ([`Mode`]): a row matches when some point
//! is in the region (`Any`), when every point is (`All`, rows with a point only), or when it has a point and
//! none is in the region (`NotAny`, a `disjoint`). Everything this module computes is that row set.
//!
//! Physical plans per segment:
//! - with a geo index (`gix.rs`): the index search gives key ranges within the region, single points in it and
//!   points to decide from the columns ("maybe": near a border); `est` comes from it without building rows
//!   (exact when the segment is single-valued and nothing was uncertain), the full bitmap from the ranges'
//!   rows in bulk plus the single rows, then the uncertain and the multi-valued rows decided by the predicate
//!   on the row's coordinates;
//! - without one (segments written before geo indexes): the columns are scanned block by block;
//! - row windows read the column blocks of the window (the first ones; a request that keeps asking for
//!   windows gets the full bitmap instead), candidate sets are tested row by row when small;
//! - verifier: point reads of both columns and, for a multi-valued row, its further points.

use super::clause::{score_of, Clause, Est, Verifier, Within};
use super::leaf_basic::MatchNone;
use crate::col::{Col, ColCursor};
use crate::error::EsResult;
use crate::geo;
use crate::geototals::{self, Total};
use crate::gix::{self, BoxRegion, CircleRegion, Found, HexRegion, PolyRegion, Region};
use crate::index::SegState;
use crate::multival::{MultiCol, MvVals};
use crate::query::{ShardCtx, Q};
use crate::vix::ValueIndex;
use rdb_common::sync::{Arc, OnceLock};
use roaring::RoaringBitmap;
use std::sync::atomic::{AtomicU32, Ordering};

/// The legacy per-point predicate of a geo query.
pub(crate) enum Pred {
    /// `geo::point_in_box(.., top, left, bottom, right)`
    Box {
        top: f64,
        left: f64,
        bottom: f64,
        right: f64,
    },
    /// arc distance at most `meters` and latitude within `band` of the center (`lon_band`: points farther in
    /// longitude are out too, a bound of ours that only saves the distance)
    Circle {
        lat: f64,
        lon: f64,
        meters: f64,
        band: f64,
        lon_band: f64,
    },
    /// inside the shape's bounding box and `geo::point_in_shape`
    Shape(Arc<geo::Outline>),
    /// `GridCell::holds(rect, ..)`
    Rect((i64, i64, i64, i64)),
    /// the H3 cell of the doc-value coordinates at the cell's resolution
    Hex(h3o::CellIndex),
}

impl Pred {
    /// The band of a circle of `meters`: points farther in latitude are rejected without trigonometry.
    pub(crate) fn circle(lat: f64, lon: f64, meters: f64) -> Pred {
        // the widest longitude of a cap of angular radius r around latitude φ: asin(sin r / cos φ), widened
        let r = meters / geo::EARTH_MEAN_RADIUS_M;
        let lon_band = if r.is_finite() && r >= 0.0 && lat.abs() + r.to_degrees() < 89.0 {
            (r.sin() / lat.to_radians().cos()).min(1.0).asin().to_degrees() * 1.01 + 1e-6
        } else {
            f64::INFINITY
        };
        Pred::Circle {
            lat,
            lon,
            meters,
            band: geo::circle_band(meters),
            lon_band,
        }
    }

    pub(crate) fn shape(shape: &geo::QueryShape) -> Pred {
        Pred::Shape(shape.outline().clone())
    }

    #[inline]
    fn test(&self, y: f64, x: f64) -> bool {
        match self {
            Pred::Box {
                top,
                left,
                bottom,
                right,
            } => geo::point_in_box(y, x, *top, *left, *bottom, *right),
            Pred::Circle {
                lat,
                lon,
                meters,
                band,
                lon_band,
            } => {
                (y - lat).abs() <= *band
                    && (*lon_band == f64::INFINITY || {
                        let d = (x - lon).abs() % 360.0;
                        d.min(360.0 - d) <= *lon_band
                    })
                    && geo::in_circle(*lat, *lon, *meters, y, x)
            }
            Pred::Shape(o) => o.holds_moved(y, x),
            Pred::Rect(r) => geo::GridCell::holds(r, y, x),
            Pred::Hex(cell) => {
                let (y, x) = geo::quantize(y, x);
                h3o::LatLng::new(y, x).is_ok_and(|p| p.to_cell(cell.resolution()) == *cell)
            }
        }
    }

    fn region(&self) -> Box<dyn Region + '_> {
        match self {
            Pred::Box {
                top,
                left,
                bottom,
                right,
            } => Box::new(BoxRegion::bbox(*top, *left, *bottom, *right)),
            Pred::Circle {
                lat, lon, meters, band, ..
            } => Box::new(CircleRegion::new(*lat, *lon, *meters, *band)),
            Pred::Shape(o) => Box::new(PolyRegion::new(o.clone())),
            Pred::Rect(r) => Box::new(BoxRegion::rect(*r)),
            Pred::Hex(c) => Box::new(HexRegion::new(*c)),
        }
    }
}

/// How the points of a row combine (see the module documentation).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Any,
    All,
    NotAny,
}

/// The coordinates of one segment's `geo_point` field: both columns and the further points of multi-valued
/// rows (the same rows and order in both structures, see `index::GeoPts`).
struct Pts {
    lat: Option<Col>,
    lon: Option<Col>,
    more: Option<(Arc<MultiCol>, Arc<MultiCol>)>,
}

impl Pts {
    /// Calls `f` with every further point of `row`.
    #[inline]
    fn more_of(&self, row: u32, mut f: impl FnMut(f64, f64) -> bool) -> bool {
        if let Some((a, b)) = &self.more {
            if let (MvVals::F(la), MvVals::F(lo)) = (a.vals(), b.vals()) {
                for i in a.range(row) {
                    if !f(la.get(i), lo.get(i)) {
                        return false;
                    }
                }
            }
        }
        true
    }
}

/// A row's answer from its points (first point given, `None`: the row has none).
#[inline]
fn row_answer(pred: &Pred, mode: Mode, pts: &Pts, row: u32, first: Option<(f64, f64)>) -> bool {
    let Some((y, x)) = first else { return false };
    match mode {
        Mode::Any | Mode::NotAny => {
            let mut hit = pred.test(y, x);
            if !hit && pts.more.is_some() {
                pts.more_of(row, |y, x| {
                    hit = pred.test(y, x);
                    !hit
                });
            }
            hit != (mode == Mode::NotAny)
        }
        Mode::All => pred.test(y, x) && pts.more_of(row, |y, x| pred.test(y, x)),
    }
}

/// A geo query over one segment's `geo_point` field.
pub(crate) struct GeoLeaf {
    rows: u32,
    /// the latitude column of the field
    col: u32,
    pred: Pred,
    mode: Mode,
    pts: Pts,
    vx: Option<Arc<ValueIndex>>,
    score: Option<f32>,
    found: OnceLock<Found>,
    /// the entries in the region the index's upper levels suggest (before `found`)
    rough: OnceLock<u64>,
    /// see [`GeoLeaf::any_bytes`]
    any_bytes: OnceLock<Vec<u8>>,
    /// the rows with some point in the region, for the modes whose full bitmap is another set (see
    /// [`GeoLeaf::any_set`])
    any: OnceLock<RoaringBitmap>,
    full: OnceLock<RoaringBitmap>,
    /// row windows asked for so far
    windows: AtomicU32,
}

/// How often each path ran (tests: the geo oracle prints them).
#[cfg(test)]
#[allow(clippy::items_after_test_module)]
pub(crate) mod cov {
    use std::sync::atomic::{AtomicU64, Ordering};
    pub static LEAVES: AtomicU64 = AtomicU64::new(0);
    pub static FULL_INDEX: AtomicU64 = AtomicU64::new(0);
    pub static FULL_SCAN: AtomicU64 = AtomicU64::new(0);
    pub static WINDOW_SCANS: AtomicU64 = AtomicU64::new(0);
    pub static SET_TESTS: AtomicU64 = AtomicU64::new(0);
    pub static RANGES: AtomicU64 = AtomicU64::new(0);
    pub static POINT_HITS: AtomicU64 = AtomicU64::new(0);
    pub static MAYBE: AtomicU64 = AtomicU64::new(0);
    pub static SWITCHED: AtomicU64 = AtomicU64::new(0);
    pub static BULK: AtomicU64 = AtomicU64::new(0);
    pub static AGG_NUMS: AtomicU64 = AtomicU64::new(0);
    pub static AGG_COUNT: AtomicU64 = AtomicU64::new(0);
    pub static AGG_DIST: AtomicU64 = AtomicU64::new(0);
    pub static AGG_GRID: AtomicU64 = AtomicU64::new(0);
    pub static AGG_SLICES: AtomicU64 = AtomicU64::new(0);

    pub fn bump(c: &AtomicU64, n: u64) {
        c.fetch_add(n, Ordering::Relaxed);
    }

    pub fn report() -> String {
        let g = |c: &AtomicU64| c.load(Ordering::Relaxed);
        format!(
            "geo leaves: {}; full bitmaps {} by index, {} by scan; {} window scans, {} candidate tests, {} verifiers on the bitmap, {} by bitmap operations; \
             index: {} ranges within, {} single points in, {} uncertain points; block aggregations: \
             {} centroids or bounds ({} by slices), {} value counts, {} distance ranges, {} grids",
            g(&LEAVES),
            g(&FULL_INDEX),
            g(&FULL_SCAN),
            g(&WINDOW_SCANS),
            g(&SET_TESTS),
            g(&SWITCHED),
            g(&BULK),
            g(&RANGES),
            g(&POINT_HITS),
            g(&MAYBE),
            g(&AGG_NUMS),
            g(&AGG_SLICES),
            g(&AGG_COUNT),
            g(&AGG_DIST),
            g(&AGG_GRID)
        )
    }
}

macro_rules! bump {
    ($c:ident) => {
        bump!($c, 1)
    };
    ($c:ident, $n:expr) => {{
        #[cfg(test)]
        cov::bump(&cov::$c, $n as u64);
    }};
}

/// Cells per level the estimate before the index search looks at.
const ESTIMATE_CELLS: usize = 16;

/// Row windows read from the columns before the full bitmap is built instead.
const SCAN_WINDOWS: u32 = 2;

#[inline]
fn bit(valid: &[u64], i: usize) -> bool {
    valid.get(i / 64).is_some_and(|w| w >> (i % 64) & 1 == 1)
}

impl GeoLeaf {
    /// The query on the field whose latitude column is `col`.
    pub(crate) fn new(st: &SegState, col: u32, pred: Pred, mode: Mode, score: Option<f32>) -> EsResult<GeoLeaf> {
        let seg = &st.seg;
        let more = match (seg.multi.get(&col), seg.multi.get(&(col + 1))) {
            (Some(a), Some(b)) => Some((a.clone(), b.clone())),
            _ => None,
        };
        bump!(LEAVES);
        Ok(GeoLeaf {
            rows: seg.rows,
            col,
            pred,
            mode,
            pts: Pts {
                lat: Col::open(seg, col)?,
                lon: Col::open(seg, col + 1)?,
                more,
            },
            vx: gix::open(seg, col)?,
            score,
            found: OnceLock::new(),
            rough: OnceLock::new(),
            any_bytes: OnceLock::new(),
            any: OnceLock::new(),
            full: OnceLock::new(),
            windows: AtomicU32::new(0),
        })
    }

    /// The rows of a single-valued segment with their point in the region (`Mode::Any`), deleted rows included,
    /// counted from the index without building them (`None`: no index, several points per row, another mode).
    pub(crate) fn count_any(&self) -> EsResult<Option<u64>> {
        let Some(vx) = self.vx.as_deref() else { return Ok(None) };
        if vx.multi() || self.mode != Mode::Any {
            return Ok(None);
        }
        let f = self.found(vx);
        let mut n = f.entries();
        if !f.maybe.is_empty() {
            let mut v = self.verifier_of(Mode::Any);
            let mut m = f.maybe.clone();
            m.sort_unstable();
            m.dedup();
            for r in m {
                if v.matches(r)? {
                    n += 1;
                }
            }
        }
        Ok(Some(n))
    }

    /// The answer for a row whose only point is (lat, lon), as the columns give it.
    #[inline]
    pub(crate) fn test_point(&self, lat: f64, lon: f64) -> bool {
        self.pred.test(lat, lon) != (self.mode == Mode::NotAny)
    }

    /// Rows of the segment with a point, by the index (`None`: no index).
    pub(crate) fn point_count(&self) -> Option<u64> {
        self.vx.as_deref().filter(|vx| !vx.multi()).map(|vx| vx.row_count())
    }

    fn found(&self, vx: &ValueIndex) -> &Found {
        self.found.get_or_init(|| {
            let region = self.pred.region();
            let f = gix::search(vx, &*region);
            bump!(RANGES, f.ranges.len());
            bump!(POINT_HITS, f.hits.len());
            bump!(MAYBE, f.maybe.len());
            f
        })
    }

    /// The entries in the region: as found, or as the upper levels of the index suggest.
    fn rough_any(&self, vx: &ValueIndex) -> u64 {
        if let Some(f) = self.found.get() {
            return f.entries() + f.maybe.len() as u64;
        }
        *self.rough.get_or_init(|| {
            let (sure, across) = gix::estimate(vx, &*self.pred.region(), ESTIMATE_CELLS);
            sure + across / 2
        })
    }

    /// Rows with some point in the region (by the index).
    fn any_rows(&self, vx: &ValueIndex) -> EsResult<RoaringBitmap> {
        let f = self.found(vx);
        let mut b = RoaringBitmap::new();
        let dense_bytes = vx.row_count().max(self.rows as u64) / 8;
        if f.entries() * 16 >= dense_bytes {
            vx.rows_dense(&f.ranges, &f.hits, &mut b)?;
        } else {
            vx.rows_many(&f.ranges, &mut b)?;
            let mut h = f.hits.clone();
            h.sort_unstable();
            h.dedup();
            b |= RoaringBitmap::from_sorted_iter(h).unwrap_or_default();
        }
        if !f.maybe.is_empty() {
            let mut v = self.verifier_of(Mode::Any);
            let mut m = f.maybe.clone();
            m.sort_unstable();
            m.dedup();
            for r in m {
                if !b.contains(r) && v.matches(r)? {
                    b.insert(r);
                }
            }
        }
        Ok(b)
    }

    /// Rows with a point (by the index).
    fn point_rows(&self, vx: &ValueIndex) -> EsResult<RoaringBitmap> {
        let mut b = RoaringBitmap::new();
        if vx.row_count() == self.rows as u64 {
            b.insert_range(0..self.rows);
        } else {
            vx.rows_dense(&[(i64::MIN, i64::MAX)], &[], &mut b)?;
        }
        Ok(b)
    }

    fn compute_full(&self) -> EsResult<RoaringBitmap> {
        let Some(vx) = self.vx.as_deref() else {
            bump!(FULL_SCAN);
            return self.scan(0..self.rows, None);
        };
        bump!(FULL_INDEX);
        Ok(match self.mode {
            Mode::Any => self.any_rows(vx)?,
            Mode::NotAny => {
                let mut b = self.point_rows(vx)?;
                b -= self.any_set(vx)?;
                b
            }
            Mode::All => {
                let mut b = self.any_rows(vx)?;
                if vx.multi() {
                    // rows with several points: every one must be in the region
                    if let Some((a, _)) = &self.pts.more {
                        let mut v = self.verifier_of(Mode::All);
                        for (r, _) in a.iter() {
                            if b.contains(r) && !v.matches(r)? {
                                b.remove(r);
                            }
                        }
                    }
                }
                b
            }
        })
    }

    /// The rows with some point in the region (by the index), kept: the full bitmap for `Mode::Any`, a set of
    /// its own for the other modes.
    fn any_set(&self, vx: &ValueIndex) -> EsResult<&RoaringBitmap> {
        if self.mode == Mode::Any {
            return self.full();
        }
        if let Some(b) = self.any.get() {
            return Ok(b);
        }
        crate::memgov::check_room(self.rows as usize / 8, "<bitmap>")?;
        let b = self.any_rows(vx)?;
        Ok(self.any.get_or_init(|| b))
    }

    /// The rows with a point in the region as a dense bitset (by the index), for verifiers that answer many
    /// rows.
    fn any_bytes(&self) -> EsResult<Option<&[u8]>> {
        let Some(vx) = self.vx.as_deref() else { return Ok(None) };
        if let Some(d) = self.any_bytes.get() {
            return Ok(Some(d));
        }
        let f = self.found(vx);
        crate::memgov::check_room(self.rows as usize / 8, "<bitmap>")?;
        let mut d = vx.rows_bytes(&f.ranges, &f.hits, self.rows);
        if !f.maybe.is_empty() {
            let mut v = self.verifier_of(Mode::Any);
            for &r in &f.maybe {
                let (i, b) = ((r >> 3) as usize, 1u8 << (r & 7));
                if d[i] & b == 0 && v.matches(r)? {
                    d[i] |= b;
                }
            }
        }
        Ok(Some(self.any_bytes.get_or_init(|| d)))
    }

    fn full(&self) -> EsResult<&RoaringBitmap> {
        if let Some(b) = self.full.get() {
            return Ok(b);
        }
        // (every clause of a query keeps its own)
        crate::memgov::check_room(self.rows as usize / 8, "<bitmap>")?;
        let b = self.compute_full()?;
        Ok(self.full.get_or_init(|| b))
    }

    /// The matches among `rows` read from the columns (the rows of `only` among them, when given).
    fn scan(&self, rows: std::ops::Range<u32>, only: Option<&RoaringBitmap>) -> EsResult<RoaringBitmap> {
        let mut out = RoaringBitmap::new();
        let (Some(la), Some(lo)) = (&self.pts.lat, &self.pts.lon) else {
            return Ok(out);
        };
        let br = la.block_rows() as u32;
        let (mut lav, mut lov, mut va, mut vo) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut hits: Vec<u32> = Vec::new();
        let end = rows.end.min(self.rows);
        let mut b = rows.start / br;
        while b * br < end {
            let first = b * br;
            let n = la.rows_in_block(b as usize) as u32;
            let (s, e) = (rows.start.max(first), end.min(first + n));
            let wanted = only.is_none_or(|o| o.range(s..e).next().is_some());
            if wanted && la.block_meta(b as usize).null_count < n {
                crate::util::paced((e - s) as usize);
                la.decode_f64(b as usize, &mut lav, &mut va)?;
                lo.decode_f64(b as usize, &mut lov, &mut vo)?;
                let mut one = |r: u32| {
                    let i = (r - first) as usize;
                    let p = (bit(&va, i) && bit(&vo, i)).then(|| (lav[i], lov[i]));
                    if row_answer(&self.pred, self.mode, &self.pts, r, p) {
                        hits.push(r);
                    }
                };
                match only {
                    Some(o) => o.range(s..e).for_each(&mut one),
                    None => (s..e).for_each(&mut one),
                }
            }
            b += 1;
        }
        out.extend(hits);
        Ok(out)
    }

    /// The total of the points of those of `rows` (each once) that match in `mode`; one point per row.
    fn total_where(&self, mode: Mode, rows: impl Iterator<Item = u32>) -> EsResult<Total> {
        let mut t = Total::default();
        let (Some(lat), Some(lon)) = (&self.pts.lat, &self.pts.lon) else {
            return Ok(t);
        };
        let (mut a, mut o) = (lat.cursor(), lon.cursor());
        let mut pace = crate::util::Pace::default();
        for r in rows {
            pace.step(1);
            if let (Some(y), Some(x)) = (a.f64(r)?, o.f64(r)?) {
                if self.pred.test(y, x) != (mode == Mode::NotAny) {
                    t.point(y, x);
                }
            }
        }
        Ok(t)
    }

    fn verifier_of(&self, mode: Mode) -> GeoVerifier<'_> {
        GeoVerifier {
            leaf: self,
            mode,
            lat: self.pts.lat.as_ref().map(|c| c.cursor()),
            lon: self.pts.lon.as_ref().map(|c| c.cursor()),
            switch: u64::MAX,
            calls: 0,
            dense: None,
        }
    }
}

impl Clause for GeoLeaf {
    fn est(&self) -> Est {
        if let Some(b) = self.full.get() {
            return Est::exact(b.len());
        }
        let Some(vx) = self.vx.as_deref() else {
            return Est::bound(self.rows as u64);
        };
        if self.mode == Mode::NotAny && self.found.get().is_none() {
            // the rows outside a region, usually most: the estimate from the index's upper levels serves (the
            // windows of a search reach their count soon, and an exact count would cost the whole index search)
            // (only a bound: which of the points at the edge are inside is not known, nor how many rows several are of)
            if vx.row_count().saturating_sub(self.rough_any(vx)) >= self.rows as u64 / 4 {
                return Est::bound(vx.row_count());
            }
        }
        let f = self.found(vx);
        let sure = !vx.multi() && f.maybe.is_empty();
        let any = f.entries() + f.maybe.len() as u64;
        match self.mode {
            Mode::Any | Mode::All => Est {
                rows: any.min(self.rows as u64),
                exact: sure,
            },
            Mode::NotAny if sure => Est::exact(vx.row_count().saturating_sub(any)),
            Mode::NotAny => Est::bound(vx.row_count()),
        }
    }

    fn min_rows(&self) -> u64 {
        if let Some(b) = self.full.get() {
            return b.len();
        }
        // single-valued: one index entry per row, and the entries found within the region match for sure (the
        // uncertain ones near its border are not counted); `est` has run the index search for these modes
        match (self.vx.as_deref(), self.found.get()) {
            (Some(vx), Some(f)) if !vx.multi() && matches!(self.mode, Mode::Any | Mode::All) => f.entries(),
            _ => 0,
        }
    }

    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        if let Some(b) = self.full.get() {
            return Ok(match within {
                Some(Within::Rows(w)) => {
                    let mut of = RoaringBitmap::new();
                    of.insert_range(w.clone());
                    of & b
                }
                Some(Within::Set(s)) => b & *s,
                None => b.clone(),
            });
        }
        match within {
            None => self.full().cloned(),
            Some(Within::Rows(w)) => {
                // (a test per row of an H3 cell costs more than the index's answer for the whole segment)
                let scan_first = self.vx.is_none() || !matches!(self.pred, Pred::Hex(_));
                if scan_first && self.windows.fetch_add(1, Ordering::Relaxed) < SCAN_WINDOWS {
                    bump!(WINDOW_SCANS);
                    self.scan(w.clone(), None)
                } else {
                    // (the rows of the window, not a copy of all)
                    let mut b = RoaringBitmap::new();
                    b.insert_range(w.clone());
                    b &= self.full()?;
                    Ok(b)
                }
            }
            Some(Within::Set(s)) => {
                if s.len() * 16 <= self.rows as u64 {
                    bump!(SET_TESTS);
                    let mut v = self.verifier_of(self.mode);
                    let mut out = Vec::new();
                    let mut pace = crate::util::Pace::default();
                    for r in s.iter() {
                        pace.step(1);
                        if r < self.rows && v.matches(r)? {
                            out.push(r);
                        }
                    }
                    Ok(RoaringBitmap::from_sorted_iter(out).unwrap_or_default())
                } else if self.vx.is_some() {
                    Ok(self.full()? & *s)
                } else {
                    let (lo, hi) = (s.min().unwrap_or(0), s.max().map_or(0, |m| m + 1));
                    self.scan(lo..hi, Some(s))
                }
            }
        }
    }

    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        let mut v = self.verifier_of(self.mode);
        if let Some(vx) = self.vx.as_deref() {
            // (the full bitmap costs about a sixteenth of a row test per entry the index finds)
            v.switch = (self.rough_any(vx) / 16).max(if cfg!(test) { 8 } else { 256 });
        }
        Some(Box::new(v))
    }

    fn const_score(&self) -> Option<f32> {
        self.score
    }

    fn geo_total(&self, st: &SegState, col: u32) -> EsResult<Option<Total>> {
        // (one point per row: an entry of the index is a row, and `All` is `Any`)
        let Some(vx) = self.vx.as_deref().filter(|vx| col == self.col && !vx.multi()) else {
            return Ok(None);
        };
        let dead = st.deletes.as_ref().filter(|d| !d.is_empty());
        if dead.is_some_and(|d| d.len() * 16 > self.rows as u64) {
            return Ok(None);
        }
        let f = self.found(vx);
        let mut t = geototals::of_ranges(&st.seg, col, vx, &f.ranges, f.range_entries)?;
        t.add(Total {
            lat: f.hit_sums.0,
            lon: f.hit_sums.1,
            n: f.hits.len() as u64,
        });
        t.add(self.total_where(Mode::Any, f.maybe.iter().copied())?);
        if self.mode == Mode::NotAny {
            let any = t;
            t = geototals::of_ranges(&st.seg, col, vx, &[(i64::MIN, i64::MAX)], vx.row_count())?;
            t.sub(any);
        }
        if let Some(d) = dead {
            t.sub(self.total_where(self.mode, d.iter())?);
        }
        Ok(Some(t))
    }

    fn name(&self) -> &'static str {
        "geo"
    }
}

struct GeoVerifier<'a> {
    leaf: &'a GeoLeaf,
    mode: Mode,
    lat: Option<ColCursor<'a>>,
    lon: Option<ColCursor<'a>>,
    /// rows tested before the full bitmap answers instead (`u64::MAX`: never)
    switch: u64,
    calls: u64,
    /// the rows of the region once switched, when they answer for the mode
    dense: Option<&'a [u8]>,
}

impl Verifier for GeoVerifier<'_> {
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        if self.calls >= self.switch {
            // many rows asked: the index's bitmap of the segment costs less than testing them one by one
            if self.calls == self.switch {
                bump!(SWITCHED);
                self.calls += 1;
                // a row of `Any` is in the dense rows of the region; of `NotAny` (every row with a point) not
                let l = self.leaf;
                let every = l.vx.as_deref().is_some_and(|vx| vx.row_count() == l.rows as u64);
                if self.mode == Mode::Any || (self.mode == Mode::NotAny && every) {
                    self.dense = l.any_bytes()?;
                }
            }
            if let Some(d) = self.dense {
                let hit = d.get((row >> 3) as usize).is_some_and(|x| x >> (row & 7) & 1 == 1);
                return Ok(hit != (self.mode == Mode::NotAny));
            }
            return Ok(self.leaf.full()?.contains(row));
        }
        self.calls += 1;
        let (Some(a), Some(b)) = (self.lat.as_mut(), self.lon.as_mut()) else {
            return Ok(false);
        };
        let first = match (a.f64(row)?, b.f64(row)?) {
            (Some(y), Some(x)) => Some((y, x)),
            _ => None,
        };
        let l = self.leaf;
        Ok(row_answer(&l.pred, self.mode, &l.pts, row, first))
    }

    fn matches_of(&mut self, acc: &RoaringBitmap) -> EsResult<Option<RoaringBitmap>> {
        // as many rows as would switch to the region's rows, dense enough over their span (a search's window, or
        // the segment): bitmap operations answer
        let (Some(lo), Some(hi)) = (acc.min(), acc.max()) else {
            return Ok(None);
        };
        if acc.len() < self.switch {
            return Ok(None);
        }
        let l = self.leaf;
        let every = l.vx.as_deref().is_some_and(|vx| vx.row_count() == l.rows as u64);
        if !(self.mode == Mode::Any || (self.mode == Mode::NotAny && every)) {
            return Ok(None);
        }
        if ((hi - lo) as u64) > acc.len() * 64 {
            // rows spread thin over the segment: the region's rows as a set (its cost is that of the rows the
            // verifier would switch to after `switch` tests; set operations then answer instead of a test per row)
            let Some(vx) = l.vx.as_deref() else { return Ok(None) };
            bump!(BULK);
            let region = l.any_set(vx)?;
            return Ok(Some(if self.mode == Mode::Any {
                acc & region
            } else {
                acc - region
            }));
        }
        let Some(d) = l.any_bytes()? else { return Ok(None) };
        bump!(BULK);
        // the region's rows over the span, from a container boundary
        let start = lo & !0xffff;
        let end = ((hi as usize >> 3) + 1).min(d.len());
        let region = RoaringBitmap::from_lsb0_bytes(start, &d[(start as usize >> 3).min(end)..end]);
        Ok(Some(if self.mode == Mode::Any {
            acc & region
        } else {
            acc - region
        }))
    }
}

/// The native clause of a geo query on a `geo_point` field (`None`: the legacy evaluation runs it: other field
/// types, `plane` distances, `contains` with a point, a cell the legacy evaluation reports an error for).
pub(crate) fn compile(ctx: &ShardCtx, q: &Q, st: &SegState, need: bool) -> EsResult<Option<Box<dyn Clause>>> {
    use crate::mapping::FType;
    let point_field = |field: &str| ctx.mapping.get(field).filter(|f| matches!(f.ty, FType::GeoPoint));
    let leaf = |col: u32, pred: Pred, mode: Mode, boost: f32| -> EsResult<Option<Box<dyn Clause>>> {
        Ok(Some(Box::new(GeoLeaf::new(
            st,
            col,
            pred,
            mode,
            score_of(need, boost),
        )?)))
    };
    let none =
        |boost: f32| -> EsResult<Option<Box<dyn Clause>>> { Ok(Some(Box::new(MatchNone::new(score_of(need, boost))))) };
    match q {
        Q::GeoBox {
            field,
            top,
            left,
            bottom,
            right,
            boost,
            ..
        } => match ctx.mapping.get(field) {
            // (an error, if the query does not say otherwise)
            None => Ok(None),
            Some(_) => match point_field(field) {
                Some(f) => leaf(
                    f.col,
                    Pred::Box {
                        top: *top,
                        left: *left,
                        bottom: *bottom,
                        right: *right,
                    },
                    Mode::Any,
                    *boost,
                ),
                None => Ok(None),
            },
        },
        Q::GeoDistance {
            field,
            lat,
            lon,
            meters,
            plane: false,
            boost,
            ..
        } => match ctx.mapping.get(field) {
            None => Ok(None),
            Some(_) => match point_field(field) {
                Some(f) => leaf(f.col, Pred::circle(*lat, *lon, *meters), Mode::Any, *boost),
                None => Ok(None),
            },
        },
        Q::GeoGrid { field, cell, boost, .. } => {
            let Some(f) = point_field(field) else { return Ok(None) };
            let pred = match cell {
                crate::geo::GridCell::Hex(h) => Pred::Hex(*h),
                c => match c.encoded() {
                    Ok(r) => Pred::Rect(r),
                    Err(_) => return Ok(None),
                },
            };
            leaf(f.col, pred, Mode::Any, *boost)
        }
        Q::GeoCircle {
            field,
            lat,
            lon,
            meters,
            relation,
            boost,
            ..
        } => match ctx.mapping.get(field) {
            None => Ok(None),
            Some(_) => match point_field(field) {
                Some(_) if relation == "contains" => none(*boost),
                Some(f) => leaf(f.col, Pred::circle(*lat, *lon, *meters), mode_of(relation), *boost),
                None => Ok(None),
            },
        },
        Q::GeoShape {
            field,
            rings,
            relation,
            boost,
            ..
        } => match ctx.mapping.get(field) {
            None => Ok(None),
            Some(_) => match point_field(field) {
                Some(_) if rings.refused(relation).is_some() => Ok(None),
                // only a query that is one point can be contained by points
                Some(_) if relation == "contains" => match rings.point() {
                    Some(_) => Ok(None),
                    None => none(*boost),
                },
                Some(f) => leaf(f.col, Pred::shape(rings), mode_of(relation), *boost),
                None => Ok(None),
            },
        },
        _ => Ok(None),
    }
}

fn mode_of(relation: &str) -> Mode {
    match relation {
        "disjoint" => Mode::NotAny,
        "within" => Mode::All,
        _ => Mode::Any,
    }
}
