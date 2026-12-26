//! The source of `FROM` on the clause executor (plan stage 10), a child module of `esql.rs`.
//!
//! The legacy source scrolls over a search and parses every hit's `_source`. This one reads the same rows in the
//! same order straight from the shards: segments in order, rows in order, the shards' rows merged by
//! (shard-local doc, shard) as a `_doc` scroll returns them. Values come from the columns, which hold exactly
//! what `_source` parses to for the fields it takes (see [`prepare`]); the pushed filter is compiled with
//! `exec::compile` and read window by window, so a `LIMIT` stops after the first windows. Every row still goes
//! through the steps (`Exec`): the result is the legacy one by construction.
//!
//! Where the steps before the first blocking one are fully understood, the rows are not built at all:
//! - **exact conditions** ([`Exact`]): a `WHERE` conjunct that is a spatial relation of a `geo_point` field and a
//!   literal shape (the `geo_shape` clause on the same rings, `exec::leaf_geo`), a bound on `ST_DISTANCE` of the
//!   field and a literal point (the geo index searched by the distance itself, [`DistRegion`]), or never true;
//! - **`STATS` without groups** of `COUNT(*)`, `COUNT(field)` and `ST_CENTROID_AGG(field)`: counts from the
//!   clauses and the index, centroids as integer sums of the quantized coordinates (a compensated sum of values
//!   on that lattice ends in the same state whatever the order, see `aggs::geoblock::exact_total`);
//! - **`STATS COUNT(*) BY ST_GEOHASH/ST_GEOTILE/ST_GEOHEX(field, ...)`**: cells counted per segment, the groups in the
//!   order of their first row;
//! - **`SORT ST_DISTANCE(field, point) ... LIMIT n`**: the `n` nearest rows of every segment by a best-first
//!   walk of the geo index, ties included, go through the steps in row order (the sort is stable, so the rows
//!   that can reach the page are exactly those).
//!
//! Anything else (other field types, multi-valued points, request filters, aliases, wildcards) stays on the
//! legacy source: `prepare` says no and `esql.rs` scrolls.

use super::{
    cmp_v, geohash_value, keyword_under, quantized, shaped, AggKind, Exec, Fun, Plan, Rel, Shape, Step, Ty, Warnings,
    E, V,
};
use crate::api::Server;
use crate::col::Col;
use crate::error::EsResult;
use crate::exec::leaf_geo::{GeoLeaf, Mode, Pred};
use crate::exec::{self, Clause, Within};
use crate::gix::{self, Cell, Hit, Region};
use crate::index::{Dv, Index, SegState, ShardSnapshot};
use crate::mapping::{FType, Mapping};
use crate::query::{ShardCtx, Q};
use crate::vix::ValueIndex;
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;
use serde_json::{json, Value as J};
use std::collections::{HashMap, VecDeque};

/// What the native executor needs of the steps before the first blocking one (`STATS`, `SORT`), recorded by
/// `plan` while it still pushes conditions: expressions over the source's fields (by position, see
/// `inline_src`), `EVAL` columns replaced by their expressions.
#[derive(Default)]
pub(super) struct Steps {
    /// the conjuncts of every `WHERE`
    pub wheres: Vec<E>,
    /// the expressions of every `EVAL`
    pub evals: Vec<E>,
    /// the first `STATS`: aggregates (kind, argument) and groups
    pub stats: Option<(Vec<(AggKind, Option<E>)>, Vec<E>)>,
    /// the keys of the first `SORT`: (expression, descending, nulls first)
    pub sort: Option<Vec<(E, bool, bool)>>,
    /// a `LIMIT` comes before the first blocking step
    pub limit_first: bool,
    /// an expression could not be written over the source's fields
    pub opaque: bool,
    /// the request has a `filter`
    pub extra_filter: bool,
}

/// What [`run`] did: rows and values read, and the rows of the first blocking step when it computed them.
pub(super) struct Out {
    pub documents: u64,
    pub values: u64,
    pub rows: Option<Vec<Vec<V>>>,
}

/// Whether the native executor runs: always in a server (the `RYNTAR_ESQL_LEGACY` switch is gone, plan task
/// 13.2; what `prepare` does not take still scrolls); a test may force the legacy source ([`with_legacy`]).
pub(super) fn enabled() -> bool {
    #[cfg(test)]
    if let Some(v) = LEGACY.with(|l| l.get()) {
        return !v;
    }
    true
}

#[cfg(test)]
thread_local! {
    static LEGACY: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Runs `f` with the legacy source forced on or off on this thread.
#[cfg(test)]
pub(crate) fn with_legacy<R>(legacy: bool, f: impl FnOnce() -> R) -> R {
    let old = LEGACY.with(|l| l.replace(Some(legacy)));
    let r = f();
    LEGACY.with(|l| l.set(old));
    r
}

/// Whether a point can never contain (or lie within... be equal to) the shape: its vertices are not all one
/// point once quantized. (`relate` compares points by their quantized coordinates.)
pub(super) fn never_contained(s: &Shape) -> bool {
    let rings = s.rings();
    let mut pts = rings.iter().flatten().flatten().map(|&(lon, lat)| quantized(lat, lon));
    match pts.next() {
        Some(first) => pts.any(|p| p != first),
        None => false,
    }
}

// ---------------------------------------------------------------- the source

/// One shard of the source.
struct Shard {
    index: Arc<Index>,
    snap: Arc<ShardSnapshot>,
    mapping: Arc<Mapping>,
    /// per source field: the latitude column of a `geo_point` field (`None`: the field reads as null)
    cols: Arc<Vec<Option<u32>>>,
    /// per source field: how the doc values of a field of another type are read; empty where only points are
    plain: Arc<Vec<Option<Plain>>>,
    /// start row of every segment in the shard's doc numbering
    bases: Vec<u64>,
}

/// A field whose value is that of its doc values.
#[derive(Clone)]
struct Plain {
    col: u32,
    how: How,
}

#[derive(Clone)]
enum How {
    Whole,
    Unsigned,
    Bool,
    Double,
    /// a keyword, or the key of an address or a version
    Key,
    /// the same in every row: `_index`
    Fixed(String),
}

/// The shards of a plan the native executor takes, with the pushed filter.
pub(super) struct Src {
    shards: Vec<Shard>,
    /// per source field: read from the columns (a `geo_point` field) or always null
    geo: Vec<bool>,
    /// the source's field names
    names: Vec<String>,
    filter: Option<Q>,
    pool: Arc<rayon::ThreadPool>,
}

/// The source when the native executor can read it with the legacy result: concrete index names (no alias,
/// wildcard, data stream), every field either a plain `geo_point` (its columns hold what `_source` parses to:
/// no `null_value`, `copy_to` into it, `ignore_malformed`, multi-field or alias) on every index or of a type
/// the legacy source reads as null, no multi-valued point in any segment, no request `filter`.
pub(super) fn prepare(srv: &Server, p: &Plan, expr: &str, fields: &[(String, Ty)]) -> Option<Src> {
    if exec::legacy_enabled() {
        return None;
    }
    if !fields.iter().all(|(_, t)| matches!(t, Ty::GeoPoint | Ty::Unsupported)) {
        return prepare_plain(srv, p, expr, fields);
    }
    if p.native.extra_filter {
        return None;
    }
    let names: Vec<&str> = expr.split(',').map(str::trim).collect();
    if names
        .iter()
        .any(|n| n.is_empty() || n.contains(['*', '?', ':']) || n.starts_with(['-', '.', '<']))
    {
        return None;
    }
    let indices = srv.cat().resolve(expr, true).ok()?;
    if indices.len() != names.len() || !indices.iter().all(|i| names.contains(&i.name.as_str())) {
        return None;
    }
    let geo: Vec<bool> = fields.iter().map(|(_, t)| *t == Ty::GeoPoint).collect();
    if fields.iter().any(|(_, t)| !matches!(t, Ty::GeoPoint | Ty::Unsupported)) {
        return None;
    }
    let mut shards = Vec::new();
    for i in &indices {
        // (a search says what is wrong with it)
        if i.broken().is_some() {
            return None;
        }
        let m = i.mapping();
        if m.declared
            .get("_source")
            .is_some_and(|s| s != &json!({"enabled": true}))
        {
            return None;
        }
        let mut cols = Vec::with_capacity(fields.len());
        for ((name, _), g) in fields.iter().zip(&geo) {
            if !g {
                cols.push(None);
                continue;
            }
            let f = m.get(name)?;
            let plain = matches!(f.ty, FType::GeoPoint)
                && f.null_value.is_none()
                && f.copy_from.is_empty()
                && !f.ignore_malformed
                && f.alias_of.is_none()
                && (f.source_path.is_empty() || f.source_path == *name)
                && f.extra.get("doc_values") != Some(&J::Bool(false));
            if !plain {
                return None;
            }
            cols.push(Some(f.col));
        }
        let cols = Arc::new(cols);
        let mapping = m;
        for s in &i.shards {
            let snap = s.snapshot();
            let mut bases = Vec::with_capacity(snap.segs.len());
            let mut base = 0u64;
            for st in &snap.segs {
                if cols
                    .iter()
                    .flatten()
                    .any(|c| st.seg.multi.contains_key(c) || st.seg.multi.contains_key(&(c + 1)))
                {
                    return None;
                }
                bases.push(base);
                base += st.seg.rows as u64;
            }
            shards.push(Shard {
                index: i.clone(),
                snap,
                mapping: mapping.clone(),
                cols: cols.clone(),
                plain: Arc::default(),
                bases,
            });
        }
    }
    let filter = if p.filter.is_empty() {
        None
    } else {
        Some(crate::query::parse(&json!({"bool": {"filter": p.filter}})).ok()?)
    };
    Some(Src {
        shards,
        geo,
        names: fields.iter().map(|(n, _)| n.clone()).collect(),
        filter,
        pool: srv.pool.clone(),
    })
}

/// How the field `name` of the type `ty` is read from the columns of an index (that may not have it); `None`: only
/// `_source` tells its values.
fn plain_of(i: &Index, m: &Mapping, name: &str, ty: Ty, segs: &[Arc<ShardSnapshot>]) -> Option<Option<Plain>> {
    if name == "_index" {
        return Some(Some(Plain {
            col: 0,
            how: How::Fixed(i.name.clone()),
        }));
    }
    let Some(mut f) = m.get(name) else {
        // (what `METADATA` names is no field)
        return (!name.starts_with('_')).then_some(None);
    };
    if ty == Ty::Text {
        // (as `field_value`: the keyword under a text, unless it left a value out)
        let (k, longest) = keyword_under(m, f)?;
        let left_out = |st: &SegState| {
            let names = st.seg.ignored.values();
            longest < usize::MAX && names.into_iter().any(|l| l.iter().any(|n| **n == *k.path))
        };
        if segs.iter().any(|s| s.segs.iter().any(left_out)) {
            return None;
        }
        f = k;
    }
    let kept = f
        .extra
        .get("doc_values")
        .is_none_or(|v| v == &J::Bool(true) || v == "true");
    if !kept || f.constant.is_some() || f.alias_of.is_some() || f.scaling.is_some() || f.token_count.is_some() {
        return None;
    }
    let how = match f.type_name() {
        "long" | "integer" | "short" | "byte" | "date" => How::Whole,
        "unsigned_long" => How::Unsigned,
        "boolean" => How::Bool,
        "double" | "float" | "half_float" => How::Double,
        "keyword" | "ip" | "version" => How::Key,
        _ => return None,
    };
    Some(Some(Plain { col: f.col, how }))
}

/// Whether a segment finds the documents of `q` on its own: a search changes other queries before it runs them.
fn simple(q: &J, deep: usize) -> bool {
    let Some((kind, body)) = q.as_object().filter(|o| o.len() == 1).and_then(|o| o.iter().next()) else {
        return false;
    };
    let all = |v: &J| match v {
        J::Array(a) => a.iter().all(|q| simple(q, deep + 1)),
        q => simple(q, deep + 1),
    };
    deep < 50
        && match kind.as_str() {
            "bool" => body.as_object().is_some_and(|o| {
                o.iter().all(|(k, v)| match k.as_str() {
                    "must" | "filter" | "should" | "must_not" => all(v),
                    "minimum_should_match" | "boost" => true,
                    _ => false,
                })
            }),
            "constant_score" => body.get("filter").is_some_and(|q| simple(q, deep + 1)),
            "terms" => body.as_object().is_some_and(|o| o.values().all(|v| !v.is_object())),
            "match_all" | "match_none" | "term" | "range" | "exists" | "prefix" | "wildcard" | "match"
            | "match_phrase" => true,
            _ => false,
        }
}

/// The source of a plan that reads doc values (points are read from `_source` then: all of a point is only there).
fn prepare_plain(srv: &Server, p: &Plan, expr: &str, fields: &[(String, Ty)]) -> Option<Src> {
    if srv.node.get().is_some() || !p.filter.iter().all(|q| simple(q, 0)) {
        return None;
    }
    let named = crate::scope::narrow(srv, "POST", "_search", Some(expr)).ok()?;
    let expr = named.as_deref().unwrap_or(expr);
    let cat = srv.cat().clone();
    let indices = cat.resolve(expr, true).ok()?;
    // (an alias may show some documents only, or some shards)
    if cat.alias_filter(expr).is_some() || cat.alias_routings(expr).values().any(Option::is_some) {
        return None;
    }
    let mut shards = Vec::new();
    for i in &indices {
        // (a search says what is wrong with it)
        i.check_whole().ok()?;
        let m = i.mapping();
        let snaps: Vec<Arc<ShardSnapshot>> = i.shards.iter().map(|s| s.snapshot()).collect();
        let plain = fields
            .iter()
            .map(|(name, ty)| match ty {
                Ty::Unsupported => Some(None),
                _ => plain_of(i, &m, name, *ty, &snaps),
            })
            .collect::<Option<Vec<_>>>()?;
        let plain = Arc::new(plain);
        i.note_search();
        for snap in snaps {
            let mut base = 0u64;
            let bases = snap.segs.iter().map(|st| {
                base += st.seg.rows as u64;
                base - st.seg.rows as u64
            });
            let bases = bases.collect();
            shards.push(Shard {
                index: i.clone(),
                snap,
                mapping: m.clone(),
                cols: Arc::new(vec![None; fields.len()]),
                plain: plain.clone(),
                bases,
            });
        }
    }
    let filter = match p.filter.is_empty() {
        true => None,
        false => Some(crate::query::parse(&json!({"bool": {"filter": p.filter}})).ok()?),
    };
    Some(Src {
        shards,
        geo: vec![false; fields.len()],
        names: fields.iter().map(|(n, _)| n.clone()).collect(),
        filter,
        pool: srv.pool.clone(),
    })
}

/// Runs the plan's source into `ex` (or computes its first blocking step, see the module documentation).
pub(super) fn run(src: &Src, p: &Plan, ex: &mut Exec) -> EsResult<Out> {
    if src.shards.iter().any(|s| !s.plain.is_empty()) {
        return stream(src, ex, None, None);
    }
    if let Some(an) = analyze(p, &src.geo, &src.names) {
        if let Some(out) = stats(src, p, &an)? {
            return Ok(out);
        }
        if let Some(out) = nearest_sort(src, p, &an, ex)? {
            return Ok(out);
        }
        if matches!(an.exacts[..], [Exact::Never]) {
            // no row can pass
            return Ok(Out {
                documents: 0,
                values: 0,
                rows: None,
            });
        }
        if let Some(out) = sparse_stream(src, &an, ex)? {
            return Ok(out);
        }
        return stream(src, ex, None, Some(&an.exacts));
    }
    stream(src, ex, None, None)
}

// ---------------------------------------------------------------- exact conditions

/// A literal shape as the `geo_shape` clause takes it.
#[derive(Clone)]
enum GeoShape {
    Box {
        top: f64,
        left: f64,
        bottom: f64,
        right: f64,
    },
    Rings(crate::geo::QueryShape),
}

/// A bound on `ST_DISTANCE(field, point)` (`field_first`) or `ST_DISTANCE(point, field)`: the distance from
/// the quantized point of the row to the quantized literal, in that argument order, within `lo` and `hi`
/// (value, inclusive).
#[derive(Clone, PartialEq)]
struct Dist {
    field: usize,
    lat: f64,
    lon: f64,
    field_first: bool,
    lo: Option<(f64, bool)>,
    hi: Option<(f64, bool)>,
}

impl Dist {
    fn same_origin(&self, o: &Dist) -> bool {
        self.field == o.field
            && self.lat.to_bits() == o.lat.to_bits()
            && self.lon.to_bits() == o.lon.to_bits()
            && self.field_first == o.field_first
    }

    /// Narrows the bounds with those of `o` (same origin).
    fn and(&mut self, o: &Dist) {
        let tighter = |a: Option<(f64, bool)>, b: Option<(f64, bool)>, low: bool| match (a, b) {
            (None, x) | (x, None) => x,
            (Some(x), Some(y)) => Some(if x.0 == y.0 {
                (x.0, x.1 && y.1)
            } else if (x.0 > y.0) == low {
                x
            } else {
                y
            }),
        };
        self.lo = tighter(self.lo, o.lo, true);
        self.hi = tighter(self.hi, o.hi, false);
    }
}

/// A `WHERE` conjunct whose rows the executor computes exactly (rows with a single point or none).
#[derive(Clone)]
enum Exact {
    Never,
    Geo { field: usize, shape: GeoShape, mode: Mode },
    Dist(Dist),
}

fn flip(op: &str) -> &str {
    match op {
        "<" => ">",
        "<=" => ">=",
        ">" => "<",
        ">=" => "<=",
        o => o,
    }
}

/// The exact form of a conjunct: conditions that all hold exactly when it is true (none: always true), `None`
/// when it has none. A spatial relation that `push` sends to the search is the relation `relate` evaluates and
/// the `geo_shape` clause the search runs (they differ on the edges of a box): the legacy rows satisfy both.
fn exact_of(e: &E, geo: &[bool], names: &[String]) -> Option<Vec<Exact>> {
    let is_geo = |x: &E| matches!(x, E::Col(i) if geo[*i]);
    let col = |x: &E| match x {
        E::Col(i) => *i,
        _ => usize::MAX,
    };
    Some(vec![match e {
        E::Lit(V::B(true)) => return Some(vec![]),
        E::Lit(V::B(false)) | E::Lit(V::Null) => Exact::Never,
        E::Fun(Fun::StRel(rel, None), a, _) if a.len() == 2 => {
            let (field, lit, field_first) = match (&a[0], &a[1]) {
                (x, E::Lit(v)) if is_geo(x) => (col(x), v, true),
                (E::Lit(v), y) if is_geo(y) => (col(y), v, false),
                _ => return None,
            };
            let shape = match lit {
                V::Null => return Some(vec![Exact::Never]),
                V::Shape(s) if !matches!(**s, Shape::Point(..)) => (**s).clone(),
                _ => return None,
            };
            // the clause of what `push` sends for the relation (none for `contains`, `within` the other way)
            let pushed =
                (field_first || matches!(rel, Rel::Intersects | Rel::Disjoint)) && !matches!(rel, Rel::Contains);
            let query_rings = if pushed {
                let q =
                    json!({"geo_shape": {names[field].clone(): {"shape": shape.geojson(), "relation": "intersects"}}});
                match crate::query::parse(&q).ok()? {
                    Q::GeoShape { rings, relation, .. } if relation == "intersects" => Some(rings),
                    _ => return None,
                }
            } else {
                None
            };
            let geo_of = |mode: Mode| {
                let shape = match shape {
                    Shape::BBox(minx, maxx, maxy, miny) => GeoShape::Box {
                        top: maxy,
                        left: minx,
                        bottom: miny,
                        right: maxx,
                    },
                    ref s => GeoShape::Rings(crate::geo::QueryShape::new(s.rings())),
                };
                let mut v = vec![Exact::Geo { field, shape, mode }];
                if let Some(r) = &query_rings {
                    if !matches!(&v[0], Exact::Geo { shape: GeoShape::Rings(x), .. } if x[..] == r[..]) {
                        v.push(Exact::Geo {
                            field,
                            shape: GeoShape::Rings(r.clone()),
                            mode,
                        });
                    }
                }
                v
            };
            return Some(match (rel, field_first) {
                (Rel::Intersects, _) | (Rel::Within, true) | (Rel::Contains, false) => geo_of(Mode::Any),
                (Rel::Disjoint, _) => geo_of(Mode::NotAny),
                (Rel::Contains, true) | (Rel::Within, false) if never_contained(&shape) => vec![Exact::Never],
                _ => return None,
            });
        }
        E::Cmp(op, l, r, _) => {
            let (args, num, op) = match (&**l, &**r) {
                (E::Fun(Fun::StDistance, a, _), E::Lit(v)) => (a, v, *op),
                (E::Lit(v), E::Fun(Fun::StDistance, a, _)) => (a, v, flip(op)),
                _ => return None,
            };
            let num = match num {
                V::Null => return Some(vec![Exact::Never]),
                V::I(_) | V::D(_) => num.f64()?,
                _ => return None,
            };
            if num.is_nan() {
                return Some(vec![Exact::Never]);
            }
            let (field, (lat, lon), field_first) = match (&args[0], &args[1]) {
                (x, E::Lit(V::P(la, lo))) if is_geo(x) => (col(x), (*la, *lo), true),
                (E::Lit(V::P(la, lo)), y) if is_geo(y) => (col(y), (*la, *lo), false),
                (x, E::Lit(V::Null)) | (E::Lit(V::Null), x) if is_geo(x) => return Some(vec![Exact::Never]),
                _ => return None,
            };
            let (lo, hi) = match op {
                "<" => (None, Some((num, false))),
                "<=" => (None, Some((num, true))),
                ">" => (Some((num, false)), None),
                ">=" => (Some((num, true)), None),
                "==" => (Some((num, true)), Some((num, true))),
                _ => return None,
            };
            Exact::Dist(Dist {
                field,
                lat,
                lon,
                field_first,
                lo,
                hi,
            })
        }
        _ => return None,
    }])
}

/// An expression whose evaluation never adds a warning (the legacy source evaluates it on every row; the
/// native paths that skip rows may skip only those).
fn quiet(e: &E) -> bool {
    match e {
        E::Lit(_) | E::Col(_) => true,
        E::Cmp(_, a, b, _) | E::And(a, b) | E::Or(a, b) => quiet(a) && quiet(b),
        // (what is computed of distances and coordinates stays far below the largest number)
        E::Arith(op, a, b, Ty::Double, _) => {
            let divides = matches!(*op, "/" | "%");
            let small = |e: &E| !matches!(e, E::Lit(v) if v.f64().is_none_or(|d| d.abs() > 1e9));
            quiet(a)
                && quiet(b)
                && small(a)
                && small(b)
                && (!divides || matches!(&**b, E::Lit(v) if v.f64().is_some_and(|d| d.abs() >= 1e-9)))
        }
        E::Not(a, _) | E::IsNull(a, _) | E::Neg(a, Ty::Double, _) => quiet(a),
        E::Fun(f, a, _) => {
            a.iter().all(quiet)
                && match f {
                    Fun::StDistance | Fun::StRel(_, None) | Fun::StX | Fun::StY | Fun::StEnvelope | Fun::StSide(_) => {
                        true
                    }
                    // (a string literal would be folded; a column is a point or null)
                    Fun::ToString(_) | Fun::ToGeopoint | Fun::ToGeoshape(_) => {
                        !matches!(a.first(), Some(E::Lit(V::S(_))))
                    }
                    Fun::StGeohash => matches!(a.get(1), Some(E::Lit(V::I(p))) if (1..=12).contains(p)),
                    Fun::StGeotile => matches!(a.get(1), Some(E::Lit(V::I(p))) if (0..=29).contains(p)),
                    _ => false,
                }
        }
        _ => false,
    }
}

/// The steps before the first blocking one when the native paths understand them: every condition exact,
/// every `EVAL` quiet, no `LIMIT` first.
struct Analysis {
    exacts: Vec<Exact>,
}

fn analyze(p: &Plan, geo: &[bool], names: &[String]) -> Option<Analysis> {
    let n = &p.native;
    if n.opaque || (n.limit_first && (n.stats.is_some() || n.sort.is_some())) || !n.evals.iter().all(quiet) {
        return None;
    }
    let mut exacts: Vec<Exact> = Vec::new();
    for w in &n.wheres {
        for x in exact_of(w, geo, names)? {
            match x {
                Exact::Dist(d) => match exacts.iter_mut().find_map(|x| match x {
                    Exact::Dist(o) if o.same_origin(&d) => Some(o),
                    _ => None,
                }) {
                    Some(o) => o.and(&d),
                    None => exacts.push(Exact::Dist(d)),
                },
                x => exacts.push(x),
            }
        }
    }
    if exacts.iter().any(|x| matches!(x, Exact::Never)) {
        exacts = vec![Exact::Never];
    }
    Some(Analysis { exacts })
}

// ---------------------------------------------------------------- distances over the geo index

const R: f64 = crate::geo::EARTH_MEAN_RADIUS_M;

/// The rows of a [`Dist`] as a region of the geo index: cells by bounds of the distance (widened far beyond
/// the error of Lucene's sloppy haversine), points by the distance itself, which the encoded point gives
/// exactly (the quantized coordinates are the encoded ones times the steps).
struct DistRegion<'a> {
    d: &'a Dist,
    qlat: f64,
    qlon: f64,
}

impl<'a> DistRegion<'a> {
    fn new(d: &'a Dist) -> DistRegion<'a> {
        let (qlat, qlon) = quantized(d.lat, d.lon);
        DistRegion { d, qlat, qlon }
    }

    /// `ST_DISTANCE` of a row whose quantized point is (lat, lon).
    #[inline]
    fn dist(&self, lat: f64, lon: f64) -> f64 {
        if self.d.field_first {
            crate::sloppy::haversin_meters(lat, lon, self.qlat, self.qlon)
        } else {
            crate::sloppy::haversin_meters(self.qlat, self.qlon, lat, lon)
        }
    }

    #[inline]
    fn dist_enc(&self, lat: i32, lon: i32) -> f64 {
        self.dist(lat as f64 * crate::geo::LAT_STEP, lon as f64 * crate::geo::LON_STEP)
    }

    /// The comparisons of the conjuncts, as `eval` makes them (`partial_cmp` of doubles).
    #[inline]
    fn ok(&self, d: f64) -> bool {
        self.d.lo.is_none_or(|(v, inc)| if inc { d >= v } else { d > v })
            && self.d.hi.is_none_or(|(v, inc)| if inc { d <= v } else { d < v })
    }

    /// A lower bound of the distance of every point a cell can hold.
    fn lower(&self, c: &Cell) -> f64 {
        let (s, n, w, e) = c.degrees();
        gix::min_angle(self.qlat, self.qlon, s, n, w, e) * R * (1.0 - 1e-5) - 2.0
    }

    fn upper(&self, c: &Cell) -> f64 {
        let (s, n, w, e) = c.degrees();
        gix::max_angle(self.qlat, self.qlon, s, n, w, e) * R * (1.0 + 1e-5) + 2.0
    }
}

impl Region for DistRegion<'_> {
    fn relate(&self, c: &Cell) -> gix::Rel {
        let lb = self.lower(c);
        if self.d.hi.is_some_and(|(v, _)| lb > v) {
            return gix::Rel::Disjoint;
        }
        let ub = self.upper(c);
        if self.d.lo.is_some_and(|(v, _)| ub < v) {
            return gix::Rel::Disjoint;
        }
        if self.d.lo.is_none_or(|(v, _)| lb > v) && self.d.hi.is_none_or(|(v, _)| ub < v) {
            gix::Rel::Within
        } else {
            gix::Rel::Crosses
        }
    }

    #[inline]
    fn test(&self, lat: i32, lon: i32) -> Hit {
        if self.ok(self.dist_enc(lat, lon)) {
            Hit::In
        } else {
            Hit::Out
        }
    }
}

// ---------------------------------------------------------------- points of a segment

/// The points of one `geo_point` field of a segment, read by row.
struct Pts {
    lat: Option<Col>,
    lon: Option<Col>,
    /// the decoded columns (cached by the segment), when many rows are read
    dense: Option<(Arc<Dv>, Arc<Dv>)>,
}

/// Rows read per row of the segment from which the decoded columns are used.
const DENSE: u64 = 32;

#[inline]
fn bit(valid: &[u64], i: usize) -> bool {
    valid.get(i / 64).is_some_and(|w| w >> (i % 64) & 1 == 1)
}

impl Pts {
    fn open(st: &SegState, col: u32, reads: u64) -> EsResult<Pts> {
        Pts::open_with(st, col, reads * DENSE >= st.seg.rows as u64)
    }

    /// The points of a segment read once in a single pass: the decoded columns when the cache holds them, the
    /// blocks otherwise (decoding the whole columns into the cache costs as much, and those of a large field
    /// push each other out of it).
    fn open_once(st: &SegState, col: u32) -> EsResult<Pts> {
        Pts::open_with(st, col, false)
    }

    /// `build`: the decoded columns, built into the cache if missing; else only when cached.
    fn open_with(st: &SegState, col: u32, build: bool) -> EsResult<Pts> {
        let seg = &st.seg;
        let mut p = Pts {
            lat: Col::open(seg, col)?,
            lon: Col::open(seg, col + 1)?,
            dense: None,
        };
        if p.lat.is_some() && p.lon.is_some() {
            let cached = |c: u32| crate::index::STRUCTS.get::<Dv>((seg.reader.file_id(), 10, c));
            let pair = if build {
                Some((seg.dv(col)?, seg.dv(col + 1)?))
            } else {
                cached(col).zip(cached(col + 1))
            };
            if let Some((a, b)) = pair {
                if matches!((&*a, &*b), (Dv::F { .. }, Dv::F { .. })) {
                    p.dense = Some((a, b));
                }
            }
        }
        Ok(p)
    }

    /// `f(row, point)` for every row of `docs` in row order (`None`: no point).
    fn each(&self, docs: &RoaringBitmap, f: impl FnMut(u32, Option<(f64, f64)>)) -> EsResult<()> {
        self.each_in(docs, 0..u32::MAX, f)
    }

    /// [`Pts::each`] for the rows of `docs` in `rows`.
    fn each_in(
        &self,
        docs: &RoaringBitmap,
        rows: std::ops::Range<u32>,
        mut f: impl FnMut(u32, Option<(f64, f64)>),
    ) -> EsResult<()> {
        if let Some((a, b)) = &self.dense {
            let (Dv::F { vals: la, valid: va }, Dv::F { vals: lo, valid: vo }) = (&**a, &**b) else {
                unreachable!("dense columns are of doubles");
            };
            for r in docs.range(rows) {
                let i = r as usize;
                let ok = i < la.len()
                    && i < lo.len()
                    && va.as_ref().is_none_or(|v| v.get(i))
                    && vo.as_ref().is_none_or(|v| v.get(i));
                f(r, ok.then(|| (la[i], lo[i])));
            }
            return Ok(());
        }
        let (Some(la), Some(lo)) = (&self.lat, &self.lon) else {
            docs.range(rows).for_each(|r| f(r, None));
            return Ok(());
        };
        let br = la.block_rows() as u32;
        let (mut lav, mut lov, mut va, mut vo) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut ca, mut co) = (la.cursor(), lo.cursor());
        let (Some(first), Some(last)) = (docs.range(rows.clone()).next(), docs.range(rows.clone()).next_back()) else {
            return Ok(());
        };
        for b in first / br..=(last / br).min(la.blocks().saturating_sub(1) as u32) {
            let start = b * br;
            let n = la.rows_in_block(b as usize) as u32;
            let range = start.max(rows.start)..(start + n).min(rows.end);
            let k = docs.range_cardinality(range.clone());
            if k == 0 {
                continue;
            }
            if k * 16 < n as u64 {
                for r in docs.range(range) {
                    let pt = match (ca.f64(r)?, co.f64(r)?) {
                        (Some(a), Some(b)) => Some((a, b)),
                        _ => None,
                    };
                    f(r, pt);
                }
            } else if la.block_meta(b as usize).null_count < n {
                la.decode_f64(b as usize, &mut lav, &mut va)?;
                lo.decode_f64(b as usize, &mut lov, &mut vo)?;
                for r in docs.range(range) {
                    let i = (r - start) as usize;
                    f(r, (bit(&va, i) && bit(&vo, i)).then(|| (lav[i], lov[i])));
                }
            } else {
                docs.range(range).for_each(|r| f(r, None));
            }
        }
        Ok(())
    }
}

/// The live rows of a segment.
fn live_rows(st: &SegState) -> RoaringBitmap {
    let mut b = RoaringBitmap::new();
    b.insert_range(0..st.seg.rows);
    if let Some(d) = &st.deletes {
        b -= &**d;
    }
    b
}

fn subtract_deletes(b: &mut RoaringBitmap, st: &SegState) {
    if let Some(d) = &st.deletes {
        *b -= &**d;
    }
}

/// The geo `leaf` of an exact spatial condition in a segment.
fn geo_leaf(st: &SegState, col: u32, shape: &GeoShape, mode: Mode) -> EsResult<GeoLeaf> {
    let pred = match shape {
        GeoShape::Box {
            top,
            left,
            bottom,
            right,
        } => Pred::Box {
            top: *top,
            left: *left,
            bottom: *bottom,
            right: *right,
        },
        GeoShape::Rings(r) => Pred::shape(r),
    };
    GeoLeaf::new(st, col, pred, mode, None)
}

/// The live rows of a segment within a distance bound.
fn dist_rows(st: &SegState, col: u32, d: &Dist) -> EsResult<RoaringBitmap> {
    let reg = DistRegion::new(d);
    let mut b = RoaringBitmap::new();
    match gix::open(&st.seg, col)? {
        Some(vx) => {
            let f = gix::search(&vx, &reg);
            vx.rows_dense(&f.ranges, &f.hits, &mut b)?;
            subtract_deletes(&mut b, st);
        }
        None => {
            let pts = Pts::open(st, col, st.seg.rows as u64)?;
            let mut hits = Vec::new();
            pts.each(&live_rows(st), |r, p| {
                if let Some((la, lo)) = p {
                    let (qa, qo) = quantized(la, lo);
                    if reg.ok(reg.dist(qa, qo)) {
                        hits.push(r);
                    }
                }
            })?;
            b.extend(hits);
        }
    }
    Ok(b)
}

/// The live rows of a segment that satisfy every exact condition.
fn select(sh: &Shard, st: &SegState, exacts: &[Exact]) -> EsResult<RoaringBitmap> {
    let mut sel: Option<RoaringBitmap> = None;
    for x in exacts {
        let b = match x {
            Exact::Never => RoaringBitmap::new(),
            Exact::Geo { field, shape, mode } => {
                let Some(col) = sh.cols[*field] else {
                    return Ok(RoaringBitmap::new());
                };
                let leaf = geo_leaf(st, col, shape, *mode)?;
                match &sel {
                    Some(s) => {
                        // the points of the rows selected so far (single-valued fields)
                        let pts = Pts::open(st, col, s.len())?;
                        let mut keep = Vec::with_capacity(s.len() as usize);
                        pts.each(s, |r, p| {
                            if p.is_some_and(|(la, lo)| leaf.test_point(la, lo)) {
                                keep.push(r);
                            }
                        })?;
                        RoaringBitmap::from_sorted_iter(keep).unwrap_or_default()
                    }
                    None => exec::live_matches(&leaf, st, None)?,
                }
            }
            Exact::Dist(d) => {
                let Some(col) = sh.cols[d.field] else {
                    return Ok(RoaringBitmap::new());
                };
                dist_rows(st, col, d)?
            }
        };
        sel = Some(match sel {
            Some(mut s) => {
                s &= b;
                s
            }
            None => b,
        });
        if sel.as_ref().is_some_and(|s| s.is_empty()) {
            break;
        }
    }
    Ok(sel.unwrap_or_else(|| live_rows(st)))
}

/// The number of live rows of a segment that satisfy every exact condition.
fn count(sh: &Shard, st: &SegState, exacts: &[Exact]) -> EsResult<u64> {
    match exacts {
        [] => Ok(st.live_count()),
        [Exact::Never] => Ok(0),
        [Exact::Geo { field, shape, mode }] => {
            let Some(col) = sh.cols[*field] else { return Ok(0) };
            // rows with a point in the region by the index, then those without (a disjoint), deletes last
            let any = geo_leaf(st, col, shape, Mode::Any)?;
            if let (Some(n), Some(points)) = (any.count_any()?, any.point_count()) {
                let n = if *mode == Mode::Any { n } else { points - n };
                let dead = match st.deletes.as_ref().filter(|d| !d.is_empty()) {
                    None => 0,
                    Some(del) => {
                        let leaf = geo_leaf(st, col, shape, *mode)?;
                        leaf.bitmap(Some(&Within::Set(del)))?.len()
                    }
                };
                return Ok(n - dead);
            }
            let leaf = geo_leaf(st, col, shape, *mode)?;
            match exec::exact_live_count(&leaf, st)? {
                Some(n) => Ok(n),
                None => Ok(exec::live_matches(&leaf, st, None)?.len()),
            }
        }
        [Exact::Dist(d)] => {
            let Some(col) = sh.cols[d.field] else { return Ok(0) };
            let Some(vx) = gix::open(&st.seg, col)? else {
                return Ok(dist_rows(st, col, d)?.len());
            };
            let reg = DistRegion::new(d);
            let f = gix::search(&vx, &reg);
            let n = f.range_entries + f.hits.len() as u64;
            match st.deletes.as_ref().filter(|d| !d.is_empty()) {
                None => Ok(n),
                Some(del) => {
                    // deleted rows the condition holds for
                    let pts = Pts::open(st, col, del.len())?;
                    let mut dead = 0u64;
                    pts.each(del, |_, p| {
                        if let Some((la, lo)) = p {
                            let (qa, qo) = quantized(la, lo);
                            if reg.ok(reg.dist(qa, qo)) {
                                dead += 1;
                            }
                        }
                    })?;
                    Ok(n - dead)
                }
            }
        }
        _ => Ok(select(sh, st, exacts)?.len()),
    }
}

/// `f` over every segment of every shard, in parallel; results by shard, then segment.
fn per_segment<T: Send>(
    src: &Src,
    f: impl Fn(&Shard, usize, &SegState) -> EsResult<T> + Sync,
) -> EsResult<Vec<Vec<T>>> {
    use rayon::prelude::*;
    let jobs: Vec<(usize, usize)> = src
        .shards
        .iter()
        .enumerate()
        .flat_map(|(i, s)| (0..s.snap.segs.len()).map(move |j| (i, j)))
        .collect();
    // (the biggest segments first, so that the small ones fill the gaps at the end)
    let mut order: Vec<usize> = (0..jobs.len()).collect();
    order.sort_by_key(|&k| std::cmp::Reverse(src.shards[jobs[k].0].snap.segs[jobs[k].1].seg.rows));
    let mode = crate::exec::Mode::current();
    let done: Vec<(usize, EsResult<T>)> = src.pool.install(|| {
        order
            .par_iter()
            .map(|&k| {
                let (i, j) = jobs[k];
                let sh = &src.shards[i];
                (k, mode.run(|| f(sh, j, &sh.snap.segs[j])))
            })
            .collect()
    });
    let mut slots: Vec<Option<T>> = (0..jobs.len()).map(|_| None).collect();
    for (k, r) in done {
        slots[k] = Some(r?);
    }
    let mut out: Vec<Vec<T>> = src.shards.iter().map(|_| Vec::new()).collect();
    for ((i, _), t) in jobs.iter().zip(slots) {
        if let Some(t) = t {
            out[*i].push(t);
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------- STATS

/// Quantized coordinates are whole multiples of 2⁻³⁰ degrees: latitude `45 · encoded`, longitude
/// `90 · encoded` in those units.
const GRID: f64 = (1u64 << 30) as f64;

/// The state a compensated sum (`kahan`) of quantized coordinates ends in, from their exact total in units
/// of 2⁻³⁰ (see `aggs::geoblock::exact_total` for why the order does not matter): its sum.
fn kahan_total(t: i128) -> f64 {
    (t as f64) / GRID
}

/// Sums of the quantized points of one field over a selection.
#[derive(Default, Clone, Copy)]
struct Sums {
    lat: i128,
    lon: i128,
    n: u64,
}

impl From<crate::geototals::Total> for Sums {
    fn from(t: crate::geototals::Total) -> Sums {
        Sums {
            lat: t.lat as i128 * 45,
            lon: t.lon as i128 * 90,
            n: t.n,
        }
    }
}

/// Rows from which a segment's sums are split over several threads, and rows of one part (a whole number of
/// blocks): a large segment would otherwise keep one thread busy while the others wait.
const PAR_ROWS: u64 = 1 << 14;
const PART_ROWS: u32 = 1 << 16;

/// The sums of the points of `docs`. They are exact integers, so the parts can be added in any order.
fn sums(st: &SegState, col: u32, docs: &RoaringBitmap) -> EsResult<Sums> {
    use rayon::prelude::*;
    if let Some(t) = crate::geototals::total(&st.seg, col, docs)? {
        return Ok(t.into());
    }
    let pts = Pts::open_once(st, col)?;
    let (Some(first), Some(last)) = (docs.min(), docs.max()) else {
        return Ok(Sums::default());
    };
    if docs.len() < PAR_ROWS {
        return sums_in(&pts, docs, first..last + 1);
    }
    let br = pts.lat.as_ref().map_or(1, |c| c.block_rows() as u32).max(1);
    let per = (PART_ROWS / br).max(1) * br;
    let parts: Vec<std::ops::Range<u32>> = (first - first % per..=last)
        .step_by(per as usize)
        .map(|a| a.max(first)..a.saturating_add(per).min(last + 1))
        .collect();
    let mode = crate::exec::Mode::current();
    let one = |r: &std::ops::Range<u32>| mode.run(|| sums_in(&pts, docs, r.clone()));
    let done: Vec<EsResult<Sums>> = parts.par_iter().map(one).collect();
    let mut t = Sums::default();
    for s in done {
        let s = s?;
        t.lat += s.lat;
        t.lon += s.lon;
        t.n += s.n;
    }
    Ok(t)
}

fn sums_in(pts: &Pts, docs: &RoaringBitmap, rows: std::ops::Range<u32>) -> EsResult<Sums> {
    let (mut a, mut b, mut n) = (0i128, 0i128, 0u64);
    let (mut pa, mut pb) = (0i64, 0i64);
    let mut k = 0u32;
    pts.each_in(docs, rows, |_, p| {
        if let Some((la, lo)) = p {
            let (ea, eo) = crate::geo::encode(la, lo);
            pa += ea as i64;
            pb += eo as i64;
            n += 1;
            k += 1;
            if k == 1 << 30 {
                (a, b, pa, pb, k) = (a + pa as i128, b + pb as i128, 0, 0, 0);
            }
        }
    })?;
    Ok(Sums {
        lat: (a + pa as i128) * 45,
        lon: (b + pb as i128) * 90,
        n,
    })
}

/// `STATS` without groups of `COUNT(*)`, `COUNT(field)`, `ST_CENTROID_AGG(field)`, and `STATS COUNT(*) BY`
/// a grid cell of a field, after exact conditions.
fn stats(src: &Src, p: &Plan, an: &Analysis) -> EsResult<Option<Out>> {
    let Some((aggs, groups)) = &p.native.stats else {
        return Ok(None);
    };
    if !p
        .steps
        .iter()
        .take_while(|s| !matches!(s, Step::Stats(..) | Step::Sort(..)))
        .all(|s| matches!(s, Step::Eval(_) | Step::Where(_) | Step::Project(_)))
    {
        return Ok(None);
    }
    if !groups.is_empty() {
        return grid_stats(src, aggs, groups, an);
    }
    // the field each aggregate reads: None for COUNT(*)
    let field_of = |e: &E| match e {
        E::Col(i) if src.geo[*i] => Some(*i),
        E::Fun(Fun::ToGeopoint, a, _) if a.len() == 1 => match a[0] {
            E::Col(i) if src.geo[i] => Some(i),
            _ => None,
        },
        _ => None,
    };
    let mut reads: Vec<Option<usize>> = Vec::new();
    for (kind, arg) in aggs {
        reads.push(match (kind, arg) {
            (AggKind::CountStar, _) => None,
            (AggKind::Count, Some(E::Col(i))) if src.geo[*i] => Some(*i),
            (AggKind::Centroid, Some(e)) => match field_of(e) {
                Some(i) => Some(i),
                None => return Ok(None),
            },
            _ => return Ok(None),
        });
    }
    let mut fields: Vec<usize> = reads.iter().flatten().copied().collect();
    fields.sort_unstable();
    fields.dedup();
    let exacts = &an.exacts;
    // per segment: rows, then the sums of every field read
    let parts = per_segment(src, |sh, _, st| -> EsResult<(u64, Vec<Sums>)> {
        if fields.is_empty() {
            return Ok((count(sh, st, exacts)?, Vec::new()));
        }
        // the points of one region of the only field read: totalled by the geo index
        if let ([Exact::Geo { field, shape, mode }], [f]) = (exacts.as_slice(), fields.as_slice()) {
            if let (true, Some(col)) = (field == f, sh.cols[*f]) {
                if let Some(t) = geo_leaf(st, col, shape, *mode)?.geo_total(st, col)? {
                    return Ok((t.n, vec![t.into()]));
                }
            }
        }
        let sel = select(sh, st, exacts)?;
        let mut out = Vec::with_capacity(fields.len());
        for &f in &fields {
            out.push(match sh.cols[f] {
                Some(col) => sums(st, col, &sel)?,
                None => Sums::default(),
            });
        }
        Ok((sel.len(), out))
    })?;
    let mut rows = 0u64;
    let mut tot = vec![Sums::default(); fields.len()];
    for (n, s) in parts.iter().flatten() {
        rows += n;
        for (t, x) in tot.iter_mut().zip(s) {
            t.lat += x.lat;
            t.lon += x.lon;
            t.n += x.n;
        }
    }
    let row: Vec<V> = aggs
        .iter()
        .zip(&reads)
        .map(|((kind, _), f)| {
            let s = f.map(|f| tot[fields.iter().position(|&x| x == f).unwrap_or(0)]);
            match (kind, s) {
                (AggKind::Count, Some(s)) => V::I(s.n as i64),
                (AggKind::Centroid, Some(s)) if s.n > 0 => {
                    let w = s.n as f64;
                    V::P(kahan_total(s.lat) / w, kahan_total(s.lon) / w)
                }
                (AggKind::Centroid, _) => V::Null,
                _ => V::I(rows as i64),
            }
        })
        .collect();
    Ok(Some(Out {
        documents: rows,
        values: tot.iter().map(|s| s.n).sum(),
        rows: Some(vec![row]),
    }))
}

/// One cell's rows in a shard: count, first row (shard-local doc), a point of it.
type CellAcc = (u64, u64, (f64, f64));

/// A hasher of cell keys (one multiply; the keys are not chosen by clients beyond their points).
#[derive(Default, Clone, Copy)]
struct CellHash;

struct CellHasher(u64);

impl std::hash::BuildHasher for CellHash {
    type Hasher = CellHasher;
    fn build_hasher(&self) -> CellHasher {
        CellHasher(0)
    }
}

impl std::hash::Hasher for CellHasher {
    fn finish(&self) -> u64 {
        self.0 ^ self.0 >> 29
    }
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.write_u64(b as u64);
        }
    }
    fn write_u64(&mut self, v: u64) {
        self.0 = (self.0.rotate_left(5) ^ v).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
    fn write_u8(&mut self, v: u8) {
        self.write_u64(v as u64);
    }
    fn write_isize(&mut self, v: isize) {
        self.write_u64(v as u64);
    }
}

/// `STATS COUNT(*), ... BY ST_GEOHASH|ST_GEOTILE|ST_GEOHEX(field, precision[, bounds])`.
fn grid_stats(src: &Src, aggs: &[(AggKind, Option<E>)], groups: &[E], an: &Analysis) -> EsResult<Option<Out>> {
    let [E::Fun(f @ (Fun::StGeohash | Fun::StGeotile | Fun::StGeohex), args, at)] = groups else {
        return Ok(None);
    };
    if !aggs.iter().all(|(k, _)| matches!(k, AggKind::CountStar)) || !(2..=3).contains(&args.len()) {
        return Ok(None);
    }
    let (E::Col(field), E::Lit(V::I(prec))) = (&args[0], &args[1]) else {
        return Ok(None);
    };
    let (field, prec) = (*field, *prec);
    let valid = match f {
        Fun::StGeohash => (1..=12).contains(&prec),
        Fun::StGeohex => (0..=15).contains(&prec),
        _ => (0..=29).contains(&prec),
    };
    if !src.geo[field] || !valid || args.get(2).is_some_and(|a| !matches!(a, E::Lit(_))) {
        return Ok(None);
    }
    let f = *f;
    let res = h3o::Resolution::try_from(prec.clamp(0, 15) as u8).ok();
    // the cell of a point; a point H3 refuses gets a key of its own (its group value is null)
    let key_of = |la: f64, lo: f64| -> u64 {
        match f {
            Fun::StGeohash => geohash_value(la, lo, prec as u32),
            Fun::StGeotile => unreachable!("the tiles of a segment go through its rows of tiles"),
            _ => match (res, h3o::LatLng::new(la, lo)) {
                (Some(res), Ok(ll)) => u64::from(ll.to_cell(res)),
                _ => u64::MAX,
            },
        }
    };
    let exacts = &an.exacts;
    // per segment: cell → (count, first row, point); rows without a point under `None`
    let parts = per_segment(src, |sh, j, st| -> EsResult<HashMap<Option<u64>, CellAcc, CellHash>> {
        let mut m: HashMap<Option<u64>, CellAcc, CellHash> = HashMap::default();
        // geo conditions on the grouped field after the first are tested on the points read for the cells
        let later = exacts.len() > 1
            && sh.cols[field].is_some()
            && exacts[1..]
                .iter()
                .all(|x| matches!(x, Exact::Geo { field: f, .. } if *f == field));
        let (sel, tests) = if later {
            let col = sh.cols[field].unwrap_or_default();
            let tests = exacts[1..]
                .iter()
                .map(|x| match x {
                    Exact::Geo { shape, mode, .. } => geo_leaf(st, col, shape, *mode),
                    _ => unreachable!(),
                })
                .collect::<EsResult<Vec<GeoLeaf>>>()?;
            (select(sh, st, &exacts[..1])?, tests)
        } else {
            (select(sh, st, exacts)?, Vec::new())
        };
        let base = sh.bases[j];
        let Some(col) = sh.cols[field] else {
            if let Some(first) = sel.min() {
                m.insert(None, (sel.len(), base + first as u64, (0.0, 0.0)));
            }
            return Ok(m);
        };
        let pts = Pts::open(st, col, sel.len())?;
        // (as `geotile_value`, the row of a tile without its logarithm for most points)
        let mut rows = crate::geo::TileRows::new(1u32 << prec.clamp(0, 29));
        let mut key_of = |la: f64, lo: f64| -> u64 {
            if f != Fun::StGeotile {
                return key_of(la, lo);
            }
            let (qa, qo) = quantized(la, lo);
            let tiles = 1u32 << prec;
            (prec as u64) << 58 | (crate::geo::tile_x(qo, tiles) as u64) << 29 | rows.y(qa) as u64
        };
        let mut short = None;
        pts.each(&sel, |r, p| {
            if short.is_some() {
                return;
            }
            if !tests.is_empty() && !p.is_some_and(|(la, lo)| tests.iter().all(|t| t.test_point(la, lo))) {
                return;
            }
            let key = p.map(|(la, lo)| key_of(la, lo));
            let before = m.len();
            m.entry(key).or_insert((0, base + r as u64, p.unwrap_or((0.0, 0.0)))).0 += 1;
            // (small cells: there may be one for every document)
            if m.len() > before && m.len().is_multiple_of(CELLS) {
                short = crate::memgov::check_search("esql").err();
            }
        })?;
        match short {
            Some(e) => Err(e),
            None => Ok(m),
        }
    })?;
    // cells over all shards: count, first position (doc, shard), a point
    let mut cells: HashMap<Option<u64>, (u64, (u64, usize), (f64, f64))> = HashMap::new();
    let mut documents = 0u64;
    for (si, segs) in parts.into_iter().enumerate() {
        for m in segs {
            for (k, (n, doc, pt)) in m {
                documents += n;
                if cells.len() % CELLS == CELLS - 1 {
                    crate::memgov::check_search("esql")?;
                }
                let e = cells.entry(k).or_insert((0, (doc, si), pt));
                e.0 += n;
                if (doc, si) < e.1 {
                    e.1 = (doc, si);
                    e.2 = pt;
                }
            }
        }
    }
    // the group value of every cell, as the row's evaluation gives it (the bounds may turn it into null)
    let mut w = Warnings::default();
    let third: Vec<V> = args
        .get(2)
        .map(|a| match a {
            E::Lit(v) => v.clone(),
            _ => V::Null,
        })
        .into_iter()
        .collect();
    let mut groups_out: Vec<(String, V, u64, (u64, usize))> = Vec::new();
    let mut by_key: HashMap<String, usize> = HashMap::new();
    for (k, (n, pos, (la, lo))) in cells {
        if groups_out.len() % CELLS == CELLS - 1 {
            crate::memgov::check_search("esql")?;
        }
        let v = match k {
            None => V::Null,
            Some(_) => {
                let mut a = vec![V::P(la, lo), V::I(prec)];
                a.extend(third.iter().cloned());
                shaped(f, &a, *at, &mut w)
            }
        };
        let key = super::group_key(&v);
        match by_key.get(&key) {
            Some(&i) => {
                let g = &mut groups_out[i];
                g.2 += n;
                g.3 = g.3.min(pos);
            }
            None => {
                by_key.insert(key.clone(), groups_out.len());
                groups_out.push((key, v, n, pos));
            }
        }
    }
    groups_out.sort_by_key(|g| g.3);
    let rows: Vec<Vec<V>> = groups_out
        .into_iter()
        .map(|(_, v, n, _)| {
            let mut r: Vec<V> = aggs.iter().map(|_| V::I(n as i64)).collect();
            r.push(v);
            r
        })
        .collect();
    Ok(Some(Out {
        documents,
        values: documents,
        rows: Some(rows),
    }))
}

/// The memory is looked at after so many new cells.
const CELLS: usize = 16 << 10;

// ---------------------------------------------------------------- SORT by distance

/// A cell of the geo index waiting in the best-first walk, by its distance lower bound.
struct Node {
    lb: f64,
    level: u32,
    prefix: u64,
    before: u64,
    n: u64,
}

impl PartialEq for Node {
    fn eq(&self, o: &Self) -> bool {
        self.lb.total_cmp(&o.lb).is_eq()
    }
}
impl Eq for Node {}
impl PartialOrd for Node {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Node {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        // (a max-heap: the smallest bound first)
        o.lb.total_cmp(&self.lb)
    }
}

/// The live rows of the index within the region's bounds whose distance is at most the `k`-th smallest
/// among them (ties included): (distance, row).
fn nearest(vx: &ValueIndex, reg: &DistRegion, k: usize, deletes: Option<&RoaringBitmap>) -> Vec<(f64, u32)> {
    use std::collections::BinaryHeap;
    let mut heap = BinaryHeap::new();
    heap.push(Node {
        lb: 0.0,
        level: 0,
        prefix: 0,
        before: 0,
        n: vx.count(None, None),
    });
    let mut best: BinaryHeap<OrdF64> = BinaryHeap::new();
    let mut kth = f64::INFINITY;
    let mut out: Vec<(f64, u32)> = Vec::new();
    while let Some(nd) = heap.pop() {
        if nd.lb > kth {
            break;
        }
        if nd.n == 0 {
            continue;
        }
        let (cell, lo, hi) = Cell::of(nd.level, nd.prefix);
        if reg.relate(&cell) == gix::Rel::Disjoint {
            continue;
        }
        if nd.n <= gix::SCAN || nd.level >= 64 {
            vx.for_each(lo, hi, |key, row| {
                if deletes.is_some_and(|d| d.contains(row)) {
                    return;
                }
                let (la, lo) = gix::point(key);
                let d = reg.dist_enc(la, lo);
                if !reg.ok(d) || d > kth {
                    return;
                }
                out.push((d, row));
                best.push(OrdF64(d));
                if best.len() > k {
                    best.pop();
                }
                if best.len() == k {
                    kth = best.peek().map_or(f64::INFINITY, |x| x.0);
                }
            });
        } else {
            let mut ranks = [nd.before, 0, 0, 0, nd.before + nd.n];
            for (c, r) in ranks.iter_mut().enumerate().take(4).skip(1) {
                *r = vx.rank(Cell::of(nd.level + 2, nd.prefix << 2 | c as u64).1);
            }
            for c in 0..4usize {
                let n = ranks[c + 1].saturating_sub(ranks[c]);
                if n == 0 {
                    continue;
                }
                let prefix = nd.prefix << 2 | c as u64;
                let (child, _, _) = Cell::of(nd.level + 2, prefix);
                let lb = reg.lower(&child).max(nd.lb);
                if lb <= kth {
                    heap.push(Node {
                        lb,
                        level: nd.level + 2,
                        prefix,
                        before: ranks[c],
                        n,
                    });
                }
            }
        }
    }
    out.retain(|(d, _)| *d <= kth);
    out
}

#[derive(PartialEq)]
struct OrdF64(f64);
impl Eq for OrdF64 {}
impl PartialOrd for OrdF64 {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for OrdF64 {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&o.0)
    }
}

/// `SORT ST_DISTANCE(field, point) [, ...] | LIMIT n` after distance bounds from the same point: the rows that
/// can reach the page go through the steps (see the module documentation).
fn nearest_sort(src: &Src, p: &Plan, an: &Analysis, ex: &mut Exec) -> EsResult<Option<Out>> {
    let Some(keys) = &p.native.sort else { return Ok(None) };
    let Some(stop) = p
        .steps
        .iter()
        .position(|s| matches!(s, Step::Stats(..) | Step::Sort(..)))
    else {
        return Ok(None);
    };
    let Some(Step::Limit(k)) = p.steps.get(stop + 1) else {
        return Ok(None);
    };
    let k = *k;
    if k > super::MAX_LIMIT {
        return Ok(None);
    }
    let (E::Fun(Fun::StDistance, a, _), false, false) = &keys[0] else {
        return Ok(None);
    };
    let mut key = match (&a[0], &a[1]) {
        (E::Col(i), E::Lit(V::P(la, lo))) if src.geo[*i] => Dist {
            field: *i,
            lat: *la,
            lon: *lo,
            field_first: true,
            lo: None,
            hi: None,
        },
        (E::Lit(V::P(la, lo)), E::Col(i)) if src.geo[*i] => Dist {
            field: *i,
            lat: *la,
            lon: *lo,
            field_first: false,
            lo: None,
            hi: None,
        },
        _ => return Ok(None),
    };
    for x in &an.exacts {
        match x {
            Exact::Dist(d) if d.same_origin(&key) => key.and(d),
            Exact::Never => {}
            _ => return Ok(None),
        }
    }
    let never = matches!(an.exacts.as_slice(), [Exact::Never]);
    if k == 0 || never {
        return Ok(Some(Out {
            documents: 0,
            values: 0,
            rows: None,
        }));
    }
    let key = &key;
    let parts = per_segment(src, |sh, _, st| -> EsResult<Option<Vec<(f64, u32)>>> {
        let Some(col) = sh.cols[key.field] else {
            return Ok(Some(Vec::new()));
        };
        let Some(vx) = gix::open(&st.seg, col)? else {
            return Ok(None);
        };
        Ok(Some(nearest(&vx, &DistRegion::new(key), k, st.deletes.as_deref())))
    })?;
    // (distance, doc, shard, segment, row)
    let mut cands: Vec<(f64, u64, usize, usize, u32)> = Vec::new();
    for (si, segs) in parts.into_iter().enumerate() {
        for (j, c) in segs.into_iter().enumerate() {
            let Some(c) = c else { return Ok(None) };
            let base = src.shards[si].bases[j];
            cands.extend(c.into_iter().map(|(d, r)| (d, base + r as u64, si, j, r)));
        }
    }
    if cands.len() < k && key.lo.is_none() && key.hi.is_none() {
        // rows without a point (a null distance) would fill the page
        return Ok(None);
    }
    cands.sort_by(|x, y| x.0.total_cmp(&y.0));
    if cands.len() > k {
        let kth = cands[k - 1].0;
        cands.retain(|c| c.0 <= kth);
    }
    cands.sort_by_key(|c| (c.1, c.2));
    let mut documents = 0u64;
    let mut values = 0u64;
    for (_, _, si, j, r) in cands {
        let sh = &src.shards[si];
        let row = row_values(src, sh, &sh.snap.segs[j], r, &mut values)?;
        documents += 1;
        ex.push(row);
    }
    Ok(Some(Out {
        documents,
        values,
        rows: None,
    }))
}

/// The source row of a segment row: every field's value from its columns.
fn row_values(src: &Src, sh: &Shard, st: &SegState, r: u32, values: &mut u64) -> EsResult<Vec<V>> {
    let mut row = Vec::with_capacity(src.geo.len());
    for c in sh.cols.iter() {
        let v = match c {
            Some(col) => match (Col::open(&st.seg, *col)?, Col::open(&st.seg, col + 1)?) {
                (Some(a), Some(b)) => match (a.cursor().f64(r)?, b.cursor().f64(r)?) {
                    (Some(la), Some(lo)) => V::P(la, lo),
                    _ => V::Null,
                },
                _ => V::Null,
            },
            None => V::Null,
        };
        if !v.is_null() {
            *values += 1;
        }
        row.push(v);
    }
    Ok(row)
}

// ---------------------------------------------------------------- rows in scroll order

/// First rows of a window, and the most a window grows to.
const FIRST_WINDOW: u32 = 8192;
/// The first window of a segment read with exact conditions (a `LIMIT` after them is often met at once).
const FIRST_EXACT_WINDOW: u32 = 1024;
/// Rows of a segment whose geo conditions are tested on the points before the geo index answers instead.
const SCAN_ROWS: u32 = 1 << 16;
const MAX_WINDOW: u32 = 1 << 20;

/// The rows of one shard in order: the pushed filter compiled per segment and read window by window (or a
/// segment's whole selection, when given up front).
struct ShardRows<'a> {
    src: &'a Src,
    sh: &'a Shard,
    ctx: ShardCtx<'a>,
    seg: usize,
    started: bool,
    clause: Option<Box<dyn exec::Clause>>,
    next: u32,
    window: u32,
    buf: VecDeque<u32>,
    /// the selection of a segment, computed when it starts (`sparse` streams)
    upfront: Option<&'a (dyn Fn(&Shard, &SegState) -> EsResult<Option<RoaringBitmap>> + Sync)>,
    /// exact conditions that select a window's rows in place of the pushed filter (whose `bool` would search
    /// the whole geo index of a segment for its estimate before the first window)
    exacts: Option<&'a [Exact]>,
    /// the geo leaves of `exacts` in the current segment
    leaves: Vec<Option<GeoLeaf>>,
    /// rows of the current segment tested on their points; past [`SCAN_ROWS`] the geo index answers
    tested: u32,
    /// point readers of the current segment, per field
    cols: Vec<Option<Block>>,
    /// the same for the other fields
    plain: Vec<Option<Column>>,
}

/// The doc values of a field in a segment, with one decoded block.
enum Column {
    Fixed(String),
    Stored {
        col: Col,
        how: How,
        multi: Option<Arc<crate::multival::MultiCol>>,
        at: usize,
        ints: Vec<i64>,
        floats: Vec<f64>,
        codes: Vec<u32>,
        valid: Vec<u64>,
    },
}

impl Column {
    fn open(st: &SegState, p: &Plain) -> EsResult<Option<Column>> {
        if let How::Fixed(name) = &p.how {
            return Ok(Some(Column::Fixed(name.clone())));
        }
        let col = Col::open(&st.seg, p.col)?;
        Ok(col.map(|col| Column::Stored {
            col,
            how: p.how.clone(),
            multi: st.seg.multi.get(&p.col).cloned(),
            at: usize::MAX,
            ints: Vec::new(),
            floats: Vec::new(),
            codes: Vec::new(),
            valid: Vec::new(),
        }))
    }

    fn value(&mut self, r: u32) -> EsResult<V> {
        use crate::multival::MvVals;
        let (col, how, multi, at, ints, floats, codes, valid) = match self {
            Column::Fixed(name) => return Ok(V::S(name.clone())),
            Column::Stored {
                col,
                how,
                multi,
                at,
                ints,
                floats,
                codes,
                valid,
            } => (col, how, multi, at, ints, floats, codes, valid),
        };
        let br = col.block_rows();
        let b = r as usize / br;
        if b != *at {
            match how {
                How::Double => col.decode_f64(b, floats, valid)?,
                How::Key => col.decode_codes(b, codes, valid)?,
                _ => col.decode_i64(b, ints, valid)?,
            }
            *at = b;
        }
        let i = r as usize - b * br;
        if !bit(valid, i) {
            return Ok(V::Null);
        }
        let whole = |v: i64| match how {
            How::Bool => V::B(v != 0),
            How::Unsigned => V::U(v as u64),
            _ => V::I(v),
        };
        let first = match how {
            How::Double => V::D(floats[i]),
            How::Key => V::S(col.dict().get_str(codes[i])?),
            _ => whole(ints[i]),
        };
        let Some(m) = multi else { return Ok(first) };
        let more = m.range(r);
        if more.is_empty() {
            return Ok(first);
        }
        let mut all = vec![first];
        match m.vals() {
            MvVals::K(c) => {
                for c in c.slice(more) {
                    all.push(V::S(col.dict().get_str(c)?));
                }
            }
            MvVals::I(v) => all.extend(v.slice(more).map(whole)),
            MvVals::F(v) => all.extend(v.slice(more).map(V::D)),
        }
        // (keywords are a set, numbers are not)
        all.sort_by(cmp_v);
        if matches!(how, How::Key) {
            all.dedup_by(|a, b| cmp_v(a, b).is_eq());
        }
        Ok(V::many(all))
    }
}

/// The columns of a `geo_point` field of a segment with one decoded block of each.
struct Block {
    lat: Col,
    lon: Col,
    at: usize,
    la: Vec<f64>,
    lo: Vec<f64>,
    va: Vec<u64>,
    vo: Vec<u64>,
}

impl Block {
    fn point(&mut self, r: u32) -> EsResult<Option<(f64, f64)>> {
        let br = self.lat.block_rows();
        let b = r as usize / br;
        if b != self.at {
            self.lat.decode_f64(b, &mut self.la, &mut self.va)?;
            self.lon.decode_f64(b, &mut self.lo, &mut self.vo)?;
            self.at = b;
        }
        let i = r as usize - b * br;
        Ok((bit(&self.va, i) && bit(&self.vo, i)).then(|| (self.la[i], self.lo[i])))
    }
}

impl<'a> ShardRows<'a> {
    fn new(
        src: &'a Src,
        sh: &'a Shard,
        upfront: Option<&'a (dyn Fn(&Shard, &SegState) -> EsResult<Option<RoaringBitmap>> + Sync)>,
        exacts: Option<&'a [Exact]>,
    ) -> Self {
        ShardRows {
            src,
            sh,
            ctx: ShardCtx::new(&sh.index, &sh.snap, &sh.mapping, false),
            seg: 0,
            started: false,
            clause: None,
            next: 0,
            window: FIRST_WINDOW,
            buf: VecDeque::new(),
            upfront,
            exacts: exacts.filter(|x| !x.is_empty()),
            leaves: Vec::new(),
            tested: 0,
            cols: Vec::new(),
            plain: Vec::new(),
        }
    }

    /// The doc number of the next row, reading windows until there is one.
    fn peek(&mut self) -> EsResult<Option<u64>> {
        let segs = &self.sh.snap.segs;
        while self.buf.is_empty() {
            if self.seg >= segs.len() {
                return Ok(None);
            }
            let st = &segs[self.seg];
            let rows = st.seg.rows;
            if self.started && self.next >= rows {
                self.seg += 1;
                self.started = false;
                self.clause = None;
                continue;
            }
            if !self.started {
                self.started = true;
                self.next = 0;
                self.window = if self.exacts.is_some() {
                    FIRST_EXACT_WINDOW
                } else {
                    FIRST_WINDOW
                };
                self.tested = 0;
                let plain = self.sh.plain.iter();
                self.plain = plain
                    .map(|p| p.as_ref().map_or(Ok(None), |p| Column::open(st, p)))
                    .collect::<EsResult<_>>()?;
                self.cols = self
                    .sh
                    .cols
                    .iter()
                    .map(|c| match c {
                        Some(c) => match (Col::open(&st.seg, *c), Col::open(&st.seg, c + 1)) {
                            (Ok(Some(lat)), Ok(Some(lon))) => Ok(Some(Block {
                                lat,
                                lon,
                                at: usize::MAX,
                                la: Vec::new(),
                                lo: Vec::new(),
                                va: Vec::new(),
                                vo: Vec::new(),
                            })),
                            (Err(e), _) | (_, Err(e)) => Err(e),
                            _ => Ok(None),
                        },
                        None => Ok(None),
                    })
                    .collect::<EsResult<_>>()?;
                if let Some(xs) = self.exacts {
                    self.leaves = xs
                        .iter()
                        .map(|x| match x {
                            Exact::Geo { field, shape, mode } => match self.sh.cols[*field] {
                                Some(col) => geo_leaf(st, col, shape, *mode).map(Some),
                                None => Ok(None),
                            },
                            _ => Ok(None),
                        })
                        .collect::<EsResult<_>>()?;
                }
                if let Some(f) = self.upfront {
                    if let Some(mut b) = f(self.sh, st)? {
                        if self.exacts.is_some() {
                            b = self.exact_rows(b, None)?;
                        } else if let Some(q) = &self.src.filter {
                            let c = exec::compile(&self.ctx, q, st, false)?;
                            b = c.bitmap(Some(&Within::Set(&b)))?;
                            b &= &live_rows(st);
                        }
                        self.buf.extend(b.iter());
                        self.next = rows;
                        continue;
                    }
                }
                if self.exacts.is_none() {
                    if let Some(q) = &self.src.filter {
                        self.clause = Some(exec::compile(&self.ctx, q, st, false)?);
                    }
                }
            }
            crate::memgov::check_search("esql")?;
            let end = self.next.saturating_add(self.window).min(rows);
            let b = match &self.clause {
                _ if self.exacts.is_some() => {
                    let mut b = RoaringBitmap::new();
                    b.insert_range(self.next..end);
                    subtract_deletes(&mut b, st);
                    let b = self.exact_rows(b, Some(self.next..end))?;
                    self.tested = self.tested.saturating_add(end - self.next);
                    b
                }
                Some(c) => exec::live_matches(&**c, st, Some(&Within::Rows(self.next..end)))?,
                None => {
                    let mut b = RoaringBitmap::new();
                    b.insert_range(self.next..end);
                    subtract_deletes(&mut b, st);
                    b
                }
            };
            self.buf.extend(b.iter());
            self.next = end;
            self.window = self.window.saturating_mul(2).min(MAX_WINDOW);
        }
        Ok(self.buf.front().map(|&r| self.sh.bases[self.seg] + r as u64))
    }

    /// The rows of `b` (live rows of the current segment, the window `w` or a selection) that satisfy every
    /// exact condition.
    fn exact_rows(&mut self, mut b: RoaringBitmap, w: Option<std::ops::Range<u32>>) -> EsResult<RoaringBitmap> {
        for (x, leaf) in self.exacts.unwrap_or_default().iter().zip(&self.leaves) {
            if b.is_empty() {
                break;
            }
            match x {
                Exact::Never => b.clear(),
                Exact::Geo { field, .. } => match leaf {
                    Some(l) if w.is_some() && self.tested < SCAN_ROWS => {
                        // the first rows of a segment from their points: the index would search it whole
                        let Some(blk) = self.cols.get_mut(*field).and_then(|c| c.as_mut()) else {
                            b.clear();
                            continue;
                        };
                        let mut keep = Vec::with_capacity(b.len() as usize);
                        for r in b.iter() {
                            if blk.point(r)?.is_some_and(|(la, lo)| l.test_point(la, lo)) {
                                keep.push(r);
                            }
                        }
                        b = RoaringBitmap::from_sorted_iter(keep).unwrap_or_default();
                    }
                    Some(l) => {
                        let m = match &w {
                            Some(w) => l.bitmap(Some(&Within::Rows(w.clone())))?,
                            None => l.bitmap(Some(&Within::Set(&b)))?,
                        };
                        b &= m;
                    }
                    None => b.clear(),
                },
                Exact::Dist(d) => {
                    let Some(blk) = self.cols.get_mut(d.field).and_then(|c| c.as_mut()) else {
                        b.clear();
                        continue;
                    };
                    let reg = DistRegion::new(d);
                    let mut keep = Vec::with_capacity(b.len() as usize);
                    for r in b.iter() {
                        if let Some((la, lo)) = blk.point(r)? {
                            let (qa, qo) = quantized(la, lo);
                            if reg.ok(reg.dist(qa, qo)) {
                                keep.push(r);
                            }
                        }
                    }
                    b = RoaringBitmap::from_sorted_iter(keep).unwrap_or_default();
                }
            }
        }
        Ok(b)
    }

    /// The next row's values.
    fn pop(&mut self, values: &mut u64) -> EsResult<Vec<V>> {
        let r = self.buf.pop_front().unwrap_or(0);
        let mut row = Vec::with_capacity(self.cols.len());
        for c in self.plain.iter_mut() {
            let v = match c {
                Some(c) => c.value(r)?,
                None => V::Null,
            };
            *values += !v.is_null() as u64;
            row.push(v);
        }
        if !row.is_empty() {
            return Ok(row);
        }
        for c in self.cols.iter_mut() {
            let v = match c {
                Some(b) => match b.point(r)? {
                    Some((la, lo)) => V::P(la, lo),
                    None => V::Null,
                },
                None => V::Null,
            };
            if !v.is_null() {
                *values += 1;
            }
            row.push(v);
        }
        Ok(row)
    }
}

/// The source's rows in scroll order into `ex`, until it has enough.
fn stream(
    src: &Src,
    ex: &mut Exec,
    upfront: Option<&(dyn Fn(&Shard, &SegState) -> EsResult<Option<RoaringBitmap>> + Sync)>,
    exacts: Option<&[Exact]>,
) -> EsResult<Out> {
    let mut shards: Vec<ShardRows> = src
        .shards
        .iter()
        .map(|sh| ShardRows::new(src, sh, upfront, exacts))
        .collect();
    let (mut documents, mut values) = (0u64, 0u64);
    while !ex.done {
        let mut best: Option<(u64, usize)> = None;
        for (i, s) in shards.iter_mut().enumerate() {
            if let Some(doc) = s.peek()? {
                if best.is_none_or(|(d, _)| doc < d) {
                    best = Some((doc, i));
                }
            }
        }
        let Some((_, i)) = best else { break };
        let row = shards[i].pop(&mut values)?;
        documents += 1;
        ex.push(row);
    }
    Ok(Out {
        documents,
        values,
        rows: None,
    })
}

/// Selections from which a segment's rows are taken up front rather than window by window: those of exact
/// distance conditions matching at most one row in this many.
const SPARSE: u64 = 64;

/// [`stream`] when an exact distance condition is selective (an equality, a narrow ring): its rows are taken
/// from the geo index for the whole segment instead of testing windows of rows.
fn sparse_stream(src: &Src, an: &Analysis, ex: &mut Exec) -> EsResult<Option<Out>> {
    let dists: Vec<&Dist> = an
        .exacts
        .iter()
        .filter_map(|x| match x {
            Exact::Dist(d) => Some(d),
            _ => None,
        })
        .collect();
    if dists.is_empty() {
        return Ok(None);
    }
    let upfront = |sh: &Shard, st: &SegState| -> EsResult<Option<RoaringBitmap>> {
        let mut sel: Option<RoaringBitmap> = None;
        for d in &dists {
            let Some(col) = sh.cols[d.field] else {
                return Ok(Some(RoaringBitmap::new()));
            };
            let Some(vx) = gix::open(&st.seg, col)? else {
                return Ok(None);
            };
            let reg = DistRegion::new(d);
            let (sure, across) = gix::estimate(&vx, &reg, 64);
            if (sure + across) * SPARSE > st.seg.rows as u64 {
                continue;
            }
            let f = gix::search(&vx, &reg);
            let mut b = RoaringBitmap::new();
            vx.rows_dense(&f.ranges, &f.hits, &mut b)?;
            subtract_deletes(&mut b, st);
            sel = Some(match sel {
                Some(mut s) => {
                    s &= b;
                    s
                }
                None => b,
            });
        }
        Ok(sel)
    };
    // (the biggest segment decides whether the condition is selective: estimates of every segment cost more
    // than the first windows of a stream that is not)
    let biggest = src
        .shards
        .iter()
        .flat_map(|sh| sh.snap.segs.iter().map(move |st| (sh, st)))
        .max_by_key(|(_, st)| st.seg.rows);
    if let Some((sh, st)) = biggest {
        for d in &dists {
            let Some(col) = sh.cols[d.field] else { continue };
            let Some(vx) = gix::open(&st.seg, col)? else { continue };
            let (sure, across) = gix::estimate(&vx, &DistRegion::new(d), 64);
            if (sure + across) * SPARSE > st.seg.rows as u64 && dists.len() == 1 {
                return Ok(None);
            }
        }
    }
    // the selections of all segments at once, in parallel; the stream takes them as it reaches them
    let pre = per_segment(src, |sh, _, st| upfront(sh, st).map(rdb_common::sync::Mutex::new))?;
    let take = |sh: &Shard, st: &SegState| -> EsResult<Option<RoaringBitmap>> {
        let i = src.shards.iter().position(|s| std::ptr::eq(s, sh));
        let j = sh.snap.segs.iter().position(|s| std::ptr::eq(s, st));
        match (i, j) {
            (Some(i), Some(j)) => Ok(pre[i][j].lock().map_or(None, |mut b| b.take())),
            _ => upfront(sh, st),
        }
    };
    Ok(Some(stream(src, ex, Some(&take), Some(&an.exacts))?))
}

#[cfg(test)]
mod tests {
    use crate::api::Server;
    use crate::http::Request;
    use serde_json::{json, Value as J};

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn f(&mut self) -> f64 {
            (self.next() >> 11) as f64 / (1u64 << 53) as f64
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    fn req(s: &Server, method: &str, path: &str, body: &[u8]) -> (u16, J, Vec<String>) {
        let (path, q) = path.split_once('?').unwrap_or((path, ""));
        let query = q
            .split('&')
            .filter(|x| !x.is_empty())
            .map(|kv| match kv.split_once('=') {
                Some((k, v)) => (k.to_string(), v.to_string()),
                None => (kv.to_string(), String::new()),
            })
            .collect();
        let r = s.handle(&Request {
            method: method.into(),
            path: path.into(),
            query,
            headers: vec![("content-type".into(), "application/json".into())],
            body: body.to_vec(),
        });
        let warnings = r
            .headers
            .iter()
            .filter(|(k, _)| k == "Warning")
            .map(|(_, v)| v.clone())
            .collect();
        (r.status, serde_json::from_slice(&r.body).unwrap_or(J::Null), warnings)
    }

    /// The response without its statistics and clock times.
    fn norm(mut v: J) -> J {
        if let Some(o) = v.as_object_mut() {
            for k in [
                "took",
                "cpu_nanos",
                "completion_time_in_millis",
                "start_time_in_millis",
                "expiration_time_in_millis",
                "documents_found",
                "values_loaded",
                "rows_emitted",
            ] {
                o.remove(k);
            }
        }
        v
    }

    /// An index of points around (55, 7) with clusters of equal points, points on box edges, rows without a
    /// point, several segments per shard and deleted rows.
    fn load(s: &Server, shards: u32, seed: u64) {
        let (st, _, _) = req(
            s,
            "PUT",
            "/gx",
            json!({"settings": {"number_of_shards": shards}, "mappings": {"properties": {"location": {"type": "geo_point"}, "note": {"type": "text"}}}})
                .to_string()
                .as_bytes(),
        );
        assert_eq!(st, 200);
        let mut r = Rng(seed);
        let mut id = 0u32;
        for _batch in 0..4 {
            let mut body = String::new();
            for _ in 0..700 {
                let doc = match r.below(20) {
                    0 => json!({"note": "none"}),
                    1 => json!({"location": null}),
                    // clusters: the same point several times (ties of every distance)
                    2..=4 => {
                        let k = r.below(6) as f64;
                        json!({"location": {"lat": 55.0 + k * 0.37, "lon": 7.0 - k * 0.41}})
                    }
                    // on the edges of the test boxes
                    5 => json!({"location": [r.f() * 0.2 + 2.2, 48.95]}),
                    6 => json!({"location": [2.2, r.f() * 0.2 + 48.75]}),
                    7..=9 => json!({"location": [2.2 + r.f() * 0.2, 48.75 + r.f() * 0.2]}),
                    _ => json!({"location": format!("{},{}", 48.0 + r.f() * 14.0, -1.0 + r.f() * 18.0)}),
                };
                body.push_str(&format!("{{\"index\":{{\"_id\":\"{id}\"}}}}\n{doc}\n"));
                id += 1;
            }
            let (st, v, _) = req(s, "POST", "/gx/_bulk?refresh=true", body.as_bytes());
            assert_eq!(st, 200, "{v}");
            assert_eq!(v["errors"], json!(false), "{v}");
        }
        let mut body = String::new();
        for _ in 0..150 {
            body.push_str(&format!("{{\"delete\":{{\"_id\":\"{}\"}}}}\n", r.below(id as u64)));
        }
        let (st, _, _) = req(s, "POST", "/gx/_bulk?refresh=true", body.as_bytes());
        assert_eq!(st, 200);
    }

    fn queries(s: &Server) -> Vec<String> {
        let poly = "POLYGON((-0.1 49.0, 5.0 48.0, 15.0 49.0, 14.0 60.0, -0.1 61.0, -0.1 49.0))";
        let bbox = "BBOX(2.20, 2.40, 48.95, 48.75)";
        let pt = "TO_GEOPOINT(\"POINT(7.0 55.0)\")";
        let mut q = Vec::new();
        for rel in ["ST_Intersects", "ST_Within", "ST_Disjoint", "ST_Contains"] {
            for shape in [poly, bbox, "BBOX(-0.1, 15.0, 61.0, 48.0)"] {
                let w = format!("FROM gx | WHERE {rel}(location, TO_GEOSHAPE(\"{shape}\"))");
                q.push(format!("{w} | LIMIT 10"));
                q.push(format!("{w} | LIMIT 777"));
                q.push(format!("{w} | STATS count=COUNT(*)"));
                q.push(format!(
                    "{w} | STATS c=ST_CENTROID_AGG(location), n = COUNT(location), m = COUNT(*)"
                ));
            }
        }
        q.push(format!(
            "FROM gx | WHERE ST_Intersects(TO_GEOSHAPE(\"{poly}\"), location) | STATS count=COUNT(*)"
        ));
        q.push(format!(
            "FROM gx | WHERE ST_Contains(TO_GEOSHAPE(\"{poly}\"), location) | STATS count=COUNT(*)"
        ));
        q.push("FROM gx | STATS centroid=ST_CENTROID_AGG(location)".into());
        q.push("FROM gx | STATS centroid=ST_CENTROID_AGG(TO_GEOPOINT(location))".into());
        q.push("FROM gx | STATS c = COUNT(*), d = COUNT(location)".into());
        q.push("FROM gx | STATS c = COUNT(*) | EVAL d = c * 2".into());
        for (op, d) in [
            ("<=", "100000"),
            ("<", "260000"),
            (">=", "400000"),
            (">", "1"),
            ("<=", "0"),
        ] {
            let w = format!("FROM gx | WHERE ST_Distance(location, {pt}) {op} {d}");
            q.push(format!("{w} | LIMIT 10"));
            q.push(format!("{w} | LIMIT 2000"));
            q.push(format!("{w} | STATS count=COUNT(*)"));
            q.push(format!(
                "FROM gx | WHERE {d} {op} ST_Distance({pt}, location) | STATS count=COUNT(*)"
            ));
        }
        for (a, b) in [("100000", "200000"), ("200000", "300000"), ("41000", "41160")] {
            q.push(format!("FROM gx | WHERE ST_Distance(location, {pt}) >= {a} AND ST_Distance(location, {pt}) <= {b} | STATS count=COUNT(*)"));
            q.push(format!("FROM gx | EVAL point={pt} | EVAL distance=ST_Distance(location, point) | WHERE distance >= {a} AND distance <= {b} | STATS count=COUNT(*)"));
            q.push(format!("FROM gx | WHERE ST_Distance(location, {pt}) > {a} AND ST_Distance(location, {pt}) < {b} AND ST_Intersects(location, TO_GEOSHAPE(\"{poly}\")) | STATS count=COUNT(*), c=ST_CENTROID_AGG(location)"));
        }
        // equality with distances that rows have (and one they have not)
        let (_, v, _) = req(
            s,
            "POST",
            "/_query",
            json!({"query": format!("FROM gx | EVAL d = ST_Distance(location, {pt}) | SORT d DESC | LIMIT 3 | KEEP d")})
                .to_string()
                .as_bytes(),
        );
        let mut ds: Vec<String> = v["values"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r[0].to_string())
            .collect();
        let (_, v, _) = req(
            s,
            "POST",
            "/_query",
            json!({"query": format!("FROM gx | EVAL d = ST_Distance(location, {pt}) | SORT d ASC | LIMIT 30 | KEEP d")})
                .to_string()
                .as_bytes(),
        );
        ds.extend(
            v["values"]
                .as_array()
                .unwrap()
                .iter()
                .step_by(7)
                .map(|r| r[0].to_string()),
        );
        ds.push("73204.77053637545".into());
        for d in ds {
            q.push(format!("FROM gx | WHERE ST_Distance(location, {pt}) == {d} | LIMIT 10"));
            q.push(format!(
                "FROM gx | WHERE ST_Distance(location, {pt}) == {d} | STATS count=COUNT(*)"
            ));
        }
        for n in [1, 3, 10, 25] {
            q.push(format!(
                "FROM gx | EVAL distance = ST_Distance(location, {pt}) | SORT distance ASC | LIMIT {n}"
            ));
            q.push(format!("FROM gx | EVAL distance = ST_Distance(location, {pt}), loc = location::string | SORT distance ASC, loc ASC | LIMIT {n}"));
            q.push(format!("FROM gx  | EVAL distance = ST_Distance(location, {pt}) | WHERE distance <= 400000 | SORT distance ASC | LIMIT {n}"));
            q.push(format!("FROM gx  | EVAL distance = ST_Distance(location, {pt}), loc = location::string | WHERE distance <= 400000 | SORT distance ASC, loc ASC | LIMIT {n}"));
            q.push(format!("FROM gx  | EVAL distance = ST_Distance({pt}, location) | WHERE distance > 150000 | SORT distance, location::string DESC | LIMIT {n}"));
            q.push(format!(
                "FROM gx | EVAL distance = ST_Distance(location, {pt}) | SORT distance DESC | LIMIT {n}"
            ));
        }
        q.push(format!(
            "FROM gx | EVAL distance = ST_Distance(location, {pt}) | WHERE distance <= 1 | SORT distance | LIMIT 5"
        ));
        q.push(format!(
            "FROM gx | EVAL distance = ST_Distance(location, {pt}) | SORT distance NULLS FIRST | LIMIT 5"
        ));
        q.push(format!(
            "FROM gx | EVAL distance = ST_Distance(location, {pt}) | SORT distance | LIMIT 5000"
        ));
        for (f, p, cell) in [
            ("ST_GEOHASH", 2, "TO_GEOHASH(\"u1\")"),
            ("ST_GEOTILE", 6, "TO_GEOTILE(\"6/32/20\")"),
        ] {
            q.push(format!("FROM gx | WHERE {f}(location, {p}) == {cell} | LIMIT 10"));
            q.push(format!(
                "FROM gx | WHERE {f}(location, {p}) == {cell} | STATS count=COUNT(*)"
            ));
        }
        for (f, p) in [
            ("ST_GEOHASH", 5),
            ("ST_GEOHASH", 3),
            ("ST_GEOTILE", 13),
            ("ST_GEOTILE", 9),
            ("ST_GEOHEX", 6),
            ("ST_GEOHEX", 2),
        ] {
            q.push(format!("FROM gx | WHERE ST_Intersects(location, TO_GEOSHAPE(\"{bbox}\")) | EVAL g = {f}(location, {p}, TO_GEOSHAPE(\"{bbox}\")) | STATS count = COUNT(*) BY g"));
            q.push(format!("FROM gx | WHERE ST_Intersects(location, TO_GEOSHAPE(\"{bbox}\")) | EVAL g = {f}(location, {p}, TO_GEOSHAPE(\"BBOX(2.25, 2.30, 48.90, 48.80)\")) | STATS count = COUNT(*), c2 = COUNT(*) BY g"));
            q.push(format!(
                "FROM gx | EVAL g = {f}(location, {p}) | STATS count = COUNT(*) BY g"
            ));
        }
        q.push("FROM gx | WHERE ST_GEOHEX(location, 1) == TO_GEOHEX(\"811fbffffffffff\") | LIMIT 10".into());
        q.push(format!(
            "FROM gx | LIMIT 5 | WHERE ST_Distance(location, {pt}) <= 400000 | STATS count=COUNT(*)"
        ));
        q.push("FROM gx | KEEP location | SORT location | LIMIT 1".into());
        q.push("FROM gx | LIMIT 3000".into());
        q.push("FROM gx | WHERE note IS NULL | LIMIT 20".into());
        q
    }

    fn compare(s: &Server, qs: &[String], filter: Option<J>) -> usize {
        let mut checked = 0;
        for q in qs {
            let mut body = json!({"query": q});
            if let Some(f) = &filter {
                body["filter"] = f.clone();
            }
            let b = body.to_string();
            let old = super::with_legacy(true, || req(s, "POST", "/_query", b.as_bytes()));
            let new = super::with_legacy(false, || req(s, "POST", "/_query", b.as_bytes()));
            assert_eq!(old.0, new.0, "{q}: {} vs {}", old.1, new.1);
            assert_eq!(norm(old.1.clone()), norm(new.1.clone()), "{q}");
            assert_eq!(old.2, new.2, "{q}");
            checked += 1;
        }
        checked
    }

    #[test]
    fn native_equals_legacy() {
        for (shards, seed) in [(3, 0x9e37_79b9_7f4a_7c15u64), (1, 0x2545_f491_4f6c_dd1d)] {
            let s = crate::oracle::server();
            load(&s, shards, seed);
            let qs = queries(&s);
            let n = compare(&s, &qs, None);
            assert!(n > 100);
            compare(
                &s,
                &qs[..8],
                Some(json!({"geo_distance": {"distance": "300km", "location": {"lat": 55, "lon": 7}}})),
            );
        }
    }
}
