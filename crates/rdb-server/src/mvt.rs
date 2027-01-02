//! `_mvt`: vector tiles of the documents of a map tile. A tile is the answer of an ordinary search (the hits, a grid, the
//! bounds), written in the protobuf format of Mapbox with the layers `hits`, `aggs` and `meta`.
use crate::api::{guarded_reading, Server};
use crate::bodyin::{last, refused, token, Body, Fault};
use crate::error::{EsError, EsResult};
use crate::geo::{hex_rings, tile_rect, Rings, MAX_ZOOM, TILE_MAX_LAT};
use crate::http::{Request, Response};
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;
use std::f64::consts::PI;

const NAME: &str = "vector-tile";
/// What a name of an aggregation of the client does not begin with.
const OWN: &str = "_mvt_";
const GRID: &str = "_mvt_grid";
const CENTROID: &str = "_mvt_centroid";
const BOUNDS: &str = "_mvt_bounds";
const LABEL: &str = "_mvt_label_position";
/// The sort by the size of shapes, largest first (see `search::parse_sort`).
pub(crate) const SIZE_SORT: &str = "_shape_size";

type P = (f64, f64);

// ------------------------------------------------------------------ the format

fn varint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

/// A field of a number.
fn number(out: &mut Vec<u8>, field: u32, n: u64) {
    varint(out, (field << 3) as u64);
    varint(out, n);
}

/// A field of bytes: a text, a message or a packed list.
fn bytes(out: &mut Vec<u8>, field: u32, b: &[u8]) {
    varint(out, (field << 3 | 2) as u64);
    varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

fn zigzag(n: i64) -> u64 {
    ((n << 1) ^ (n >> 63)) as u64
}

/// The value of a tag.
#[derive(Clone, Debug, PartialEq)]
enum Tag {
    Text(String),
    Float(f32),
    Double(f64),
    Int(i64),
    Bool(bool),
}

impl Tag {
    fn encoded(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Tag::Text(s) => bytes(&mut out, 1, s.as_bytes()),
            Tag::Float(x) => {
                out.push(2 << 3 | 5);
                out.extend(x.to_le_bytes());
            }
            Tag::Double(x) => {
                out.push(3 << 3 | 1);
                out.extend(x.to_le_bytes());
            }
            Tag::Int(n) => number(&mut out, 6, zigzag(*n)),
            Tag::Bool(b) => number(&mut out, 7, *b as u64),
        }
        out
    }

    /// The tag of a value of an answer; none of `null`.
    fn of(v: &J) -> Option<Tag> {
        Some(match v {
            J::String(s) => Tag::Text(s.clone()),
            J::Bool(b) => Tag::Bool(*b),
            J::Number(n) => match (n.as_i64(), n.as_f64()) {
                (Some(i), _) => Tag::Int(i),
                (None, f) => Tag::Double(f?),
            },
            _ => return None,
        })
    }
}

/// The geometry of a feature, in whole steps of the tile.
#[derive(Clone, Debug, PartialEq)]
enum Shape {
    Points(Vec<(i64, i64)>),
    Lines(Vec<Vec<(i64, i64)>>),
    /// Rings that are not closed; those of a surface go the other way around than its holes.
    Surfaces(Vec<Vec<(i64, i64)>>),
}

impl Shape {
    /// The type and the commands.
    fn encoded(&self) -> (u64, Vec<u8>) {
        let mut out = Vec::new();
        let mut at = (0, 0);
        let mut go = |out: &mut Vec<u8>, command: u64, to: &[(i64, i64)]| {
            varint(out, (to.len() as u64) << 3 | command);
            for p in to {
                varint(out, zigzag(p.0 - at.0));
                varint(out, zigzag(p.1 - at.1));
                at = *p;
            }
        };
        let kind = match self {
            Shape::Points(all) => {
                go(&mut out, 1, all);
                1
            }
            Shape::Lines(all) | Shape::Surfaces(all) => {
                for l in all {
                    go(&mut out, 1, &l[..1]);
                    go(&mut out, 2, &l[1..]);
                    if matches!(self, Shape::Surfaces(_)) {
                        varint(&mut out, 1 << 3 | 7);
                    }
                }
                if matches!(self, Shape::Lines(_)) {
                    2
                } else {
                    3
                }
            }
        };
        (kind, out)
    }
}

/// A layer: its features, and their keys and values, each of which is there once.
struct Layer {
    name: &'static str,
    extent: u32,
    features: Vec<u8>,
    keys: HashMap<String, u64>,
    values: HashMap<Vec<u8>, u64>,
    tables: Vec<u8>,
}

impl Layer {
    fn new(name: &'static str, extent: u32) -> Layer {
        Layer {
            name,
            extent,
            features: Vec::new(),
            keys: HashMap::new(),
            values: HashMap::new(),
            tables: Vec::new(),
        }
    }

    fn add(&mut self, shape: Option<&Shape>, tags: &[(String, Tag)]) {
        crate::util::in_time();
        let before = self.features.len() + self.tables.len();
        let mut list = Vec::new();
        for (k, v) in tags {
            let n = self.keys.len() as u64;
            let tables = &mut self.tables;
            let key = *self.keys.entry(k.clone()).or_insert_with(|| {
                bytes(tables, 3, k.as_bytes());
                n
            });
            let n = self.values.len() as u64;
            let value = *self.values.entry(v.encoded()).or_insert_with_key(|v| {
                bytes(tables, 4, v);
                n
            });
            varint(&mut list, key);
            varint(&mut list, value);
        }
        let mut feature = Vec::new();
        bytes(&mut feature, 2, &list);
        if let Some(shape) = shape {
            let (kind, commands) = shape.encoded();
            number(&mut feature, 3, kind);
            bytes(&mut feature, 4, &commands);
        }
        bytes(&mut self.features, 2, &feature);
        // (the values are there twice, and all is written once more)
        crate::memgov::made(4 * (self.features.len() + self.tables.len() - before), "<mvt>");
    }

    /// Writes the layer behind others; one without features is left out.
    fn write(self, out: &mut Vec<u8>) {
        if self.features.is_empty() {
            return;
        }
        let mut layer = Vec::with_capacity(self.features.len() + self.tables.len() + 32);
        number(&mut layer, 15, 2);
        bytes(&mut layer, 1, self.name.as_bytes());
        layer.extend(self.features);
        layer.extend(self.tables);
        number(&mut layer, 5, self.extent as u64);
        bytes(out, 3, &layer);
    }
}

// ------------------------------------------------------------------ the geometry

/// A map tile and the steps it is divided in.
#[derive(Clone, Copy, Debug)]
struct Tile {
    z: u32,
    x: u32,
    y: u32,
    extent: u32,
    buffer: u32,
}

/// A shape on the earth, as (longitude, latitude).
enum Geo {
    Points(Vec<P>),
    Lines(Vec<Vec<P>>),
    Surfaces(Vec<Rings>),
}

impl Tile {
    /// A place on the earth in the steps of the tile, from its north-western corner.
    fn place(&self, (lon, lat): P) -> P {
        let tiles = (1u64 << self.z) as f64;
        let e = self.extent as f64;
        // (the poles are infinitely far away)
        let lat = lat.clamp(-89.999_999, 89.999_999);
        let x = (lon / 360.0 + 0.5) * tiles - self.x as f64;
        let y = (0.5 - (PI / 4.0 + lat.to_radians() / 2.0).tan().ln() / (2.0 * PI)) * tiles - self.y as f64;
        (x * e, y * e)
    }

    /// Points, in the order of their longitudes and latitudes; those outside of the tile are left out.
    fn points(&self, all: &[P]) -> Option<Shape> {
        let mut all = all.to_vec();
        all.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        let inside = |n: i64| (0..=self.extent as i64).contains(&n);
        let mut out: Vec<(i64, i64)> = all.iter().map(|p| step(self.place(*p))).collect();
        out.retain(|p| inside(p.0) && inside(p.1));
        out.dedup();
        (!out.is_empty()).then_some(Shape::Points(out))
    }

    /// What of a shape is in the tile and the buffer around it, without what is smaller than a step.
    fn shape(&self, g: &Geo) -> Option<Shape> {
        let (low, high) = (-(self.buffer as f64), self.extent as f64 + self.buffer as f64);
        let placed = |l: &[P]| -> Vec<P> {
            crate::util::paced(l.len());
            l.iter().map(|p| self.place(*p)).collect()
        };
        match g {
            Geo::Points(all) => {
                let inside = |p: &&P| {
                    let (x, y) = self.place(**p);
                    x >= low && x <= high && y >= low && y <= high
                };
                let mut out: Vec<P> = all.iter().filter(inside).copied().collect();
                out.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
                let mut out: Vec<(i64, i64)> = out.iter().map(|p| step(self.place(*p))).collect();
                out.dedup();
                (!out.is_empty()).then_some(Shape::Points(out))
            }
            Geo::Lines(all) => {
                let mut out = Vec::new();
                for l in all {
                    for part in cut_line(&simpler(&placed(l), 2), low, high) {
                        let mut steps: Vec<(i64, i64)> = part.into_iter().map(step).collect();
                        steps.dedup();
                        if steps.len() > 1 {
                            out.push(steps);
                        }
                    }
                }
                (!out.is_empty()).then_some(Shape::Lines(out))
            }
            Geo::Surfaces(all) => {
                let mut out = Vec::new();
                for s in all {
                    let s: Rings = s.iter().map(|r| simpler(&placed(r), 4)).collect();
                    for part in cut_surface(s, low, high) {
                        for (i, r) in part.iter().enumerate() {
                            match ring(r, i == 0) {
                                Some(r) => out.push(r),
                                // (without its border a surface has no holes)
                                None if i == 0 => break,
                                None => {}
                            }
                        }
                    }
                }
                (!out.is_empty()).then_some(Shape::Surfaces(out))
            }
        }
    }

    /// A rectangle of steps.
    fn rect(&self, west: i64, north: i64, east: i64, south: i64) -> Shape {
        Shape::Surfaces(vec![vec![(west, south), (west, north), (east, north), (east, south)]])
    }

    fn whole(&self) -> Shape {
        let e = self.extent as i64;
        self.rect(0, 0, e, e)
    }
}

/// The step nearest to a place.
fn step(p: P) -> (i64, i64) {
    ((p.0 + 0.5).floor() as i64, (p.1 + 0.5).floor() as i64)
}

/// A ring in whole steps, not closed, which goes around the way of a border or of a hole; none if nothing is left of it.
fn ring(r: &[P], border: bool) -> Option<Vec<(i64, i64)>> {
    let mut out: Vec<(i64, i64)> = r.iter().map(|p| step(*p)).collect();
    out.dedup();
    if out.len() > 1 && out.first() == out.last() {
        out.pop();
    }
    if out.len() < 3 {
        return None;
    }
    let next = out.iter().cycle().skip(1);
    let area: i128 = out
        .iter()
        .zip(next)
        .map(|(a, b)| a.0 as i128 * b.1 as i128 - b.0 as i128 * a.1 as i128)
        .sum();
    if area == 0 {
        return None;
    }
    if (area > 0) != border {
        out[1..].reverse();
    }
    Some(out)
}

/// How often [`simpler`] may look at each point.
const LOOKS: usize = 64;

/// A line without the points that are at most one step away from it (Douglas and Peucker); of a ring `least` are left.
/// A usual line is looked at some tens of times. One that goes to and fro is divided one point after another: what is
/// left of it when it was looked at too often stays as it is.
fn simpler(l: &[P], least: usize) -> Vec<P> {
    if l.len() <= least {
        return l.to_vec();
    }
    let mut out = vec![l[0]];
    // (the sections that are left, the first one on top, and how often each was divided)
    let mut left = vec![(0, l.len() - 1, 0usize)];
    let mut looks = l.len().saturating_mul(LOOKS);
    while let Some((a, b, depth)) = left.pop() {
        if a + 1 == b || looks < b - a {
            out.extend_from_slice(&l[a + 1..=b]);
            continue;
        }
        looks -= b - a;
        crate::util::paced(b - a);
        let (mut far, mut at) = (-1.0, a);
        for (i, p) in l.iter().enumerate().take(b).skip(a + 1) {
            let d = distance(*p, l[a], l[b]);
            if d > far {
                (far, at) = (d, i);
            }
        }
        // (the points there would be in the worst case)
        let few = out.len() < least && depth + 2 < least;
        if far <= 1.0 && !few {
            out.push(l[b]);
            continue;
        }
        left.push((at, b, depth + 1));
        left.push((a, at, depth + 1));
    }
    out
}

/// How far a point is from a piece of a line.
fn distance(p: P, a: P, b: P) -> f64 {
    let (dx, dy) = (b.0 - a.0, b.1 - a.1);
    let len = dx * dx + dy * dy;
    let t = if len == 0.0 {
        0.0
    } else {
        (((p.0 - a.0) * dx + (p.1 - a.1) * dy) / len).clamp(0.0, 1.0)
    };
    (p.0 - a.0 - t * dx).hypot(p.1 - a.1 - t * dy)
}

/// The parts of a line inside of the square from `low` to `high`.
fn cut_line(l: &[P], low: f64, high: f64) -> Vec<Vec<P>> {
    let mut out: Vec<Vec<P>> = Vec::new();
    let mut part: Vec<P> = Vec::new();
    for w in l.windows(2) {
        let (a, b) = (w[0], w[1]);
        let (dx, dy) = (b.0 - a.0, b.1 - a.1);
        // the part of this piece, from `t0` to `t1` of its length
        let (mut t0, mut t1) = (0.0f64, 1.0f64);
        for (d, room) in [(-dx, a.0 - low), (dx, high - a.0), (-dy, a.1 - low), (dy, high - a.1)] {
            if d == 0.0 {
                if room < 0.0 {
                    t1 = -1.0;
                }
            } else if d < 0.0 {
                t0 = t0.max(room / d);
            } else {
                t1 = t1.min(room / d);
            }
        }
        let at = |t: f64| match t {
            0.0 => a,
            1.0 => b,
            t => (a.0 + t * dx, a.1 + t * dy),
        };
        if t0 > t1 {
            out.extend((part.len() > 1).then(|| std::mem::take(&mut part)));
            part.clear();
            continue;
        }
        if part.is_empty() || t0 > 0.0 {
            out.extend((part.len() > 1).then(|| std::mem::take(&mut part)));
            part = vec![at(t0)];
        }
        part.push(at(t1));
        if t1 < 1.0 {
            out.push(std::mem::take(&mut part));
        }
    }
    out.extend((part.len() > 1).then_some(part));
    out
}

/// The parts of a surface inside of the square from `low` to `high`.
fn cut_surface(s: Rings, low: f64, high: f64) -> Vec<Rings> {
    let Some(border) = s.first() else { return vec![] };
    let within = |c: &P| c.0 >= low && c.0 <= high && c.1 >= low && c.1 <= high;
    if border.iter().all(within) {
        return vec![s];
    }
    let turned = |all: Vec<Rings>| -> Vec<Rings> {
        let turn = |r: Vec<P>| r.into_iter().map(|(x, y)| (y, x)).collect();
        all.into_iter().map(|s| s.into_iter().map(turn).collect()).collect()
    };
    let between = |all: Vec<Rings>| -> Vec<Rings> {
        let all = all.iter().flat_map(|s| crate::geo::beside(s, low, true));
        let all: Vec<Rings> = all.collect();
        all.iter().flat_map(|s| crate::geo::beside(s, high, false)).collect()
    };
    turned(between(turned(between(vec![s]))))
}

/// The shapes of a value as GeoJSON, each with one kind of parts; `inside` a collection the parts are shapes of their own.
fn shapes(v: &J, inside: bool, out: &mut Vec<Geo>) {
    crate::util::in_time();
    let point = |v: &J| -> Option<P> { Some((v.get(0)?.as_f64()?, v.get(1)?.as_f64()?)) };
    let list = |v: &J| -> Vec<P> { v.as_array().into_iter().flatten().filter_map(point).collect() };
    let lists = |v: &J| -> Rings { v.as_array().into_iter().flatten().map(list).collect() };
    let c = &v["coordinates"];
    let each = || c.as_array().into_iter().flatten();
    let typ = v["type"].as_str().unwrap_or("");
    match typ.to_ascii_lowercase().as_str() {
        "point" => out.extend(point(c).map(|p| Geo::Points(vec![p]))),
        "multipoint" if inside => out.extend(list(c).into_iter().map(|p| Geo::Points(vec![p]))),
        "multipoint" => out.push(Geo::Points(list(c))),
        "linestring" => out.push(Geo::Lines(vec![list(c)])),
        "multilinestring" if inside => out.extend(each().map(|l| Geo::Lines(vec![list(l)]))),
        "multilinestring" => out.push(Geo::Lines(lists(c))),
        "polygon" => out.push(Geo::Surfaces(vec![lists(c)])),
        "multipolygon" if inside => out.extend(each().map(|s| Geo::Surfaces(vec![lists(s)]))),
        "multipolygon" => out.push(Geo::Surfaces(each().map(lists).collect())),
        "envelope" => {
            if let [(w, n), (e, s)] = list(c)[..] {
                let all = crate::geo::envelope(w, n, e, s);
                out.push(Geo::Surfaces(all));
            }
        }
        "geometrycollection" => {
            for g in v["geometries"].as_array().into_iter().flatten().rev() {
                shapes(g, true, out);
            }
        }
        _ => {}
    }
}

/// Where the label of a shape stands: in the middle of it, or if that is outside of it, somewhere on it.
fn label_of(values: &[J]) -> Option<P> {
    let parts: Vec<Rings> = values
        .iter()
        .filter_map(|v| crate::index::parse_shape(v, true, false))
        .flatten()
        .collect();
    let middle = |parts: &[Rings]| {
        let (_, w, y, x) = crate::geo::shape_centroid(parts)?;
        Some((x / w, y / w))
    };
    let on = |p: P, parts: &[Rings]| crate::geo::point_in_shape(p.1, p.0, parts);
    let whole = middle(&parts)?;
    if on(whole, &parts) {
        return Some(whole);
    }
    let size = |p: &Rings| crate::geo::shape_centroid(std::slice::from_ref(p)).map_or((0, 0.0), |c| (c.0, c.1));
    let largest = parts.iter().max_by(|a, b| {
        let (a, b) = (size(a), size(b));
        a.0.cmp(&b.0).then(a.1.total_cmp(&b.1))
    })?;
    let of_part = middle(std::slice::from_ref(largest))?;
    if on(of_part, std::slice::from_ref(largest)) {
        return Some(of_part);
    }
    let border = largest.first()?;
    if size(largest).0 < 2 {
        let (a, b) = (border.get((border.len() - 1) / 2)?, border.get(border.len() / 2)?);
        return Some(((a.0 + b.0) / 2.0, (a.1 + b.1) / 2.0));
    }
    // the middle of the widest piece of the parallel that the surface has
    let lat = of_part.1;
    let mut ends: Vec<f64> = Vec::new();
    for w in largest.iter().flat_map(|r| r.windows(2)) {
        let (a, b) = (w[0], w[1]);
        if (a.1 > lat) != (b.1 > lat) {
            ends.push(a.0 + (lat - a.1) / (b.1 - a.1) * (b.0 - a.0));
        }
    }
    ends.sort_by(f64::total_cmp);
    let pieces = ends.chunks_exact(2);
    let widest = pieces.max_by(|a, b| (a[1] - a[0]).total_cmp(&(b[1] - b[0])))?;
    Some(((widest[0] + widest[1]) / 2.0, lat))
}

// ------------------------------------------------------------------ the request

#[derive(Clone, Copy, PartialEq)]
enum Cells {
    Tiles,
    Hexes,
}

#[derive(Clone, Copy, PartialEq)]
enum Show {
    Cell,
    Middle,
    Centroid,
}

struct Ask<'a> {
    extent: i32,
    buffer: i32,
    size: i32,
    precision: i32,
    cells: Cells,
    show: Show,
    exact_bounds: bool,
    labels: bool,
    total: J,
    query: Option<J>,
    sort: Option<J>,
    fields: Option<J>,
    runtime: Option<J>,
    aggs: Vec<(String, J)>,
    /// The fields of the body, which the errors of a search are about.
    parts: Vec<(&'static str, &'a str)>,
}

fn least(name: &str, n: i32) -> EsResult<i32> {
    match n {
        n if n < 0 => Err(EsError::illegal(format!(
            "[{name}] parameter cannot be negative, found [{n}]"
        ))),
        n => Ok(n),
    }
}

fn precision(n: i32) -> EsResult<i32> {
    match least("gridPrecision", n)? {
        n if n > 8 => Err(EsError::illegal(format!(
            "[gridPrecision] parameter cannot be bigger than 8, found [{n}]"
        ))),
        n => Ok(n),
    }
}

fn cells(text: &str) -> EsResult<Cells> {
    match text {
        "geotile" => Ok(Cells::Tiles),
        "geohex" => Ok(Cells::Hexes),
        _ => Err(EsError::illegal(format!("Invalid agg type [{text}]"))),
    }
}

fn show(text: &str) -> EsResult<Show> {
    match text {
        "grid" => Ok(Show::Cell),
        "point" => Ok(Show::Middle),
        "centroid" => Ok(Show::Centroid),
        _ => Err(EsError::illegal(format!("Invalid grid type [{text}]"))),
    }
}

/// The aggregations that may be asked of a cell, and the names of the values of those with more than one.
fn metric(kind: &str) -> Option<&'static [(&'static str, &'static str)]> {
    const STATS: [(&str, &str); 5] = [
        ("avg", "/avg"),
        ("count", "/count"),
        ("max", "/max"),
        ("min", "/min"),
        ("sum", "/sum"),
    ];
    const EXTENDED: [(&str, &str); 18] = [
        STATS[0],
        STATS[1],
        STATS[2],
        STATS[3],
        STATS[4],
        ("std_deviation", "/std_deviation"),
        ("std_deviation_population", "/std_deviation_population"),
        ("std_deviation_sampling", "/std_deviation_sampling"),
        ("std_lower", "/std_deviation_bounds/lower"),
        ("std_lower_population", "/std_deviation_bounds/lower_population"),
        ("std_lower_sampling", "/std_deviation_bounds/lower_sampling"),
        ("std_upper", "/std_deviation_bounds/upper"),
        ("std_upper_population", "/std_deviation_bounds/upper_population"),
        ("std_upper_sampling", "/std_deviation_bounds/upper_sampling"),
        ("sum_of_squares", "/sum_of_squares"),
        ("variance", "/variance"),
        ("variance_population", "/variance_population"),
        ("variance_sampling", "/variance_sampling"),
    ];
    const BOXES: [(&str, &str); 7] = [
        ("lower", "/lower"),
        ("max", "/max"),
        ("min", "/min"),
        ("q1", "/q1"),
        ("q2", "/q2"),
        ("q3", "/q3"),
        ("upper", "/upper"),
    ];
    Some(match kind {
        "avg" | "max" | "min" | "sum" | "value_count" | "cardinality" | "median_absolute_deviation" => {
            &[("", "/value")]
        }
        "stats" => &STATS,
        "extended_stats" => &EXTENDED,
        "boxplot" => &BOXES,
        // (by their keys)
        "percentiles" | "percentile_ranks" => &[],
        _ => return None,
    })
}

/// The kind of an aggregation, and what it is given.
fn kind_of(agg: &J) -> Option<(&str, &J)> {
    let o = agg.as_object()?;
    let (k, v) = o
        .iter()
        .find(|(k, _)| !matches!(k.as_str(), "meta" | "aggs" | "aggregations"))?;
    Some((k, v))
}

/// Whether an aggregation is made of the values of others.
fn is_pipeline(agg: &J) -> bool {
    const PIPELINES: [&str; 21] = [
        "avg_bucket",
        "bucket_correlation",
        "bucket_count_ks_test",
        "bucket_script",
        "bucket_selector",
        "bucket_sort",
        "change_point",
        "cumulative_cardinality",
        "cumulative_sum",
        "derivative",
        "extended_stats_bucket",
        "inference",
        "max_bucket",
        "min_bucket",
        "moving_fn",
        "moving_percentiles",
        "normalize",
        "percentiles_bucket",
        "serial_diff",
        "stats_bucket",
        "sum_bucket",
    ];
    kind_of(agg).is_some_and(|(kind, _)| PIPELINES.contains(&kind))
}

fn check_agg(name: &str, agg: &J) -> EsResult<()> {
    let Some((kind, _)) = kind_of(agg) else {
        // (what is wrong with it is told by the search)
        return Ok(());
    };
    if is_pipeline(agg) {
        return Err(EsError::illegal(format!(
            "Unsupported pipeline aggregation of type [{kind}]"
        )));
    }
    if metric(kind).is_none() && crate::aggs::is_kind(kind) {
        return Err(EsError::illegal(format!(
            "Unsupported aggregation of type [{kind}].Only metric aggregations are supported."
        )));
    }
    if agg.get("aggs").or(agg.get("aggregations")).is_some() {
        return Err(EsError::illegal(format!(
            "Aggregator [{name}] of type [{kind}] cannot accept sub-aggregations"
        )));
    }
    Ok(())
}

fn ask<'a>(req: &Request, b: &Body<'a>) -> EsResult<Ask<'a>> {
    let mut a = Ask {
        extent: 4096,
        buffer: 5,
        size: 10_000,
        precision: 8,
        cells: Cells::Tiles,
        show: Show::Cell,
        exact_bounds: false,
        labels: false,
        total: json!(10_000),
        query: None,
        sort: None,
        fields: None,
        runtime: None,
        aggs: Vec::new(),
        parts: Vec::new(),
    };
    let text = b.0.trim_matches(|c: char| c.is_ascii_whitespace());
    if !text.is_empty() {
        let read = b.each(NAME, text, |k, v| {
            let bad = |e: EsError| Fault::Inside((if v.starts_with('{') { last(v) } else { v }, e.cause()));
            let json = |v: &'a str| b.read::<J>(v).map_err(|e| Fault::Inside((v, e)));
            let is = token(v);
            match (k, is) {
                ("extent", _) => a.extent = least(k, b.int(v)?).map_err(bad)?,
                ("buffer", _) => a.buffer = least(k, b.int(v)?).map_err(bad)?,
                ("size", _) => a.size = least(k, b.int(v)?).map_err(bad)?,
                ("grid_precision", _) => a.precision = precision(b.int(v)?).map_err(bad)?,
                ("grid_agg", _) => a.cells = cells(&b.text(v)?).map_err(bad)?,
                ("grid_type", _) => a.show = show(&b.text(v)?).map_err(bad)?,
                ("exact_bounds", _) => a.exact_bounds = b.flag(v)?,
                ("with_labels", _) => a.labels = b.flag(v)?,
                ("track_total_hits", "VALUE_BOOLEAN") => a.total = (v == "true").into(),
                ("track_total_hits", _) => a.total = b.int(v)?.into(),
                ("query", "START_OBJECT") => {
                    a.query = Some(json(v)?);
                    a.parts.push(("query", v));
                }
                ("sort", "START_ARRAY") => {
                    a.sort = Some(json(v)?);
                    a.parts.push(("sort", v));
                }
                ("fields", "START_ARRAY") => {
                    a.fields = Some(json(v)?);
                    a.parts.push(("fields", v));
                }
                ("runtime_mappings", "START_OBJECT") => {
                    a.runtime = Some(json(v)?);
                    a.parts.push(("runtime_mappings", v));
                }
                ("aggs" | "aggregations", "START_OBJECT") => {
                    let J::Object(all) = json(v)? else {
                        return Err(Fault::Type);
                    };
                    // (those of other aggregations come last)
                    let mut each: Vec<_> = all.iter().collect();
                    each.sort_by_key(|(_, agg)| is_pipeline(agg));
                    for (name, agg) in each {
                        check_agg(name, agg).map_err(bad)?;
                    }
                    a.aggs = all.into_iter().collect();
                    a.parts.push(("aggs", v));
                }
                ("query" | "sort" | "fields" | "runtime_mappings" | "aggs" | "aggregations", _) => {
                    return Err(Fault::Type)
                }
                _ => return Err(Fault::Unknown),
            }
            Ok(())
        });
        read.map_err(|e| refused(e.1))?;
    }
    // (the URL goes before the body)
    let int = |name: &str, known: i32| crate::synsets::int_param(req, name, known);
    let flag = |name: &str, known: bool| match req.param(name) {
        None => Ok(known),
        Some("" | "true") => Ok(true),
        Some("false") => Ok(false),
        Some(x) => Err(EsError::illegal(format!(
            "Failed to parse value [{x}] as only [true] or [false] are allowed."
        ))),
    };
    a.extent = least("extent", int("extent", a.extent)?)?;
    a.buffer = least("buffer", int("buffer", a.buffer)?)?;
    a.size = least("size", int("size", a.size)?)?;
    a.precision = precision(int("grid_precision", a.precision)?)?;
    a.exact_bounds = flag("exact_bounds", a.exact_bounds)?;
    a.labels = flag("with_labels", a.labels)?;
    if let Some(t) = req.param("grid_agg") {
        a.cells = cells(t)?;
    }
    if let Some(t) = req.param("grid_type") {
        a.show = show(t)?;
    }
    match req.param("track_total_hits") {
        None => {}
        Some("" | "true") => a.total = true.into(),
        Some("false") => a.total = false.into(),
        Some(_) => a.total = int("track_total_hits", 0)?.into(),
    }
    if let Some((name, _)) = a.aggs.iter().find(|(n, _)| n.starts_with(OWN)) {
        return Err(EsError::illegal(format!(
            "Invalid aggregation name [{name}]. Aggregation names cannot start with prefix '{OWN}'"
        )));
    }
    if a.aggs.iter().any(|(n, _)| n == "_count") {
        return Err(EsError::illegal(
            "Invalid aggregation name [_count]: the tile has a value of that name",
        ));
    }
    if a.extent == 0 {
        return Err(EsError::illegal("Extent is not valid: 0 is not > 0"));
    }
    Ok(a)
}

/// The resolution of the hexes that stand for tiles of this zoom.
fn hex_resolution(zoom: u32) -> u32 {
    const OF: [u32; 27] = [
        0, 0, 0, 1, 1, 2, 2, 3, 3, 3, 4, 4, 5, 6, 6, 7, 8, 9, 9, 10, 11, 11, 12, 13, 14, 14, 15,
    ];
    OF[(zoom as usize).min(OF.len() - 1)]
}

/// The rectangle the documents are looked for in: (north, west, south, east). One for hexes is larger than the tile, for
/// those that reach into it.
fn area(t: &Tile, a: &Ask) -> (f64, f64, f64, f64) {
    let (north, west, south, east) = tile_rect(t.z, t.x, t.y);
    if a.cells == Cells::Tiles || a.precision == 0 || t.z == 0 {
        return (north, west, south, east);
    }
    let res = hex_resolution(t.z + a.precision as u32);
    // (in degrees; each resolution has two and a half times smaller ones)
    let less = 2.5f64.powi(res as i32 - 2);
    let (high, wide) = (3.7 / less, 51.2 / less);
    if res < 2 || east - west + 2.0 * wide >= 360.0 {
        return (TILE_MAX_LAT, -180.0, -TILE_MAX_LAT, 180.0);
    }
    let turned = |x: f64| match x {
        x if x < -180.0 => x + 360.0,
        x if x > 180.0 => x - 360.0,
        x => x,
    };
    (
        (north + high).min(TILE_MAX_LAT),
        turned(west - wide),
        (south - high).max(-TILE_MAX_LAT),
        turned(east + wide),
    )
}

/// The search whose answer the tile is made of.
fn search_of(field: &str, t: &Tile, a: &Ask, sized: bool) -> J {
    let (north, west, south, east) = area(t, a);
    let here =
        json!({"geo_shape": {field: {"shape": {"type": "envelope", "coordinates": [[west, north], [east, south]]}}}});
    let query = match &a.query {
        None => json!({"constant_score": {"filter": here}}),
        Some(q) => json!({"bool": {"filter": [q, here]}}),
    };
    let mut fields = vec![json!({"field": field, "format": "geojson"})];
    fields.extend(a.fields.iter().filter_map(J::as_array).flatten().cloned());
    let mut out = json!({
        "query": query,
        "size": a.size,
        "track_total_hits": a.total,
        "_source": false,
        "fields": fields,
    });
    if a.size == 0 {
        out["fields"] = json!([]);
    }
    if let Some(r) = &a.runtime {
        out["runtime_mappings"] = r.clone();
    }
    match &a.sort {
        Some(s) => out["sort"] = s.clone(),
        None if sized => out["sort"] = json!([{SIZE_SORT: {"field": field}}]),
        // (without scores, as by size)
        None => out["sort"] = json!(["_doc"]),
    }
    let mut aggs = Map::new();
    if a.precision > 0 {
        let (north, west, south, east) = tile_rect(t.z, t.x, t.y);
        let zoom = t.z + a.precision as u32;
        let bounds = json!({"top_left": {"lat": north, "lon": west}, "bottom_right": {"lat": south, "lon": east}});
        let grid = match a.cells {
            Cells::Tiles => {
                let zoom = zoom.min(MAX_ZOOM);
                json!({"geotile_grid": {"field": field, "precision": zoom, "size": 65535, "bounds": bounds}})
            }
            Cells::Hexes => {
                let res = hex_resolution(zoom);
                json!({"geohex_grid": {"field": field, "precision": res, "size": 65535, "bounds": bounds}})
            }
        };
        let mut sub: Map<String, J> = a.aggs.iter().cloned().collect();
        if a.show == Show::Centroid {
            sub.insert(CENTROID.into(), json!({"geo_centroid": {"field": field}}));
        }
        let mut grid = grid;
        if !sub.is_empty() {
            grid["aggs"] = sub.into();
        }
        aggs.insert(GRID.into(), grid);
    }
    if a.exact_bounds {
        let bounds = json!({"geo_bounds": {"field": field, "wrap_longitude": false}});
        aggs.insert(BOUNDS.into(), bounds);
    }
    if !aggs.is_empty() {
        out["aggs"] = aggs.into();
    }
    out
}

/// The error `e` of the search as one of the body it was made of.
fn of_body(b: &Body, a: &Ask, mut e: EsError) -> EsError {
    if !matches!(
        e.typ.as_str(),
        "parsing_exception" | "x_content_parse_exception" | "parse_exception"
    ) {
        return e;
    }
    for (name, text) in &a.parts {
        // (the field that has the key the error is about)
        let at = (text.as_ptr() as usize - b.0.as_ptr() as usize).min(b.0.len());
        let blank = |c: &u8| if *c == b'\n' { b'\n' } else { b' ' };
        let mut whole: Vec<u8> = b.0.as_bytes()[..at].iter().map(blank).collect();
        whole.extend_from_slice(text.as_bytes());
        if a.parts.len() > 1 {
            let mut here = e.clone();
            here.place(&whole);
            if here.pos().is_none_or(|p| p == "1:1") {
                continue;
            }
        }
        e.place(&whole);
        // (the query of the client is a filter of one of ours)
        let mut inner = e.cause();
        let ours = |c: &Map<String, J>| {
            let reason = c.get("reason").and_then(J::as_str).unwrap_or("");
            reason.ends_with("[bool] failed to parse field [filter]")
        };
        if *name == "query" && ours(&inner) {
            if let Some(J::Object(c)) = inner.remove("caused_by") {
                inner = c;
            }
        }
        let pos = e.pos().unwrap_or_else(|| b.place(last(text)));
        let mut cause = EsError::x_content(format!("[{pos}] [{NAME}] failed to parse field [{name}]")).cause();
        cause.insert("caused_by".into(), inner.into());
        return refused(cause);
    }
    e
}

// ------------------------------------------------------------------ the tile

/// The values of an answer by their paths (`a.0.b`).
fn flat(path: &str, v: &J, out: &mut Vec<(String, Tag)>) {
    let below = |k: &str| {
        if path.is_empty() {
            k.to_string()
        } else {
            format!("{path}.{k}")
        }
    };
    match v {
        J::Object(o) => o.iter().for_each(|(k, v)| flat(&below(k), v, out)),
        J::Array(a) => a
            .iter()
            .enumerate()
            .for_each(|(i, v)| flat(&below(&i.to_string()), v, out)),
        v => out.extend(Tag::of(v).map(|t| (path.to_string(), t))),
    }
}

/// What is told of the values of all cells.
fn stats(path: &str, values: &[f64], out: &mut Vec<(String, Tag)>) {
    let sum = values.iter().fold(0.0, |s, n| s + n);
    out.push((format!("{path}.count"), Tag::Int(values.len() as i64)));
    out.push((format!("{path}.sum"), Tag::Double(sum)));
    if !values.is_empty() {
        let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let min = values.iter().copied().fold(f64::INFINITY, f64::min);
        out.push((format!("{path}.max"), Tag::Double(max)));
        out.push((format!("{path}.min"), Tag::Double(min)));
        out.push((format!("{path}.avg"), Tag::Double(sum / values.len() as f64)));
    }
}

/// The names of the values of an aggregation of the client, and where each stands in its answer.
fn values_of(agg: &J) -> Vec<(String, String)> {
    let Some((kind, body)) = kind_of(agg) else {
        return vec![];
    };
    let (given, usual) = match kind {
        "percentiles" => ("percents", json!([1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0])),
        "percentile_ranks" => ("values", J::Null),
        _ => {
            let all = metric(kind).unwrap_or_default();
            return all.iter().map(|(n, at)| (n.to_string(), at.to_string())).collect();
        }
    };
    let keys = body
        .get(given)
        .unwrap_or(&usual)
        .as_array()
        .cloned()
        .unwrap_or_default();
    let keyed = body.get("keyed") != Some(&J::Bool(false));
    let mut keys: Vec<f64> = keys.iter().filter_map(J::as_f64).collect();
    keys.sort_by(f64::total_cmp);
    let only = keys.len() == 1;
    let named = keys.iter().enumerate().map(|(i, k)| {
        let key = crate::util_fmt::java_double_string(*k);
        let at = match keyed {
            true => format!("/values/{key}"),
            false => format!("/values/{i}/value"),
        };
        (if only { String::new() } else { key }, at)
    });
    named.collect()
}

fn hits_layer(srv: &Server, t: &Tile, a: &Ask, field: &str, hits: &[J]) -> EsResult<Layer> {
    let mut layer = Layer::new("hits", t.extent);
    // what type a field has by index: numbers of 32 bits are written as such
    let mut singles: HashMap<(String, String), bool> = HashMap::new();
    for h in hits {
        let index = h["_index"].as_str().unwrap_or("");
        let text = |k: &str| (k.to_string(), Tag::Text(h[k].as_str().unwrap_or("").into()));
        let mut tags = vec![text("_id"), text("_index")];
        let none = Map::new();
        let fields = h["fields"].as_object().unwrap_or(&none);
        for (k, v) in fields.iter().filter(|(k, _)| *k != field) {
            let first = v.get(0).unwrap_or(&J::Null);
            if matches!(first, J::Object(_) | J::Array(_)) {
                let what = if first.is_object() { "HashMap" } else { "ArrayList" };
                return Err(EsError::illegal(format!(
                    "Unsupported vector tile type for field [{k}] : java.util.{what}"
                )));
            }
            let Some(mut tag) = Tag::of(first) else { continue };
            if let Tag::Double(x) = tag {
                let single = *singles.entry((index.into(), k.clone())).or_insert_with(|| {
                    let i = srv.cat().indices.get(index).cloned();
                    let typ = i.and_then(|i| i.mapping().get(k).map(|f| f.type_name().to_string()));
                    matches!(typ.as_deref(), Some("float" | "half_float"))
                });
                if single {
                    tag = Tag::Float(x as f32);
                }
            }
            tags.push((k.clone(), tag));
        }
        let values = fields.get(field).and_then(J::as_array).map_or(&[][..], Vec::as_slice);
        let mut all = Vec::new();
        // (the parts of a collection come the last one first, and those of each part in their order)
        for v in values.iter().rev() {
            shapes(v, values.len() > 1, &mut all);
        }
        let points = |g: &Geo| matches!(g, Geo::Points(p) if p.len() == 1);
        let of_points = all.iter().all(points) && is_point_field(srv, index, field);
        let label = match (a.labels, of_points) {
            (false, _) => None,
            (true, true) => middle_point(&all),
            (true, false) => guarded_reading(|| Ok(label_of(values)))?,
        };
        if of_points {
            // (the values of a field of points are one feature, which is there if none of them is in the tile)
            let all: Vec<P> = all
                .iter()
                .flat_map(|g| match g {
                    Geo::Points(p) => p.clone(),
                    _ => vec![],
                })
                .collect();
            layer.add(t.points(&all).as_ref(), &tags);
        } else {
            for g in &all {
                if let Some(s) = t.shape(g) {
                    layer.add(Some(&s), &tags);
                }
            }
        }
        if let Some(s) = label.and_then(|p| t.points(&[p])) {
            tags.push((LABEL.into(), Tag::Bool(true)));
            layer.add(Some(&s), &tags);
        }
    }
    Ok(layer)
}

/// The point of a document that is nearest to the middle of all.
fn middle_point(all: &[Geo]) -> Option<P> {
    let points: Vec<P> = all
        .iter()
        .flat_map(|g| match g {
            Geo::Points(p) => p.as_slice(),
            _ => &[],
        })
        .copied()
        .collect();
    let n = points.len() as f64;
    let (x, y) = points.iter().fold((0.0, 0.0), |s, p| (s.0 + p.0, s.1 + p.1));
    let far = |p: &P| (p.0 - x / n).hypot(p.1 - y / n);
    points.into_iter().min_by(|a, b| far(a).total_cmp(&far(b)))
}

fn is_point_field(srv: &Server, index: &str, field: &str) -> bool {
    let i = srv.cat().indices.get(index).cloned();
    let typ = i.and_then(|i| i.mapping().get(field).map(|f| f.type_name().to_string()));
    // (one that the index does not have is of the request, and those are points)
    typ.is_none_or(|t| t == "geo_point")
}

fn cells_layer(t: &Tile, a: &Ask, buckets: &[J]) -> Layer {
    let mut layer = Layer::new("aggs", t.extent);
    let e = t.extent as f64;
    for c in buckets {
        let key = c["key"].as_str().unwrap_or("");
        // the cell, its middle
        let (cell, middle) = match a.cells {
            Cells::Tiles => {
                let mut n = key.split('/').map(|p| p.parse::<i64>().unwrap_or(0));
                let (z, x, y) = (n.next().unwrap_or(0), n.next().unwrap_or(0), n.next().unwrap_or(0));
                let side = (1i64 << (z - t.z as i64).clamp(0, 31)) as f64;
                let (x, y) = (x as f64 - t.x as f64 * side, y as f64 - t.y as f64 * side);
                let at = |x: f64, y: f64| step((x / side * e, y / side * e));
                let ((west, north), (east, south)) = (at(x, y), at(x + 1.0, y + 1.0));
                (
                    Some(t.rect(west, north, east, south)),
                    Some(Shape::Points(vec![at(x + 0.5, y + 0.5)])),
                )
            }
            Cells::Hexes => {
                let id = u64::from_str_radix(key, 16).unwrap_or(0);
                let Ok(hex) = h3o::CellIndex::try_from(id) else {
                    continue;
                };
                let middle = h3o::LatLng::from(hex);
                (
                    t.shape(&Geo::Surfaces(hex_rings(hex))),
                    t.points(&[(middle.lng(), middle.lat())]),
                )
            }
        };
        let shape = match a.show {
            Show::Cell => cell,
            Show::Middle => middle.clone(),
            Show::Centroid => {
                let at = &c[CENTROID]["location"];
                let p = at["lon"].as_f64().zip(at["lat"].as_f64());
                p.and_then(|p| t.points(&[p]))
            }
        };
        let mut tags = vec![
            ("_key".to_string(), Tag::Text(key.into())),
            ("_count".to_string(), Tag::Int(c["doc_count"].as_i64().unwrap_or(0))),
        ];
        for (name, _) in &a.aggs {
            flat(name, &c[name.as_str()], &mut tags);
        }
        layer.add(shape.as_ref(), &tags);
        let label = match a.show {
            Show::Centroid => shape,
            _ => middle,
        };
        if let Some(s) = label.filter(|_| a.labels) {
            tags.push((LABEL.into(), Tag::Bool(true)));
            layer.add(Some(&s), &tags);
        }
    }
    layer
}

fn meta_layer(t: &Tile, a: &Ask, out: &J, buckets: &[J]) -> Layer {
    let mut tags = Vec::new();
    for (k, v) in out.as_object().into_iter().flatten() {
        match k.as_str() {
            "aggregations" | "hits" => {}
            _ => flat(k, v, &mut tags),
        }
    }
    flat("hits.total", &out["hits"]["total"], &mut tags);
    if let Some(score) = out["hits"]["max_score"].as_f64() {
        tags.push(("hits.max_score".into(), Tag::Float(score as f32)));
    }
    if a.precision > 0 {
        let counts: Vec<f64> = buckets.iter().filter_map(|b| b["doc_count"].as_f64()).collect();
        stats("aggregations._count", &counts, &mut tags);
        for (name, agg) in &a.aggs {
            for (value, at) in values_of(agg) {
                let of = |b: &J| b[name.as_str()].pointer(&at).and_then(J::as_f64);
                let all: Vec<f64> = buckets.iter().filter_map(of).filter(|n| n.is_finite()).collect();
                let path = match value.is_empty() {
                    true => format!("aggregations.{name}"),
                    false => format!("aggregations.{name}.{value}"),
                };
                stats(&path, &all, &mut tags);
            }
        }
    }
    tags.sort_by(|a, b| a.0.cmp(&b.0));
    let b = &out["aggregations"][BOUNDS]["bounds"];
    let corner = |k: &str| Some((b[k]["lon"].as_f64()?, b[k]["lat"].as_f64()?));
    let bounds = corner("top_left").zip(corner("bottom_right")).map(|(nw, se)| {
        let inside = |p: P| {
            let (x, y) = step(t.place(p));
            (x.clamp(0, t.extent as i64), y.clamp(0, t.extent as i64))
        };
        let ((west, north), (east, south)) = (inside(nw), inside(se));
        t.rect(west, north, east, south)
    });
    let mut layer = Layer::new("meta", t.extent);
    layer.add(Some(&bounds.unwrap_or_else(|| t.whole())), &tags);
    layer
}

/// `GET|POST /{index}/_mvt/{field}/{zoom}/{x}/{y}`.
pub(crate) fn route(srv: &Server, req: &Request, index: &str, field: &str, zxy: [&str; 3]) -> EsResult<Response> {
    const PARAMS: [&str; 9] = [
        "exact_bounds",
        "extent",
        "buffer",
        "grid_precision",
        "grid_type",
        "grid_agg",
        "size",
        "track_total_hits",
        "with_labels",
    ];
    let mut n = [0i32; 3];
    for (n, text) in n.iter_mut().zip(zxy) {
        *n = text.parse().map_err(|_| {
            let shown = crate::util::shortened(text);
            EsError::new(400, "number_format_exception", format!("For input string: \"{shown}\""))
        })?;
    }
    let [z, x, y] = n;
    crate::synsets::known_params(req, &PARAMS)?;
    let text = String::from_utf8_lossy(&req.body);
    let b = Body(&text);
    let a = guarded_reading(|| ask(req, &b))?;
    if !(0..=MAX_ZOOM as i32).contains(&z) {
        return Err(EsError::illegal(format!(
            "Invalid geotile_grid precision of {z}. Must be between 0 and {MAX_ZOOM}."
        )));
    }
    if !(0..1i64 << z).contains(&(x as i64)) || !(0..1i64 << z).contains(&(y as i64)) {
        return Err(EsError::illegal(format!(
            "Zoom/X/Y combination is not valid: {z}/{x}/{y}"
        )));
    }
    let t = Tile {
        z: z as u32,
        x: x as u32,
        y: y as u32,
        extent: a.extent as u32,
        buffer: a.buffer as u32,
    };
    let of_shapes = |i: &rdb_common::sync::Arc<crate::index::Index>| {
        i.mapping().get(field).is_some_and(|f| f.type_name() == "geo_shape")
    };
    let sized = a.size > 0 && a.sort.is_none() && srv.cat().resolve(index, true)?.iter().any(of_shapes);
    if sized {
        srv.masters_know(6, "[_mvt] on a field of shapes")?;
    }
    let sub = Request {
        method: "POST".into(),
        path: String::new(),
        query: vec![],
        headers: vec![],
        body: crate::util_fmt::to_vec(&search_of(field, &t, &a, sized)),
    };
    let out = srv.search_within(&sub, Some(index)).map_err(|e| of_body(&b, &a, e))?;
    drop(sub);
    let body = guarded_reading(|| {
        let out: J = crate::jsonin::from_slice(&out.body).map_err(|e| EsError::x_content(e.to_string()))?;
        let (hits, buckets) = (&out["hits"]["hits"], &out["aggregations"][GRID]["buckets"]);
        let hits = hits.as_array().map_or(&[][..], Vec::as_slice);
        let buckets = buckets.as_array().map_or(&[][..], Vec::as_slice);
        let mut body = Vec::new();
        hits_layer(srv, &t, &a, field, hits)?.write(&mut body);
        cells_layer(&t, &a, buckets).write(&mut body);
        meta_layer(&t, &a, &out, buckets).write(&mut body);
        Ok(body)
    })?;
    Ok(Response {
        content_type: "application/vnd.mapbox-vector-tile",
        ..Response::json(200, body)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_to_and_fro_is_made_simpler_in_a_moment() {
        // (each division takes one point off: all of them would be looked at 100 000 times)
        let zigzag: Vec<P> = (0..100_000)
            .map(|i| (i as f64 / 1000.0, (i % 2) as f64 * 50.0))
            .collect();
        let t = std::time::Instant::now();
        assert!(simpler(&zigzag, 2).len() > 99_000);
        assert!(t.elapsed().as_secs() < 10, "{:?}", t.elapsed());
        // (and a usual one is as it was)
        let straight: Vec<P> = (0..100_000).map(|i| (i as f64, 0.0)).collect();
        assert_eq!(simpler(&straight, 2), [straight[0], straight[99_999]]);
        let wave: Vec<P> = (0..100_000)
            .map(|i| (i as f64, (i as f64 / 300.0).sin() * 1_000.0))
            .collect();
        assert!((500..10_000).contains(&simpler(&wave, 2).len()));
    }
}
