//! `POST /_query`: ES|QL.
//!
//! The commands `FROM` (with `METADATA`), `ROW`, `SHOW INFO`, `WHERE`, `EVAL`, `STATS`, `INLINE STATS`, `SORT`,
//! `LIMIT`, `KEEP`, `DROP`, `RENAME`, `MV_EXPAND`, `DISSECT` and `GROK`, and their expressions: the grammar is in
//! `esql_parse.rs`, the functions in `esql_fun.rs` (those on shapes here), the aggregates in `esql_agg.rs`, spans of
//! time and dates in `esql_time.rs`. What this server does not run is refused with an error that says so, or with the
//! one Elasticsearch gives.
//!
//! Execution: the conditions of `WHERE` that a search can express are sent to the index as a filter that may match more
//! documents than needed, and every condition is then evaluated on each row, so the result never depends on how much
//! was pushed down. Documents are read in pages; `LIMIT` stops the read early, `STATS` aggregates as rows arrive and
//! `SORT ... LIMIT n` keeps only the best `n` rows. Spatial values follow ES|QL: distances are those of `sloppy.rs`
//! over the coordinates as doc values hold them (quantized to 32 bits), as are centroids and grid
//! cells.

use std::cell::Cell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::index::Index;

use agg::{is_aggregate, kahan, Agg, AggKind, AggState};
use parse::{Ast, Cmd, Field, Node, Params, Parser, STAR};
pub(crate) use rows::{Asked, Page, Parked, Reader, MOST_BYTES as PAGE_BYTES, WIRE as ROWS_WIRE};

/// The `LIMIT` Elasticsearch adds to a query without one, and the largest it accepts.
const DEFAULT_LIMIT: usize = 1000;
const MAX_LIMIT: usize = 10_000;
/// Documents per page read from the index.
const PAGE: usize = 1000;
/// The most columns `EVAL` makes in a query.
const MAX_EVALS: usize = 5_000;
/// The characters of a query, as Elasticsearch has it.
const MAX_QUERY_LENGTH: usize = 1_000_000;

type Rings = Vec<Vec<(f64, f64)>>;

#[path = "esql_agg.rs"]
mod agg;
#[path = "esql_fun.rs"]
pub(crate) mod fun;
pub(crate) use fun::java_f64;
#[path = "esql_exec.rs"]
pub(crate) mod native;
#[path = "esql_parse.rs"]
mod parse;
#[path = "esql_rows.rs"]
mod rows;
#[path = "esql_search.rs"]
mod search;
#[path = "esql_time.rs"]
mod time;
#[path = "esql_view.rs"]
pub(crate) mod view;

// ---------------------------------------------------------------- errors

/// A column of the query, and the view whose text it is in.
struct Column(usize, Option<String>);

impl std::fmt::Display for Column {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.1 {
            Some(view) => write!(f, "{} (in view [{view}])", self.0),
            None => write!(f, "{}", self.0),
        }
    }
}

fn line_col(src: &str, at: usize) -> (usize, Column) {
    let (from, view) = view::at(at).map_or((0, None), |(from, name)| (from, Some(name)));
    let before = &src[from.min(src.len())..at.min(src.len())];
    let line = before.matches('\n').count() + 1;
    let col = before.rsplit('\n').next().map(|l| l.chars().count()).unwrap_or(0) + 1;
    (line, Column(col, view))
}

fn parsing(src: &str, at: usize, msg: impl std::fmt::Display) -> EsError {
    let (l, c) = line_col(src, at);
    EsError::new(400, "parsing_exception", format!("line {l}:{c}: {msg}"))
}

fn verification(src: &str, at: usize, msg: impl std::fmt::Display) -> EsError {
    let (l, c) = line_col(src, at);
    EsError::new(
        400,
        "verification_exception",
        format!("Found 1 problem\nline {l}:{c}: {msg}"),
    )
}

/// Several errors of [`verification`] as one.
fn verifications(all: Vec<EsError>) -> EsResult<()> {
    let n = all.len();
    let Some(first) = all.first() else { return Ok(()) };
    let mut e = EsError::new(400, "verification_exception", format!("Found {n} problems"));
    if n == 1 {
        return Err(first.clone());
    }
    for x in &all {
        e.reason
            .push_str(x.reason.strip_prefix("Found 1 problem").unwrap_or(&x.reason));
    }
    Err(e)
}

fn unsupported(what: impl std::fmt::Display) -> EsError {
    EsError::unsupported(format!("ES|QL {what}"))
}

// ---------------------------------------------------------------- types and values

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
enum Ty {
    Null,
    Boolean,
    Integer,
    Long,
    Double,
    /// the value of a constant of a query too, and of what functions make
    Keyword,
    Text,
    /// milliseconds
    Datetime,
    /// nanoseconds
    DateNanos,
    /// by its key ([`crate::ip::key`]), which sorts as the addresses do
    Ip,
    /// by its key ([`crate::version::key`])
    Version,
    UnsignedLong,
    GeoPoint,
    GeoShape,
    Geohash,
    Geotile,
    Geohex,
    DateRange,
    /// the text of an object with a list of keywords for every key (see [`flattened`])
    Flattened,
    /// spans of time: only constants are
    DatePeriod,
    TimeDuration,
    /// `_source`: its text
    Source,
    /// a type ES|QL has no values of, or one this server does not read (see `Lacks`)
    Unsupported,
}

impl Ty {
    fn name(self) -> &'static str {
        match self {
            Ty::Null => "null",
            Ty::Boolean => "boolean",
            Ty::Integer => "integer",
            Ty::Long => "long",
            Ty::Double => "double",
            Ty::Keyword => "keyword",
            Ty::Text => "text",
            Ty::Datetime => "datetime",
            Ty::DateNanos => "date_nanos",
            Ty::Ip => "ip",
            Ty::Version => "version",
            Ty::UnsignedLong => "unsigned_long",
            Ty::GeoPoint => "geo_point",
            Ty::GeoShape => "geo_shape",
            Ty::Geohash => "geohash",
            Ty::Geotile => "geotile",
            Ty::Geohex => "geohex",
            Ty::DateRange => "date_range",
            Ty::Flattened => "flattened",
            Ty::DatePeriod => "date_period",
            Ty::TimeDuration => "time_duration",
            Ty::Source => "_source",
            Ty::Unsupported => "unsupported",
        }
    }
    /// The name of the type of a column.
    fn column(self) -> &'static str {
        match self {
            Ty::Datetime => "date",
            t => t.name(),
        }
    }
    fn string(self) -> bool {
        matches!(self, Ty::Keyword | Ty::Text)
    }
    /// The type of what is made of a value: a text gives a keyword.
    fn keyword(self) -> Ty {
        match self {
            Ty::Text => Ty::Keyword,
            t => t,
        }
    }
    fn instant(self) -> bool {
        matches!(self, Ty::Datetime | Ty::DateNanos)
    }
    fn span(self) -> bool {
        matches!(self, Ty::DatePeriod | Ty::TimeDuration)
    }
    /// Without `unsigned_long`, which goes with its like only.
    fn numeric(self) -> bool {
        matches!(self, Ty::Integer | Ty::Long | Ty::Double)
    }
    fn number(self) -> bool {
        self.numeric() || self == Ty::UnsignedLong
    }
    fn spatial(self) -> bool {
        matches!(self, Ty::GeoPoint | Ty::GeoShape)
    }
    fn grid(self) -> bool {
        matches!(self, Ty::Geohash | Ty::Geotile | Ty::Geohex)
    }
    fn of_mapping(t: &str) -> Ty {
        match t {
            "keyword" | "constant_keyword" | "wildcard" => Ty::Keyword,
            "long" => Ty::Long,
            "integer" | "short" | "byte" | "token_count" => Ty::Integer,
            "text" | "match_only_text" | crate::semantic::TYPE => Ty::Text,
            "date" => Ty::Datetime,
            "date_nanos" => Ty::DateNanos,
            "ip" => Ty::Ip,
            "version" => Ty::Version,
            "unsigned_long" => Ty::UnsignedLong,
            "double" | "float" | "half_float" | "scaled_float" => Ty::Double,
            "boolean" => Ty::Boolean,
            "geo_point" => Ty::GeoPoint,
            "geo_shape" => Ty::GeoShape,
            "flattened" => Ty::Flattened,
            _ => Ty::Unsupported,
        }
    }
}

/// Whether the parts of a shape are lines: one ring each, not closed.
fn is_lines(polys: &[Rings]) -> bool {
    !polys.is_empty() && polys.iter().all(crate::geo::is_line)
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
enum Shape {
    Point(f64, f64),
    Polys(Vec<Rings>),
    /// `BBOX(minX, maxX, maxY, minY)`
    BBox(f64, f64, f64, f64),
}

/// A shape as a value. What comparing it with others needs is made once for all of its copies.
#[derive(Clone, serde::Deserialize)]
#[serde(from = "Shape")]
struct Drawn(Arc<Sketch>);

struct Sketch {
    shape: Shape,
    rings: rdb_common::sync::OnceLock<Vec<Rings>>,
    /// how often it was compared
    compared: std::sync::atomic::AtomicU32,
    outline: rdb_common::sync::OnceLock<Outlined>,
}

/// The outline of a shape, and the bounds of its parts.
struct Outlined {
    whole: crate::geo::Outline,
    parts: Vec<(f64, f64, f64, f64)>,
}

impl From<Shape> for Drawn {
    fn from(shape: Shape) -> Drawn {
        Drawn(Arc::new(Sketch {
            shape,
            rings: Default::default(),
            compared: Default::default(),
            outline: Default::default(),
        }))
    }
}

impl std::ops::Deref for Drawn {
    type Target = Shape;
    fn deref(&self) -> &Shape {
        &self.0.shape
    }
}

impl std::fmt::Debug for Drawn {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.shape.fmt(f)
    }
}

impl serde::Serialize for Drawn {
    fn serialize<S: serde::Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        self.0.shape.serialize(to)
    }
}

impl Drawn {
    /// So often a shape is compared as it is: the shape of a row is not compared more than that.
    const AS_IT_IS: u32 = 4;

    fn rings(&self) -> &[Rings] {
        self.0.rings.get_or_init(|| self.0.shape.rings())
    }

    /// Its outline, if it is worth one.
    fn outlined(&self) -> Option<&Outlined> {
        use std::sync::atomic::Ordering::Relaxed;
        if self.0.compared.load(Relaxed) < Self::AS_IT_IS {
            self.0.compared.fetch_add(1, Relaxed);
            return None;
        }
        Some(self.0.outline.get_or_init(|| {
            let rings = self.rings();
            crate::memgov::made(128 * rings.iter().flatten().map(Vec::len).sum::<usize>(), "esql");
            Outlined {
                whole: crate::geo::Outline::new(rings),
                parts: rings
                    .iter()
                    .map(|p| crate::geo::bbox(std::slice::from_ref(p)))
                    .collect(),
            }
        }))
    }
}

/// A point or a shape of an argument.
#[derive(Clone, Copy)]
enum Seen<'a> {
    At(f64, f64),
    Of(&'a Drawn),
}

impl Seen<'_> {
    fn of(v: &V) -> Option<Seen<'_>> {
        match v {
            V::P(lat, lon) => Some(Seen::At(*lat, *lon)),
            V::Shape(s) => Some(match **s {
                Shape::Point(lat, lon) => Seen::At(lat, lon),
                _ => Seen::Of(s),
            }),
            _ => None,
        }
    }
}

impl Shape {
    fn rings(&self) -> Vec<Rings> {
        match *self {
            Shape::Point(lat, lon) => vec![vec![vec![(lon, lat)]]],
            Shape::Polys(ref r) => r
                .iter()
                .flat_map(|p| match crate::geo::is_line(p) {
                    true => vec![p.clone()],
                    false => crate::geo::polygon(p.clone(), false),
                })
                .collect(),
            // (two of them, if it goes over the date line)
            Shape::BBox(minx, maxx, maxy, miny) => crate::geo::envelope(minx, maxy, maxx, miny),
        }
    }
    fn geojson(&self) -> J {
        match *self {
            Shape::Point(lat, lon) => json!({"type": "point", "coordinates": [lon, lat]}),
            Shape::BBox(minx, maxx, maxy, miny) => {
                json!({"type": "envelope", "coordinates": [[minx, maxy], [maxx, miny]]})
            }
            Shape::Polys(ref polys) if is_lines(polys) => {
                let l = |r: &Vec<Vec<(f64, f64)>>| J::Array(r[0].iter().map(|&(x, y)| json!([x, y])).collect());
                if polys.len() == 1 {
                    json!({"type": "linestring", "coordinates": l(&polys[0])})
                } else {
                    json!({"type": "multilinestring", "coordinates": J::Array(polys.iter().map(l).collect())})
                }
            }
            Shape::Polys(ref polys) => {
                let p = |r: &Vec<Vec<(f64, f64)>>| -> J {
                    J::Array(
                        r.iter()
                            .map(|ring| J::Array(ring.iter().map(|&(x, y)| json!([x, y])).collect()))
                            .collect(),
                    )
                };
                if polys.len() == 1 {
                    json!({"type": "polygon", "coordinates": p(&polys[0])})
                } else {
                    json!({"type": "multipolygon", "coordinates": J::Array(polys.iter().map(p).collect())})
                }
            }
        }
    }
    fn wkt(&self) -> String {
        match *self {
            Shape::Point(lat, lon) => format!("POINT ({} {})", jd(lon), jd(lat)),
            Shape::BBox(a, b, c, d) => format!("BBOX ({}, {}, {}, {})", jd(a), jd(b), jd(c), jd(d)),
            Shape::Polys(ref polys) if is_lines(polys) => {
                let l = |r: &Vec<Vec<(f64, f64)>>| {
                    let pts: Vec<String> = r[0].iter().map(|&(x, y)| format!("{} {}", jd(x), jd(y))).collect();
                    format!("({})", pts.join(", "))
                };
                if polys.len() == 1 {
                    format!("LINESTRING {}", l(&polys[0]))
                } else {
                    let ls: Vec<String> = polys.iter().map(l).collect();
                    format!("MULTILINESTRING ({})", ls.join(", "))
                }
            }
            Shape::Polys(ref polys) => {
                let poly = |r: &Vec<Vec<(f64, f64)>>| {
                    let rings: Vec<String> = r
                        .iter()
                        .map(|ring| {
                            let pts: Vec<String> = ring.iter().map(|&(x, y)| format!("{} {}", jd(x), jd(y))).collect();
                            format!("({})", pts.join(", "))
                        })
                        .collect();
                    format!("({})", rings.join(", "))
                };
                if polys.len() == 1 {
                    format!("POLYGON {}", poly(&polys[0]))
                } else {
                    let ps: Vec<String> = polys.iter().map(poly).collect();
                    format!("MULTIPOLYGON ({})", ps.join(", "))
                }
            }
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
enum V {
    Null,
    B(bool),
    /// a whole number, or an instant
    I(i64),
    /// an `unsigned_long`
    U(u64),
    D(f64),
    S(String),
    /// a geo point as written: (lat, lon)
    P(f64, f64),
    Shape(Drawn),
    /// a grid cell: geohash `(cell << 4) | length`, geotile `zoom << 58 | x << 29 | y`, geohex the H3 index
    Cell(u64),
    /// a range of dates, without its end
    R(i64, i64),
    /// years, months and days
    Period(i32, i32, i32),
    /// a length of time
    Span(time::Length),
    /// two values or more
    M(Vec<V>),
    /// the value of a field that is not the same type in every index, with the type it has in its own
    Of(Ty, Box<V>),
}

impl V {
    /// The bytes of the value in a row.
    fn heap(&self) -> usize {
        std::mem::size_of::<V>()
            + match self {
                V::S(s) => s.len(),
                V::Shape(s) => match &**s {
                    Shape::Polys(p) => p.iter().flatten().map(|r| 24 + 16 * r.len()).sum::<usize>() + 64,
                    _ => 64,
                },
                V::M(all) => all.iter().map(V::heap).sum(),
                V::Of(_, v) => v.heap(),
                _ => 0,
            }
    }

    /// A copy that is counted before it is made: a wide value may go into any number of columns and keys.
    fn copy(&self) -> V {
        crate::memgov::made(self.heap(), "esql");
        self.clone()
    }

    /// Several values as one: none are no value.
    fn many(mut all: Vec<V>) -> V {
        match all.len() {
            0 | 1 => all.pop().unwrap_or(V::Null),
            _ => V::M(all),
        }
    }

    /// The values there are.
    fn each(&self) -> &[V] {
        match self {
            V::Null => &[],
            V::M(all) => all,
            one => std::slice::from_ref(one),
        }
    }

    fn is_null(&self) -> bool {
        matches!(self, V::Null)
    }
    fn f64(&self) -> Option<f64> {
        match *self {
            V::I(i) => Some(i as f64),
            V::U(u) => Some(u as f64),
            V::D(d) => Some(d),
            _ => None,
        }
    }
}

/// Java's `Double.toString`.
pub fn jd(d: f64) -> String {
    let mut s = String::with_capacity(24);
    crate::util_fmt::java_double(d, &mut s);
    s
}

fn quantized(lat: f64, lon: f64) -> (f64, f64) {
    crate::geo::quantize(lat, lon)
}

fn geohash_value(lat: f64, lon: f64, len: u32) -> u64 {
    crate::geo::geohash_cell(lat, lon, len) << 4 | len as u64
}

fn geotile_value(lat: f64, lon: f64, zoom: u32) -> u64 {
    let (qlat, qlon) = quantized(lat, lon);
    let tiles = 1u32 << zoom;
    let x = crate::geo::tile_x(qlon, tiles) as u64;
    let y = crate::geo::tile_y(qlat, tiles) as u64;
    (zoom as u64) << 58 | x << 29 | y
}

fn cell_text(ty: Ty, c: u64) -> String {
    match ty {
        Ty::Geohash => crate::geo::geohash_text(c >> 4, (c & 15) as u32),
        Ty::Geotile => format!("{}/{}/{}", c >> 58, (c >> 29) & ((1 << 29) - 1), c & ((1 << 29) - 1)),
        _ => format!("{c:x}"),
    }
}

/// (min_lat, max_lat, min_lon, max_lon) of a cell.
fn cell_rect(ty: Ty, c: u64) -> Option<(f64, f64, f64, f64)> {
    match ty {
        Ty::Geohash => Some(crate::geo::geohash_rect(c >> 4, (c & 15) as u32)),
        Ty::Geotile => {
            let (n, w, s, e) = crate::geo::tile_rect(
                (c >> 58) as u32,
                ((c >> 29) & ((1 << 29) - 1)) as u32,
                (c & ((1 << 29) - 1)) as u32,
            );
            Some((s, n, w, e))
        }
        _ => None,
    }
}

/// A WKT `POINT`, `POLYGON`, `MULTIPOLYGON` or `BBOX` as GeoJSON (`envelope` for a box).
/// `close`: a ring of a polygon that is not closed is closed, and not refused.
pub fn wkt_geojson(s: &str, close: bool) -> Option<J> {
    let mut words = Wkt {
        s,
        i: 0,
        refused: false,
        over: true,
        close,
        high: false,
    };
    words.shape().ok().map(|sh| sh.geojson())
}

/// The shape a text in the well-known form stands for, or what is wrong with it as Elasticsearch says it. The shapes
/// this server has no values for are refused.
fn read_wkt(s: &str) -> Result<Shape, String> {
    let mut words = Wkt {
        s,
        i: 0,
        refused: false,
        over: false,
        close: false,
        high: false,
    };
    let shape = words.shape();
    match shape {
        Err(what) if words.refused => {
            crate::memgov::raise(unsupported(format!("{what} is not supported by this server")))
        }
        shape => shape.map_err(|why| format!("Failed to parse WKT: {why}")),
    }
}

fn parse_wkt(s: &str, close: bool) -> Option<Shape> {
    Wkt {
        s,
        i: 0,
        refused: false,
        over: false,
        close,
        high: false,
    }
    .shape()
    .ok()
}

/// The words of a geometry text: names and numbers, brackets and commas.
struct Wkt<'a> {
    s: &'a str,
    i: usize,
    /// the error is that this server has no such shape
    refused: bool,
    /// coordinates past the date line and the poles are taken, as a field of shapes takes them
    over: bool,
    /// see [`wkt_geojson`]
    close: bool,
    /// each position has a height
    high: bool,
}

impl<'a> Wkt<'a> {
    fn not_here(&mut self, what: impl Into<String>) -> String {
        self.refused = true;
        what.into()
    }

    /// A line as a part of a shape.
    fn drawn(&mut self) -> Result<Rings, String> {
        let line = self.line()?;
        if line.len() < 2 {
            return Err(self.not_here("a line of one position"));
        }
        Ok(crate::geo::line_part(line))
    }

    fn closed(&mut self) -> Result<Rings, String> {
        let mut rings = self.rings()?;
        if self.close {
            for r in rings.iter_mut().filter(|r| r.first() != r.last()) {
                r.push(r[0]);
            }
        }
        if rings.iter().any(|r| r.len() < 4 || r.first() != r.last()) {
            return Err(self.not_here("a polygon with a ring that is not closed"));
        }
        Ok(rings)
    }

    fn word(&mut self) -> Option<&'a str> {
        let is_word = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '+' | '.') || c >= '\u{a0}';
        let rest = self.s[self.i..].trim_start_matches(|c: char| c <= ' ');
        self.i = self.s.len() - rest.len();
        let first = rest.chars().next()?;
        let len = match is_word(first) {
            true => rest.find(|c| !is_word(c)).unwrap_or(rest.len()),
            false => first.len_utf8(),
        };
        self.i += len;
        Some(&rest[..len])
    }

    /// The next word without taking it.
    fn ahead(&mut self) -> Option<&'a str> {
        let at = self.i;
        let word = self.word();
        self.i = at;
        word
    }

    /// The next word, a bracket or a comma.
    fn token(&mut self) -> Result<&'a str, String> {
        match self.word() {
            None => Err("expected word but found: END-OF-STREAM".into()),
            Some(w) if matches!(w, "(" | ")" | ",") || w.chars().all(char::is_alphanumeric) => Ok(w),
            Some(w) if w.chars().any(char::is_alphanumeric) || matches!(w, "-" | "+" | ".") => Ok(w),
            Some(w) => Err(format!("expected word but found: '{w}'")),
        }
    }

    fn number(&mut self) -> Result<f64, String> {
        match self.word() {
            None => Err("expected number but found: END-OF-STREAM".into()),
            Some(w) if w.chars().any(char::is_alphanumeric) => {
                fun::java_f64(w).ok_or_else(|| format!("invalid number found: {w}"))
            }
            Some(w) => Err(format!("expected number but found: '{w}'")),
        }
    }

    fn comma(&mut self) -> Result<(), String> {
        match self.token()? {
            "," => Ok(()),
            w => Err(format!("expected , but found: '{w}'")),
        }
    }

    fn close(&mut self) -> Result<(), String> {
        match self.token()? {
            ")" => Ok(()),
            w => Err(format!("expected ) but found: {w}")),
        }
    }

    /// Whether another part follows after a comma.
    fn more(&mut self) -> Result<bool, String> {
        match self.token()? {
            "," => Ok(true),
            ")" => Ok(false),
            w => Err(format!("expected , or ) but found: {w}")),
        }
    }

    /// Whether the shape is empty; else its bracket is open now.
    fn empty(&mut self) -> Result<bool, String> {
        match self.token()? {
            "(" => Ok(false),
            w if w.eq_ignore_ascii_case("empty") => Ok(true),
            w => Err(format!("expected EMPTY or ( but found: {w}")),
        }
    }

    fn open(&mut self) -> Result<(), String> {
        match self.empty()? {
            false => Ok(()),
            true => Err("expected ( but found: EMPTY".into()),
        }
    }

    /// The longitude and the latitude that come next.
    fn position(&mut self) -> Result<(f64, f64), String> {
        let (x, y) = (self.number()?, self.number()?);
        if self
            .ahead()
            .is_some_and(|w| w.starts_with(|c: char| c.is_ascii_digit() || matches!(c, '-' | '+' | '.')))
        {
            // (a third number is a height, a fourth is none)
            self.number()?;
            if let Some(w) = self.ahead().filter(|w| !matches!(*w, "," | ")")) {
                return Err(format!("expected ) but found: {w}"));
            }
            // (a field of shapes leaves the height out, or refuses it itself: see `geo::altitude`)
            if self.over {
                return Ok((x, y));
            }
            return Err(self.not_here("a position with a height"));
        }
        if self.high {
            return Err("When specifying 'Z' or 'M', coordinates must have three values".into());
        }
        Ok((x, y))
    }

    fn line(&mut self) -> Result<Vec<(f64, f64)>, String> {
        self.open()?;
        let mut out = vec![self.position()?];
        while self.more()? {
            crate::util::paced(1);
            out.push(self.position()?);
        }
        Ok(out)
    }

    fn rings(&mut self) -> Result<Rings, String> {
        self.open()?;
        let mut out = vec![self.line()?];
        while self.more()? {
            out.push(self.line()?);
        }
        Ok(out)
    }

    fn shape(&mut self) -> Result<Shape, String> {
        let kind = self.token()?.to_lowercase();
        const KNOWN: [&str; 10] = [
            "point",
            "multipoint",
            "linestring",
            "multilinestring",
            "polygon",
            "multipolygon",
            "bbox",
            "geometrycollection",
            "circle",
            "linearring",
        ];
        if !KNOWN.contains(&kind.as_str()) {
            return Err(format!("Unknown geometry type: {kind}"));
        }
        if self.over && matches!(self.ahead(), Some("Z" | "M")) {
            self.word();
            self.high = true;
        }
        if self.empty()? {
            match kind.as_str() {
                "point" => return Err("Empty POINT cannot be represented in WKB".into()),
                _ => return Err(self.not_here("an empty shape")),
            }
        }
        // (the bracket of these is that of their only line or of their rings)
        let inside = self.i;
        let whole = self.s[..inside].rfind('(').unwrap_or(0);
        let shape = match kind.as_str() {
            "point" => {
                let (x, y) = self.position()?;
                self.close()?;
                Shape::Point(y, x)
            }
            "bbox" => {
                let mut v = [0.0; 4];
                for (i, v) in v.iter_mut().enumerate() {
                    if i > 0 {
                        self.comma()?;
                    }
                    *v = self.number()?;
                }
                self.close()?;
                if v[2] < v[3] {
                    return Err("max y cannot be less than min y".into());
                }
                Shape::BBox(v[0], v[1], v[2], v[3])
            }
            "linestring" => {
                self.i = whole;
                Shape::Polys(vec![self.drawn()?])
            }
            "multilinestring" => {
                let mut all = vec![self.drawn()?];
                while self.more()? {
                    all.push(self.drawn()?);
                }
                Shape::Polys(all)
            }
            "polygon" => {
                self.i = whole;
                Shape::Polys(vec![self.closed()?])
            }
            "multipolygon" => {
                let mut all = vec![self.closed()?];
                while self.more()? {
                    all.push(self.closed()?);
                }
                Shape::Polys(all)
            }
            kind => return Err(self.not_here(format!("a shape of type [{kind}]"))),
        };
        let over = self.over;
        let sides = |x: f64, y: f64| -> Result<(), String> {
            if over {
                return Ok(());
            }
            if !(-180.0..=180.0).contains(&x) {
                return Err(format!("invalid longitude {}; must be between -180.0 and 180.0", jd(x)));
            }
            if !(-90.0..=90.0).contains(&y) {
                return Err(format!("invalid latitude {}; must be between -90.0 and 90.0", jd(y)));
            }
            Ok(())
        };
        match &shape {
            Shape::Point(lat, lon) => sides(*lon, *lat)?,
            Shape::BBox(minx, maxx, maxy, miny) => {
                sides(*minx, *miny)?;
                sides(*maxx, *maxy)?;
            }
            Shape::Polys(all) => (all.iter().flatten().flatten()).try_for_each(|(x, y)| sides(*x, *y))?,
        }
        Ok(shape)
    }
}

/// Lucene's `LevenshteinDistance.getDistance`: 1 - edits / longer length, in `f32`.
fn levenshtein(target: &str, other: &str) -> f32 {
    let sa: Vec<char> = target.chars().collect();
    let ob: Vec<char> = other.chars().collect();
    let (n, m) = (sa.len(), ob.len());
    if n == 0 || m == 0 {
        return if n == m { 1.0 } else { 0.0 };
    }
    let mut p: Vec<usize> = (0..=n).collect();
    let mut d = vec![0usize; n + 1];
    for (j, &tj) in ob.iter().enumerate() {
        crate::util::paced(n);
        d[0] = j + 1;
        for i in 1..=n {
            let cost = usize::from(sa[i - 1] != tj);
            d[i] = (d[i - 1] + 1).min(p[i] + 1).min(p[i - 1] + cost);
        }
        std::mem::swap(&mut p, &mut d);
    }
    1.0 - p[n] as f32 / n.max(m) as f32
}

/// Whether Elasticsearch has a function of this name.
fn es_knows(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    include_str!("../data/esql/functions.txt").lines().any(|l| l == lower)
}

/// The error for a function this server does not run: Elasticsearch's "Unknown function" for a name it does
/// not know either, an explicit refusal for one it knows.
fn function_error(src: &str, at: usize, name: &str) -> EsError {
    if es_knows(name) {
        unsupported(format!(
            "function [{}] is not supported by this server",
            name.to_ascii_uppercase()
        ))
    } else {
        verification(src, at, unknown_function(name))
    }
}

/// The names at least half similar to `name`, the most similar first, ties in the order they are given.
fn similar<'n>(name: &str, names: &[&'n str]) -> Vec<&'n str> {
    // (a name that long is no slip of the pen)
    if name.len() > 100 {
        return Vec::new();
    }
    let mut scored: Vec<(f32, &str)> = names
        .iter()
        .filter(|n| n.len() <= 200)
        .take(10_000)
        .map(|f| (levenshtein(name, f), *f))
        .filter(|(d, _)| *d >= 0.5)
        .collect();
    scored.sort_by(|a, b| b.0.total_cmp(&a.0));
    scored.into_iter().map(|(_, f)| f).collect()
}

/// "did you mean", as Elasticsearch asks it.
fn did_you_mean(near: &[&str]) -> String {
    match near {
        [] => String::new(),
        [one] => format!(", did you mean [{one}]?"),
        many => format!(", did you mean any of [{}]?", many.join(", ")),
    }
}

/// "Unknown function [x]" with Elasticsearch's suggestions.
fn unknown_function(name: &str) -> String {
    if name.len() > 100 {
        return format!("Unknown function [{name}]");
    }
    let names: Vec<&str> = include_str!("../data/esql/functions.txt")
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect();
    let near = similar(&name.to_ascii_lowercase(), &names);
    format!("Unknown function [{name}]{}", did_you_mean(&near))
}

// ---------------------------------------------------------------- typed expressions

/// The functions on shapes and cells, and those that turn a value into a text.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fun {
    ToGeopoint,
    /// with the type of what becomes a shape
    ToGeoshape(Ty),
    ToGeohash,
    ToGeotile,
    ToGeohex,
    /// the text of a value of the type, which says how it is written
    ToString(Ty),
    StDistance,
    /// with the type of the cell when one side is one
    StRel(Rel, Option<Ty>),
    StGeohash,
    StGeotile,
    StGeohex,
    StX,
    StY,
    StEnvelope,
    StSimplify,
    /// a side of the box around a shape: west, east, south, north
    StSide(u8),
    StPoints,
    StDimension,
    StType,
    StIsEmpty,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Rel {
    Intersects,
    Disjoint,
    Within,
    Contains,
}

/// Where an expression stands in the query.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Src {
    at: u32,
    end: u32,
}

impl Src {
    fn from(at: usize, end: usize) -> Src {
        Src {
            at: at as u32,
            end: end as u32,
        }
    }
    fn of(n: &Node) -> Src {
        Src {
            at: n.at as u32,
            end: n.end as u32,
        }
    }
}

#[derive(Clone, Debug)]
enum E {
    Lit(V),
    Col(usize),
    Fun(Fun, Vec<E>, Src),
    Call(Arc<fun::Call>, Vec<E>),
    Cmp(&'static str, Box<E>, Box<E>, Src),
    And(Box<E>, Box<E>),
    Or(Box<E>, Box<E>),
    Not(Box<E>, Src),
    Arith(&'static str, Box<E>, Box<E>, Ty, Src),
    /// a date and a span that is added to it (1) or taken from it (-1)
    Shift(Box<E>, Box<E>, i64, Ty, Src),
    Neg(Box<E>, Ty, Src),
    IsNull(Box<E>, bool),
    In(Box<E>, Vec<E>, Src),
    Like(Box<E>, Arc<Vec<crate::multiterm::TermMatcher>>, Src),
    /// conditions and values in turn, and the value otherwise
    Case(Vec<E>, Src),
    Coalesce(Vec<E>),
    /// a field that is not the same type in every index: what is made of its value for each type, which is the only
    /// column there
    ByType(Box<E>, Arc<Vec<(Ty, E)>>),
    /// a search, and whether its score is what matters or only that it finds the document
    Asked(Arc<J>, bool),
    /// the answer to such a question: the column of all of them, and which one
    Answer(usize, usize),
    /// whether any of the values is what is looked for; never null
    Holds(Box<E>, Arc<search::Sought>),
    /// the sum of scores, rounded to a `float` or not
    Total(Vec<E>, bool),
    /// what fails here is told to nobody
    Quiet(Box<E>),
}

impl E {
    /// The expressions it is made of.
    fn parts(&self) -> Vec<&E> {
        match self {
            E::Lit(_) | E::Col(_) | E::Asked(..) | E::Answer(..) => vec![],
            E::Fun(_, a, _) | E::Call(_, a) | E::Case(a, _) | E::Coalesce(a) | E::Total(a, _) => a.iter().collect(),
            E::Cmp(_, a, b, _) | E::And(a, b) | E::Or(a, b) | E::Arith(_, a, b, _, _) | E::Shift(a, b, ..) => {
                vec![a, b]
            }
            E::Not(a, _) | E::Neg(a, ..) | E::IsNull(a, _) | E::Like(a, ..) | E::ByType(a, _) => vec![a],
            E::Holds(a, _) | E::Quiet(a) => vec![a],
            E::In(a, all, _) => std::iter::once(&**a).chain(all).collect(),
        }
    }

    /// The same expression over other parts; `None` when `f` gives one up.
    fn over(&self, f: &mut dyn FnMut(&E) -> Option<E>) -> Option<E> {
        fn all(a: &[E], f: &mut dyn FnMut(&E) -> Option<E>) -> Option<Vec<E>> {
            a.iter().map(f).collect()
        }
        let mut one = |e: &E| f(e).map(Box::new);
        Some(match self {
            E::Lit(v) => E::Lit(v.copy()),
            E::Col(i) => E::Col(*i),
            E::Cmp(op, a, b, at) => E::Cmp(op, one(a)?, one(b)?, *at),
            E::And(a, b) => E::And(one(a)?, one(b)?),
            E::Or(a, b) => E::Or(one(a)?, one(b)?),
            E::Not(a, at) => E::Not(one(a)?, *at),
            E::Arith(op, a, b, t, at) => E::Arith(op, one(a)?, one(b)?, *t, *at),
            E::Shift(a, b, sign, t, at) => E::Shift(one(a)?, one(b)?, *sign, *t, *at),
            E::Neg(a, t, at) => E::Neg(one(a)?, *t, *at),
            E::IsNull(a, not) => E::IsNull(one(a)?, *not),
            E::Like(a, p, at) => E::Like(one(a)?, p.clone(), *at),
            E::Fun(g, a, at) => E::Fun(*g, all(a, f)?, *at),
            E::Call(c, a) => E::Call(c.clone(), all(a, f)?),
            E::In(a, b, at) => E::In(one(a)?, all(b, f)?, *at),
            E::Case(a, at) => E::Case(all(a, f)?, *at),
            E::Coalesce(a) => E::Coalesce(all(a, f)?),
            E::ByType(a, each) => E::ByType(one(a)?, each.clone()),
            E::Asked(q, scored) => E::Asked(q.clone(), *scored),
            E::Answer(i, k) => E::Answer(*i, *k),
            E::Holds(a, what) => E::Holds(one(a)?, what.clone()),
            E::Total(a, float) => E::Total(all(a, f)?, *float),
            E::Quiet(a) => E::Quiet(one(a)?),
        })
    }
}

#[derive(Clone, Debug)]
struct Col {
    name: String,
    ty: Ty,
    /// the value of every row, when it is a constant
    fixed: Option<V>,
    /// a number it shares with the columns that are only another name of it
    same: u64,
    /// how wide its buckets are, for `_meta`
    width: Option<J>,
    /// the types the indices have it as, when those are several
    union: Option<Arc<Vec<Ty>>>,
    /// the field of the index it is, for a search in it
    field: Option<search::Indexed>,
    /// how an index has its values, while a condition on it is one that Elasticsearch gives to the index
    kept: Option<Kept>,
    /// why it has no values, if it has another name than the field it is
    lacks: Option<Arc<Lacks>>,
}

impl Col {
    fn new(name: impl Into<String>, ty: Ty) -> Col {
        Col {
            name: name.into(),
            ty,
            fixed: None,
            same: next_same(),
            width: None,
            union: None,
            field: None,
            kept: None,
            lacks: None,
        }
    }

    /// Why it has no values, if it is a column of a type without them.
    fn lacks<'a>(&'a self, missing: &'a Missing) -> Option<&'a Lacks> {
        match self.ty {
            Ty::Unsupported => self.lacks.as_deref().or(missing.get(&self.name)),
            _ => None,
        }
    }
}

fn next_same() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// What `Warning` headers tell of: the expressions that failed on a row and were taken as null, by their places.
#[derive(Default)]
struct Warnings {
    of: Vec<Failures>,
    by: HashMap<Src, usize>,
    /// what is told of once, whatever the rows are
    notes: Vec<String>,
}

struct Failures {
    at: Src,
    /// what the value is taken as
    taken: &'static str,
    count: usize,
    /// what went wrong, each once
    why: Vec<String>,
}

impl Warnings {
    /// The failures of one expression that are told of; one more is not kept, whatever number of rows fails.
    const MOST: usize = 20;
    /// The characters of a value a warning shows.
    const SHOWN: usize = 1_000;
    /// The expressions that are told of.
    const EXPRESSIONS: usize = 100;
    /// The bytes of all the headers: clients and proxies refuse an answer with much more than that.
    const HEADERS: usize = 32 << 10;

    fn none(&self) -> bool {
        self.of.is_empty() && self.notes.is_empty()
    }

    fn failed(&mut self, at: Src, t: fun::Thrown) {
        self.failed_as(at, t, "null");
    }

    fn failed_as(&mut self, at: Src, t: fun::Thrown, taken: &'static str) {
        let next = self.of.len();
        let i = *self.by.entry(at).or_insert(next);
        if i == next {
            if next >= Self::EXPRESSIONS {
                self.by.remove(&at);
                return;
            }
            self.of.push(Failures {
                at,
                taken,
                count: 0,
                why: vec![],
            });
        }
        let f = &mut self.of[i];
        if f.count == Self::MOST {
            return;
        }
        f.count += 1;
        let cut = (t.1.char_indices().nth(Self::SHOWN)).map_or(&t.1[..], |(i, _)| &t.1[..i]);
        let why = format!("{}: {cut}", t.0);
        if !f.why.contains(&why) {
            f.why.push(why);
        }
    }

    /// Adds what is told of by `more`.
    fn join(&mut self, more: Warnings) {
        self.notes.extend(more.notes);
        for f in more.of {
            match self.by.get(&f.at) {
                Some(&i) => {
                    let had = &mut self.of[i];
                    let room = Self::MOST - had.count;
                    had.count = (had.count + f.count).min(Self::MOST);
                    let new: Vec<String> = (f.why.into_iter().filter(|w| !had.why.contains(w)).take(room)).collect();
                    had.why.extend(new);
                }
                None if self.of.len() < Self::EXPRESSIONS => {
                    self.by.insert(f.at, self.of.len());
                    self.of.push(f);
                }
                None => {}
            }
        }
    }

    /// The texts of the headers.
    fn told(&self, src: &str) -> Vec<String> {
        let mut out = self.notes.clone();
        for f in &self.of {
            let (l, c) = line_col(src, f.at.at as usize);
            let text = src.get(f.at.at as usize..f.at.end as usize).unwrap_or("");
            let cut = (text.char_indices().nth(Self::SHOWN)).map_or(text, |(i, _)| &text[..i]);
            out.push(format!(
                "Line {l}:{c}: evaluation of [{cut}] failed, treating result as {}. Only first {} failures recorded.",
                f.taken,
                Self::MOST
            ));
            out.extend(f.why.iter().map(|w| format!("Line {l}:{c}: {w}")));
        }
        out
    }
}

/// Why a field has no values in ES|QL.
#[derive(Clone, Debug)]
enum Lacks {
    /// Elasticsearch has none for its type either
    Type(String),
    /// the queries whose rows are put together have it with these types
    Conflict(Vec<String>),
    /// the indices map it so, as is told of, and to these types
    Ambiguous(String, Vec<String>),
    /// Elasticsearch reads it, this server does not
    Here(String),
}

impl Lacks {
    /// What is said where its values are asked for; `None`: that it is this server that has none.
    fn told(&self, name: &str) -> Option<String> {
        Some(match self {
            Lacks::Here(_) => return None,
            Lacks::Type(t) => format!("Cannot use field [{name}] with unsupported type [{t}]"),
            Lacks::Ambiguous(how, _) => how.clone(),
            Lacks::Conflict(all) => {
                let all = all.join(", ");
                format!("Column [{name}] has conflicting data types in subqueries: [{all}]")
            }
        })
    }
}

/// The fields without values, by name.
type Missing = HashMap<String, Lacks>;

/// What an expression is part of.
#[derive(Clone, Copy)]
enum Place<'b> {
    Row,
    /// a key of `BY`, which may be a call of `BUCKET`
    Key,
    /// a column of `STATS`: of aggregates and keys
    Aggregates(&'b Made<'b>),
    /// an argument of this aggregate
    Argument(&'b Node, &'b Made<'b>),
}

/// The keys of a `STATS`, and the aggregates found in its columns so far.
struct Made<'b> {
    /// the columns before it
    cols: &'b [Col],
    /// the keys, their names and types
    keys: Vec<(&'b Node, String, Ty, E)>,
    aggs: std::cell::RefCell<Vec<Agg>>,
    /// the condition of the aggregates of the column at hand
    filter: std::cell::RefCell<Option<E>>,
}

/// The place of the first key among the columns of [`Place::Aggregates`]; the aggregates come before.
const KEYS: usize = 1 << 32;

struct Ctx<'a> {
    src: &'a str,
    missing: &'a Missing,
    place: Place<'a>,
    /// the source command
    from: Src,
}

/// Whether two expressions are the same but for how they are written.
fn same(a: &Node, b: &Node) -> bool {
    let all = |a: &[Node], b: &[Node]| a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b));
    match (&a.ast, &b.ast) {
        (Ast::Val(v, t), Ast::Val(w, u)) => t == u && group_key(v) == group_key(w),
        (Ast::Str(v), Ast::Str(w)) | (Ast::Col(v), Ast::Col(w)) => v == w,
        (Ast::Call(f, a), Ast::Call(g, b)) => f.eq_ignore_ascii_case(g) && all(a, b),
        (Ast::Star, Ast::Star) => true,
        (Ast::Bin(o, a, b), Ast::Bin(p, c, d)) => o == p && same(a, c) && same(b, d),
        (Ast::Not(a), Ast::Not(b)) | (Ast::Neg(a), Ast::Neg(b)) => same(a, b),
        (Ast::IsNull(a, n), Ast::IsNull(b, m)) => n == m && same(a, b),
        (Ast::Cast(a, t), Ast::Cast(b, u)) => t == u && same(a, b),
        (Ast::In(a, x), Ast::In(b, y)) => same(a, b) && all(x, y),
        (Ast::Like(a, p, r), Ast::Like(b, q, s)) => r == s && p == q && same(a, b),
        _ => false,
    }
}

/// A condition as Elasticsearch simplifies those of `WHERE` before it looks at any row: a null joined by `OR` is left out,
/// and one joined by `AND` is all there is.
fn without_null(e: &E) -> E {
    let null = |e: &E| matches!(e, E::Lit(V::Null));
    crate::memgov::made(std::mem::size_of::<E>() + 16, "esql");
    match e.over(&mut |x| Some(without_null(x))).unwrap_or(E::Lit(V::Null)) {
        E::Or(a, b) if null(&a) => *b,
        E::Or(a, b) if null(&b) => *a,
        E::And(a, b) if null(&a) || null(&b) => E::Lit(V::Null),
        e => e,
    }
}

/// Whether two expressions with the same text were also compiled to the same, in the same unit.
fn alike(a: &E, b: &E) -> bool {
    let own = match (a, b) {
        (E::Lit(v), E::Lit(w)) => group_key(v) == group_key(w),
        (E::Col(i), E::Col(k)) => i == k,
        (E::Fun(f, ..), E::Fun(g, ..)) => std::mem::discriminant(f) == std::mem::discriminant(g),
        (E::Cmp(o, ..), E::Cmp(p, ..)) => o == p,
        (E::Arith(o, _, _, t, _), E::Arith(p, _, _, u, _)) => o == p && t == u,
        (E::Shift(_, _, s, t, _), E::Shift(_, _, z, u, _)) => s == z && t == u,
        (E::Neg(_, t, _), E::Neg(_, u, _)) => t == u,
        _ => std::mem::discriminant(a) == std::mem::discriminant(b),
    };
    let (a, b) = (a.parts(), b.parts());
    own && a.len() == b.len() && a.iter().zip(&b).all(|(a, b)| alike(a, b))
}

/// Whether `part` is the expression or a part of it.
fn holds(n: &Node, part: &Node) -> bool {
    same(n, part)
        || match &n.ast {
            Ast::Col(_) | Ast::Val(..) | Ast::Str(_) | Ast::Star | Ast::Options(_) => false,
            Ast::Call(_, a) => a.iter().any(|a| holds(a, part)),
            Ast::Bin(_, a, b) => holds(a, part) || holds(b, part),
            Ast::Not(a) | Ast::Neg(a) | Ast::IsNull(a, _) | Ast::Cast(a, _) | Ast::Like(a, ..) => holds(a, part),
            Ast::In(a, all) => holds(a, part) || all.iter().any(|a| holds(a, part)),
        }
}

/// Whether the column is looked at anywhere in the expression.
fn mentions(n: &Node, column: &str) -> bool {
    match &n.ast {
        Ast::Col(c) => c == column,
        Ast::Val(..) | Ast::Str(_) | Ast::Star | Ast::Options(_) => false,
        Ast::Call(_, a) => a.iter().any(|a| mentions(a, column)),
        Ast::Bin(_, a, b) => mentions(a, column) || mentions(b, column),
        Ast::Not(a) | Ast::Neg(a) | Ast::IsNull(a, _) | Ast::Cast(a, _) | Ast::Like(a, ..) => mentions(a, column),
        Ast::In(a, all) => mentions(a, column) || all.iter().any(|a| mentions(a, column)),
    }
}

const COMPARED: &str = "boolean, cartesian_point, cartesian_shape, date_nanos, date_range, datetime, dense_vector, double, flattened, geo_point, geo_shape, geohash, geohex, geotile, integer, ip, keyword, long, text, unsigned_long or version";
const ORDERED: &str = "date_nanos, datetime, double, integer, ip, keyword, long, text, unsigned_long or version";

impl<'a> Ctx<'a> {
    fn text(&self, n: &Node) -> &'a str {
        &self.src[n.at..n.end]
    }
    fn err(&self, n: &Node, msg: impl std::fmt::Display) -> EsError {
        verification(self.src, n.at, msg)
    }
    fn at<'b>(&self, place: Place<'b>) -> Ctx<'b>
    where
        'a: 'b,
    {
        Ctx {
            src: self.src,
            missing: self.missing,
            place,
            from: self.from,
        }
    }

    fn compile(&self, n: &Node, cols: &[Col]) -> EsResult<(E, Ty)> {
        // (looked for among the keys and the columns)
        crate::util::paced(match self.place {
            Place::Aggregates(made) => 1 + made.keys.len() + cols.len() / 8,
            _ => 1 + cols.len() / 8,
        });
        // (a key that is made of a grouping function may be named by an aggregate too)
        if let (Place::Argument(_, made), Ast::Call(name, _)) = (self.place, &n.ast) {
            if ["bucket", "bin", "tbucket"]
                .iter()
                .any(|b| name.eq_ignore_ascii_case(b))
                && made.keys.iter().any(|k| holds(k.0, n))
            {
                return self.at(Place::Key).compile(n, cols);
            }
        }
        if let Place::Aggregates(made) = self.place {
            if !matches!(n.ast, Ast::Val(..) | Ast::Str(_)) {
                if let Some(k) = made.keys.iter().position(|(key, ..)| same(key, n)) {
                    return Ok((E::Col(KEYS + k), made.keys[k].2));
                }
            }
        }
        // (a conversion makes one type of the several a field has)
        let converted = match &n.ast {
            Ast::Cast(x, _) => Some(&**x),
            Ast::Call(name, args) if fun::converts(name) => args.first(),
            _ => None,
        };
        if let Some((x, name)) = converted.and_then(|x| match &x.ast {
            Ast::Col(name) => Some((x, name)),
            _ => None,
        }) {
            let at = cols.iter().rposition(|c| c.name == *name);
            if let Some((i, union)) = at.and_then(|i| Some((i, cols[i].union.clone()?))) {
                if let Some(made) = self.by_type(n, x, i, &union, None) {
                    return Ok(made);
                }
            }
        }
        let (e, t) = match &n.ast {
            Ast::Val(v, t) => (E::Lit(v.copy()), *t),
            // (there is no limit on the expressions of a query that name it: one per key, one per column)
            Ast::Str(s) => (E::Lit(V::S(s.clone()).copy()), Ty::Keyword),
            Ast::Star | Ast::Options(_) => {
                return Err(self.err(n, "Using wildcards [*] in COUNT is the only supported use"))
            }
            Ast::Col(name) => return self.column(n, name, cols),
            Ast::Not(e) => {
                let (x, t) = self.compile(e, cols)?;
                self.want_bool(n, "", e, t)?;
                (E::Not(Box::new(x), Src::of(n)), Ty::Boolean)
            }
            Ast::IsNull(e, neg) => (E::IsNull(Box::new(self.compile(e, cols)?.0), *neg), Ty::Boolean),
            Ast::Neg(e) => {
                let (x, t) = self.compile(e, cols)?;
                if !(t.numeric() || t.span() || t == Ty::Null) {
                    return Err(self.type_err(n, "", e, t, "numeric, date_period or time_duration"));
                }
                self.length(n, E::Neg(Box::new(x), t, Src::of(n)), t)?
            }
            Ast::Cast(e, to) => self.cast(n, e, to, cols)?,
            Ast::Bin("or", ..) => self.either(n, cols)?,
            Ast::Bin(op, l, r) => {
                let (a, b) = (self.compile(l, cols)?, self.compile(r, cols)?);
                self.binary(n, op, (a.0, a.1, &**l), (b.0, b.1, &**r))?
            }
            Ast::In(e, all) => self.within(n, e, all, cols)?,
            Ast::Like(e, patterns, regex) => self.like(n, e, patterns, *regex, cols)?,
            Ast::Call(name, args) => self.called(n, name, args, cols)?,
        };
        Ok((self.fold(e), t))
    }

    /// What is known before any row is: the value of constants, and conditions one side decides.
    fn fold(&self, e: E) -> E {
        folded(e)
    }

    fn column(&self, n: &Node, name: &str, cols: &[Col]) -> EsResult<(E, Ty)> {
        if let Place::Aggregates(made) = self.place {
            if let Some(k) = made.keys.iter().position(|(_, key, ..)| key == name) {
                return Ok((E::Col(KEYS + k), made.keys[k].2));
            }
            if made.cols.iter().any(|c| c.name == name) {
                return Err(match made.keys.iter().find(|k| mentions(k.0, name)) {
                    Some((key, ..)) => self.err(
                        n,
                        format!(
                            "column [{name}] cannot be used as an aggregate once declared in the STATS BY grouping key [{}]",
                            self.text(key)
                        ),
                    ),
                    None => self.err(
                        n,
                        format!("column [{name}] must appear in the STATS BY clause or be used in an aggregate function"),
                    ),
                });
            }
        }
        if let Place::Argument(_, made) = self.place {
            if let Some(k) = made.keys.iter().find(|k| k.1 == name) {
                crate::memgov::made(held(&k.3), "esql");
                return Ok((k.3.clone(), k.2));
            }
        }
        let Some(i) = cols.iter().rposition(|c| c.name == name) else {
            return Err(self.err(n, unknown_column(name, cols)));
        };
        // (a column that is a constant is that constant)
        if let Some(v) = &cols[i].fixed {
            return Ok((E::Lit(v.copy()), cols[i].ty));
        }
        if cols[i].ty == Ty::Unsupported {
            return Err(match cols[i].lacks(self.missing) {
                Some(Lacks::Here(t)) => not_read(name, t),
                lacks => {
                    let why = lacks.and_then(|l| l.told(name));
                    self.err(
                        n,
                        why.unwrap_or_else(|| format!("Cannot use field [{name}] with unsupported type")),
                    )
                }
            });
        }
        if let Some(union) = &cols[i].union {
            // (dates of two kinds are one, converted where they are read)
            let whole = Node {
                ast: Ast::Call("to_date_nanos".into(), vec![n.clone()]),
                at: self.from.at as usize,
                end: self.from.end as usize,
            };
            if let Some(e) = self.by_type(&whole, n, i, union, Some(Ty::DateNanos)) {
                return Ok(e);
            }
        }
        Ok((E::Col(i), cols[i].ty))
    }

    /// A conversion of a field that is not the same type in every index, made for each type; `None` when one of them
    /// cannot be converted. `stays`: values of this type are left as they are.
    fn by_type(&self, n: &Node, field: &Node, at: usize, types: &[Ty], stays: Option<Ty>) -> Option<(E, Ty)> {
        let Ast::Col(name) = &field.ast else {
            return None;
        };
        let mut each = Vec::with_capacity(types.len());
        let mut ty = Ty::Null;
        for t in types {
            let (e, to) = match stays == Some(*t) {
                true => (E::Col(0), *t),
                false => self.compile(n, &[Col::new(name.as_str(), *t)]).ok()?,
            };
            if !each.is_empty() && to != ty {
                return None;
            }
            ty = to;
            each.push((*t, e));
        }
        Some((E::ByType(Box::new(E::Col(at)), Arc::new(each)), ty))
    }

    /// A constant text as a value of the type `to`; what is no constant text stays as it is.
    fn cast_text(&self, a: &mut fun::Arg, to: Ty) -> EsResult<()> {
        let s = match (&a.0, &a.2.ast) {
            // (it is one already: what is kept of an address or a version is no text of it)
            _ if a.1 != Ty::Null && !a.1.string() => return Ok(()),
            (E::Lit(V::S(s)), Ast::Str(_) | Ast::Val(V::S(_), Ty::Keyword)) => s.clone(),
            _ => return Ok(()),
        };
        let number = || fun::java_f64(&s).ok_or_else(|| format!("Cannot parse number [{s}]"));
        let (v, t) = match to {
            Ty::Datetime => (with_zone(|z| time::millis(&s, z)).map(V::I), to),
            Ty::DateNanos => (with_zone(|z| time::nanos(&s, z)).map(V::I), to),
            Ty::Ip => (ip_of(&s).map(V::S), to),
            Ty::Version => (Ok(V::S(crate::version::key(&s))), to),
            Ty::Boolean => (Ok(V::B(s.eq_ignore_ascii_case("true"))), to),
            Ty::Double => (number().map(V::D), to),
            Ty::Long | Ty::Integer => (
                whole_of(&s, to)
                    .ok_or_else(|| format!("Cannot parse number [{s}]"))
                    .map(V::I),
                to,
            ),
            Ty::GeoPoint | Ty::GeoShape => (
                match read_wkt(&s) {
                    Ok(Shape::Point(lat, lon)) if to == Ty::GeoPoint => Ok(V::P(lat, lon)),
                    Ok(shape) if to == Ty::GeoShape => Ok(V::Shape(shape.into())),
                    Ok(_) => {
                        return Err(unsupported(
                            "a [geo_point] that is another shape is not supported by this server",
                        ))
                    }
                    Err(why) => Err(why),
                },
                to,
            ),
            // (what is no span stays a text, which is told of as one)
            Ty::DatePeriod | Ty::TimeDuration => match time::span_text(&s) {
                Ok(Some((v, t))) => (Ok(v), t),
                _ => return Ok(()),
            },
            _ => return Ok(()),
        };
        match v {
            Ok(v) => {
                (a.0, a.1) = (E::Lit(v), t);
                Ok(())
            }
            Err(why) => Err(self.err(
                a.2,
                format!(
                    "Cannot convert string [{s}] to [{}], error [{why}]",
                    to.name().to_uppercase()
                ),
            )),
        }
    }

    fn binary<'n>(&self, n: &Node, op: &'static str, mut l: fun::Arg<'n>, mut r: fun::Arg<'n>) -> EsResult<(E, Ty)> {
        let at = Src::of(n);
        if matches!(op, "and" | "or") {
            self.want_bool(n, "first ", l.2, l.1)?;
            self.want_bool(n, "second ", r.2, r.1)?;
            let (a, b) = (Box::new(l.0), Box::new(r.0));
            let e = if op == "and" { E::And(a, b) } else { E::Or(a, b) };
            return Ok((e, Ty::Boolean));
        }
        let sum = matches!(op, "+" | "-");
        let (lt, rt) = (l.1, r.1);
        for (x, other) in [(&mut l, rt), (&mut r, lt)] {
            match other {
                Ty::Boolean if !matches!(op, "==" | "!=") => {}
                Ty::DatePeriod | Ty::TimeDuration if sum => self.cast_text(x, Ty::Datetime)?,
                Ty::Datetime | Ty::DateNanos | Ty::Ip | Ty::Version | Ty::Boolean => self.cast_text(x, other)?,
                _ => {}
            }
        }
        if matches!(op, "==" | "!=" | "<" | "<=" | ">" | ">=") {
            return Ok((self.compared(n, op, l, r)?, Ty::Boolean));
        }
        let (ta, tb) = (l.1, r.1);
        let wanted = match op {
            "+" | "-" => "date_nanos, datetime, numeric or dense_vector",
            "%" => "numeric",
            _ => "numeric or dense_vector",
        };
        let fits = |t: Ty| t == Ty::Null || t.number() || sum && (t.instant() || t.span());
        for (which, a) in [("first ", &l), ("second ", &r)] {
            if !fits(a.1) {
                return Err(self.type_err(n, which, a.2, a.1, wanted));
            }
        }
        let incompatible = || {
            self.err(
                n,
                format!(
                    "[{op}] has arguments with incompatible types [{}] and [{}]",
                    ta.name(),
                    tb.name()
                ),
            )
        };
        if ta.span() || tb.span() || ta.instant() || tb.instant() {
            let sign = if op == "+" { 1 } else { -1 };
            return Ok(match (ta, tb) {
                (a, b) if a.span() && a == b => self.length(n, E::Arith(op, Box::new(l.0), Box::new(r.0), a, at), a)?,
                (a, b) if a.instant() && b.span() => (E::Shift(Box::new(l.0), Box::new(r.0), sign, a, at), a),
                (a, b) if a.span() && b.instant() && sign > 0 => {
                    (E::Shift(Box::new(r.0), Box::new(l.0), sign, b, at), b)
                }
                // (nanoseconds are not looked at there: the span is taken from the date)
                (a, Ty::DateNanos) if a.span() && sign < 0 => {
                    (E::Shift(Box::new(r.0), Box::new(l.0), sign, Ty::DateNanos, at), Ty::DateNanos)
                }
                (a, b) if (a.span() && (b.instant() || b == Ty::Null) || a == Ty::Null && b == Ty::Datetime) && sign < 0 => {
                    return Err(self.err(
                        n,
                        format!(
                            "[-] arguments are in unsupported order: cannot subtract a [{}] value [{}] from a [{}] amount [{}]",
                            b.name().to_uppercase(),
                            self.text(r.2),
                            a.name().to_uppercase(),
                            self.text(l.2)
                        ),
                    ))
                }
                (a, Ty::Null) | (Ty::Null, a) => (E::Lit(V::Null), a),
                _ => return Err(incompatible()),
            });
        }
        let t = match (ta, tb) {
            (Ty::Null, Ty::Null) => Ty::Null,
            (Ty::Null, t) | (t, Ty::Null) => t,
            (Ty::UnsignedLong, Ty::UnsignedLong) => Ty::UnsignedLong,
            (Ty::UnsignedLong, _) | (_, Ty::UnsignedLong) => return Err(incompatible()),
            (a, b) => fun::wider(a, b),
        };
        Ok((E::Arith(op, Box::new(l.0), Box::new(r.0), t, at), t))
    }

    /// The value of an expression whose type is a span: always a constant, and one that cannot be is an error.
    fn length(&self, n: &Node, e: E, t: Ty) -> EsResult<(E, Ty)> {
        if !t.span() || !e.parts().iter().all(|e| matches!(e, E::Lit(_))) {
            return Ok((e, t));
        }
        let mut w = Warnings::default();
        let v = eval(&e, &[], &mut w);
        if w.none() {
            return Ok((E::Lit(v), t));
        }
        let why = match t {
            Ty::DatePeriod => "integer overflow",
            _ => "long overflow",
        };
        Err(EsError::new(
            400,
            "verification_exception",
            format!("arithmetic exception in expression [{}]: [{why}]", self.text(n)),
        ))
    }

    /// Conditions joined by `OR`. Those that ask whether one expression is one of some constants become one condition,
    /// as Elasticsearch joins them, which says what is wrong with a value once, and of the expression.
    fn either(&self, n: &Node, cols: &[Col]) -> EsResult<(E, Ty)> {
        let mut chain = vec![];
        let mut first = n;
        while let Ast::Bin("or", l, r) = &first.ast {
            chain.push((first, &**r));
            first = &**l;
        }
        let compiled = |a: &Node| self.compile(a, cols);
        let (e, t) = compiled(first)?;
        let mut all = vec![(e, first)];
        let mut left = (first, t);
        for (or, r) in chain.into_iter().rev() {
            self.want_bool(or, "first ", left.0, left.1)?;
            let (e, t) = compiled(r)?;
            self.want_bool(or, "second ", r, t)?;
            all.push((e, r));
            left = (or, Ty::Boolean);
        }
        // what is asked of which expression, and with which constants
        let asked = |e: &E, at: &'_ Node| -> Option<(E, Node, Vec<E>, bool)> {
            let plain = |e: &E| matches!(e, E::Lit(v) if !matches!(v, V::Null | V::M(_)));
            match (e, &at.ast) {
                (E::Cmp("==", x, y, _), Ast::Bin(_, l, r)) if plain(y) && !plain(x) => {
                    let _ = r;
                    Some(((**x).clone(), (**l).clone(), vec![(**y).clone()], false))
                }
                (E::Cmp("==", x, y, _), Ast::Bin(_, _, r)) if plain(x) && !plain(y) => {
                    Some(((**y).clone(), (**r).clone(), vec![(**x).clone()], false))
                }
                (E::Cmp("==", x, y, _), Ast::In(l, _)) if plain(y) => {
                    Some(((**x).clone(), (**l).clone(), vec![(**y).clone()], false))
                }
                (E::In(x, of, _), Ast::In(l, _)) if of.iter().all(plain) => {
                    Some(((**x).clone(), (**l).clone(), of.clone(), false))
                }
                (E::Call(c, args), Ast::Call(_, of)) if c.matches_networks() && args[1..].iter().all(plain) => {
                    Some((args[0].clone(), of[0].clone(), args[1..].to_vec(), true))
                }
                _ => None,
            }
        };
        let lit_key = |e: &E| match e {
            E::Lit(v) => Some(group_key(v)),
            _ => None,
        };
        let mut joined: Vec<(E, Node, Vec<E>, bool, usize)> = vec![];
        // the constants of each
        let mut had_there: Vec<std::collections::HashSet<String>> = vec![];
        let mut out: Vec<Option<E>> = Vec::with_capacity(all.len());
        for (i, (e, at)) in all.into_iter().enumerate() {
            let Some((x, of, with, nets)) = asked(&e, at) else {
                out.push(Some(e));
                continue;
            };
            crate::util::paced(joined.len());
            // (what is compared as nanoseconds here may be a date there)
            let had = joined.iter().position(|j| same(&j.1, &of) && alike(&j.0, &x));
            let Some((j, keys)) = had.map(|k| (&mut joined[k], &mut had_there[k])) else {
                had_there.push(with.iter().filter_map(lit_key).collect());
                joined.push((x, of, with, nets, i));
                out.push(Some(e));
                continue;
            };
            let mut more = false;
            for v in with {
                if lit_key(&v).is_some_and(|k| keys.insert(k)) {
                    j.2.push(v);
                    more = true;
                }
            }
            if nets != j.3 || more {
                j.3 |= nets;
                out[j.4] = None;
            }
            out.push(Some(E::Lit(V::B(false))));
        }
        for (x, of, with, nets, i) in joined {
            if out[i].is_some() {
                continue;
            }
            out[i] = Some(if nets {
                let words = with.iter().map(|e| match e {
                    E::Lit(V::S(s)) => match crate::ip::key_addr(s) {
                        Some(_) => crate::ip::key_text(s),
                        None => s.clone(),
                    },
                    _ => String::new(),
                });
                self.in_networks(&of, x, words.collect())
            } else {
                E::In(Box::new(x), with, Src::of(&of))
            });
        }
        let mut out = out.into_iter().flatten();
        let first = out.next().unwrap_or(E::Lit(V::Null));
        let e = out.fold(first, |a, b| folded(E::Or(Box::new(a), Box::new(b))));
        Ok((e, Ty::Boolean))
    }

    fn compared(&self, n: &Node, op: &'static str, l: fun::Arg, r: fun::Arg) -> EsResult<E> {
        let (ta, tb) = (l.1, r.1);
        let equal = matches!(op, "==" | "!=");
        let wanted = if equal { COMPARED } else { ORDERED };
        for (which, (_, t, a)) in [("first ", &l), ("second ", &r)] {
            let fits = t.number()
                || t.string()
                || t.instant()
                || matches!(t, Ty::Null | Ty::Ip | Ty::Version)
                || equal && (t.spatial() || t.grid() || matches!(t, Ty::Boolean | Ty::DateRange | Ty::Flattened));
            if !fits {
                return Err(self.type_err(n, which, a, *t, wanted));
            }
        }
        if (ta == Ty::UnsignedLong || tb == Ty::UnsignedLong) && ta != tb && ta != Ty::Null && tb != Ty::Null {
            return Err(self.err(
                n,
                format!(
                    "first argument of [{}] is [{}] and second is [{}]. [unsigned_long] can only be operated on together with another [unsigned_long]",
                    self.text(n),
                    ta.name(),
                    tb.name()
                ),
            ));
        }
        let alike = ta == Ty::Null
            || tb == Ty::Null
            || ta == tb
            || ta.numeric() && tb.numeric()
            || ta.string() && tb.string()
            || ta.instant() && tb.instant();
        if !alike {
            let kind = if ta.numeric() { "numeric" } else { ta.name() };
            return Err(self.err(
                n,
                format!(
                    "first argument of [{}] is [{kind}] so second argument must also be [{kind}] but was [{}]",
                    self.text(n),
                    tb.name()
                ),
            ));
        }
        let mixed = ta.instant() && tb.instant() && ta != tb;
        let side = |a: fun::Arg| {
            Box::new(match a.1 {
                Ty::Datetime if mixed => folded(E::Arith(
                    "ns",
                    Box::new(a.0),
                    Box::new(E::Lit(V::I(0))),
                    Ty::DateNanos,
                    Src::of(n),
                )),
                _ => a.0,
            })
        };
        Ok(E::Cmp(op, side(l), side(r), Src::of(n)))
    }

    fn within(&self, n: &Node, e: &Node, all: &[Node], cols: &[Col]) -> EsResult<(E, Ty)> {
        let (x, t) = self.compile(e, cols)?;
        let mut args = Vec::with_capacity(all.len());
        for a in all {
            let (y, u) = self.compile(a, cols)?;
            let mut arg = (y, u, a);
            if matches!(t, Ty::Datetime | Ty::DateNanos | Ty::Ip | Ty::Version | Ty::Boolean) {
                self.cast_text(&mut arg, t)?;
            }
            args.push(arg);
        }
        if args.len() == 1 {
            if let Some(one) = args.pop() {
                return self.binary(n, "==", (x, t, e), one);
            }
        }
        if args.iter().all(|a| a.1 == Ty::Null) {
            return Ok((E::Lit(V::Null), Ty::Boolean));
        }
        // (all of them of the other kind of dates)
        let other = |u: Ty| u == Ty::Null || u.instant() && u != t;
        let mixed = t.instant() && args.iter().all(|a| other(a.1));
        // (with a `null` beside them Elasticsearch finds none of the other kind)
        if mixed && args.iter().any(|a| a.1 == Ty::Null) {
            return Ok((E::Lit(V::Null), Ty::Boolean));
        }
        let (x, t) = match mixed {
            true => {
                let ns = |e: E, of: Ty| match of {
                    Ty::Datetime => folded(E::Arith(
                        "ns",
                        Box::new(e),
                        Box::new(E::Lit(V::I(0))),
                        Ty::DateNanos,
                        Src::of(n),
                    )),
                    _ => e,
                };
                for a in &mut args {
                    a.0 = ns(std::mem::replace(&mut a.0, E::Lit(V::Null)), a.1);
                    if a.1 != Ty::Null {
                        a.1 = Ty::DateNanos;
                    }
                }
                (ns(x, t), Ty::DateNanos)
            }
            false => (x, t),
        };
        for (i, (_, u, a)) in args.iter().enumerate() {
            let alike =
                t == Ty::Null || *u == Ty::Null || t == *u || t.numeric() && u.numeric() || t.string() && u.string();
            if !alike {
                let ending = match i + 1 {
                    1 => "st",
                    2 => "nd",
                    3 => "rd",
                    _ => "th",
                };
                let which = format!("{}{ending} ", i + 1);
                return Err(self.type_err(n, &which, a, *u, t.name()));
            }
        }
        let all = args.into_iter().map(|a| a.0).collect();
        Ok((E::In(Box::new(x), all, Src::of(n)), Ty::Boolean))
    }

    fn like(&self, n: &Node, e: &Node, patterns: &[String], regex: bool, cols: &[Col]) -> EsResult<(E, Ty)> {
        let (x, t) = self.compile(e, cols)?;
        if !(t.string() || t == Ty::Null) {
            return Err(self.type_err(n, "", e, t, "string"));
        }
        // (a pattern every text matches asks whether there is one)
        let all = |p: &String| match regex {
            true => p == ".*",
            false => !p.is_empty() && p.bytes().all(|b| b == b'*'),
        };
        if patterns.iter().any(all) {
            return Ok((E::IsNull(Box::new(x), true), Ty::Boolean));
        }
        let made: EsResult<Vec<_>> = patterns
            .iter()
            .map(|p| match regex {
                true => crate::multiterm::TermMatcher::regexp(p, false),
                false => Ok(crate::multiterm::TermMatcher::wildcard(p, false)),
            })
            .collect();
        Ok((E::Like(Box::new(x), Arc::new(made?), Src::of(n)), Ty::Boolean))
    }

    fn cast(&self, n: &Node, e: &Node, to: &str, cols: &[Col]) -> EsResult<(E, Ty)> {
        let lower = to.to_ascii_lowercase();
        if let (Ast::Str(s) | Ast::Val(V::S(s), _), "date_period" | "time_duration") = (&e.ast, lower.as_str()) {
            let (of, units) = match lower.as_str() {
                "date_period" => (
                    Ty::DatePeriod,
                    "DAY, DAYS, D, WEEK, WEEKS, W, MONTH, MONTHS, MO, QUARTER, QUARTERS, Q, YEAR, YEARS, YR, Y",
                ),
                _ => (
                    Ty::TimeDuration,
                    "MILLISECOND, MILLISECONDS, MS, SECOND, SECONDS, SEC, S, MINUTE, MINUTES, MIN, M, HOUR, HOURS, H",
                ),
            };
            if !matches!(time::span_text(s), Ok(Some((_, t))) if t == of) {
                return Err(EsError::illegal(format!(
                    "Invalid interval value in [{}], expected integer followed by one of [{units}] but got [{s}]",
                    self.text(n)
                )));
            }
        }
        let name = match lower.as_str() {
            "string" | "keyword" => "to_string",
            "geo_point" => "to_geopoint",
            "geo_shape" => "to_geoshape",
            "double" => "to_double",
            "long" => "to_long",
            "integer" | "int" => "to_integer",
            "boolean" | "bool" => "to_boolean",
            "datetime" | "date" => "to_datetime",
            "date_nanos" => "to_date_nanos",
            "ip" => "to_ip",
            "version" => "to_version",
            "unsigned_long" => "to_unsigned_long",
            "date_period" => "to_dateperiod",
            "time_duration" => "to_timeduration",
            "date_range" => "to_date_range",
            "geohash" => "to_geohash",
            "geotile" => "to_geotile",
            "geohex" => "to_geohex",
            "cartesian_point"
            | "cartesian_shape"
            | "dense_vector"
            | "aggregate_metric_double"
            | "tdigest"
            | "exponential_histogram" => {
                return Err(unsupported(format!(
                    "cast to [{lower}] is not supported by this server"
                )))
            }
            "byte" | "short" | "float" | "half_float" | "scaled_float" | "text" | "object" | "unsupported" | "null"
            | "_source" => {
                let shown = lower.trim_start_matches('_').to_uppercase();
                return Err(parsing(
                    self.src,
                    n.at,
                    format!("Unsupported conversion to type [{shown}]"),
                ));
            }
            _ => return Err(parsing(self.src, n.at, format!("Unknown data type named [{to}]"))),
        };
        let (x, t) = self.compile(e, cols)?;
        self.applied(n, name, vec![(x, t, e)])
    }

    fn called(&self, n: &Node, name: &str, args: &[Node], cols: &[Col]) -> EsResult<(E, Ty)> {
        let lower = name.to_ascii_lowercase();
        if is_aggregate(&lower) {
            let shown = self.text(n);
            return match self.place {
                Place::Row => Err(self.err(
                    n,
                    format!("aggregate function [{shown}] not allowed outside STATS command"),
                )),
                Place::Key => Err(self.err(n, format!("cannot use an aggregate [{shown}] for grouping"))),
                Place::Argument(of, _) => Err(self.err(
                    n,
                    format!(
                        "nested aggregations [{shown}] not allowed inside other aggregations [{}]",
                        self.text(of)
                    ),
                )),
                Place::Aggregates(made) => self.aggregated(n, &lower, args, made),
            };
        }
        if matches!(lower.as_str(), "bucket" | "bin" | "tbucket") && !matches!(self.place, Place::Key) {
            return Err(self.err(
                n,
                match self.place {
                    Place::Aggregates(_) | Place::Argument(..) => format!(
                        "can only use grouping function [{}] as part of the BY clause",
                        self.text(n)
                    ),
                    _ => format!(
                        "cannot use grouping function [{}] outside of a STATS or LIMIT BY command",
                        self.text(n)
                    ),
                },
            ));
        }
        if lower == "sparkline" {
            // (its arguments are not those of a function)
            return Err(function_error(self.src, n.at, name));
        }
        if search::knows(&lower) {
            return self.sought(n, &lower, args, cols);
        }
        let mut typed = Vec::with_capacity(args.len() + 1);
        if lower == "tbucket" {
            let Some(i) = cols.iter().rposition(|c| c.name == "@timestamp") else {
                return Err(self.err(n, format!("[{}] requires the [@timestamp] field, which was either not present in the source index, or has been dropped or renamed", self.text(n))));
            };
            self.arity(n, "tbucket", args.len(), (1, 3))?;
            // (of mixed dates the column is what they are read as)
            let at = Node {
                ast: Ast::Col(cols[i].name.clone()),
                ..n.clone()
            };
            let (e, ty) = self.compile(&at, cols)?;
            typed.push((e, ty, n));
        }
        for a in args {
            match a.ast {
                Ast::Options(_) => typed.push((E::Lit(V::Null), Ty::Unsupported, a)),
                _ => {
                    let (x, t) = self.compile(a, cols)?;
                    typed.push((x, t, a));
                }
            }
        }
        match lower.as_str() {
            "tbucket" => self.applied(n, "bucket", typed),
            _ if !es_knows(name) => Err(function_error(self.src, n.at, name)),
            lower => self.applied(n, lower, typed),
        }
    }

    /// An aggregate in a column of `STATS`: the place its result will have.
    fn aggregated(&self, n: &Node, name: &str, args: &[Node], made: &Made<'_>) -> EsResult<(E, Ty)> {
        let inner = self.at(Place::Argument(n, made));
        let mut typed = Vec::with_capacity(args.len());
        // (a star is no argument)
        let star = name == "count" && matches!(args, [Node { ast: Ast::Star, .. }]);
        for a in args.iter().filter(|_| !star) {
            let (x, t) = inner.compile(a, made.cols)?;
            typed.push((x, t, a));
        }
        let mut agg = self.aggregate(n, name, typed, made.cols)?;
        // (every aggregate has a copy of it)
        let filter = made.filter.borrow();
        crate::memgov::made(filter.as_ref().map_or(0, held), "esql");
        agg.filter = filter.clone();
        let mut all = made.aggs.borrow_mut();
        crate::memgov::made(
            std::mem::size_of::<Agg>() + agg.args.iter().map(held).sum::<usize>(),
            "esql",
        );
        let ty = agg.ty;
        all.push(agg);
        Ok((E::Col(all.len() - 1), ty))
    }

    /// A function by its name, of arguments that have been compiled.
    fn applied(&self, n: &Node, name: &str, args: Vec<fun::Arg>) -> EsResult<(E, Ty)> {
        match name {
            "to_geopoint" | "to_geoshape" | "to_string" | "to_str" | "to_geohash" | "to_geotile" | "to_geohex" => {
                self.converted(n, name, args)
            }
            _ if name.starts_with("st_") => self.spatial(n, name, args),
            _ => self.function(n, name, args),
        }
    }

    fn want_bool(&self, n: &Node, which: &str, arg: &Node, t: Ty) -> EsResult<()> {
        match t {
            Ty::Boolean | Ty::Null => Ok(()),
            t => Err(self.type_err(n, which, arg, t, "boolean")),
        }
    }

    /// Whether a function `name` can have this many arguments.
    fn arity(&self, n: &Node, name: &str, has: usize, (min, max): (usize, usize)) -> EsResult<()> {
        if (min..=max).contains(&has) {
            return Ok(());
        }
        let expected = match (min, max) {
            (0, 0) => "no arguments",
            (1, 1) => "exactly one argument",
            (2, 2) => "exactly two arguments",
            (3, 3) => "exactly three arguments",
            (1, 2) => "one or two arguments",
            (1, 3) => "one, two or three arguments",
            (2, 3) => "two or three arguments",
            (2, 4) => "minimum two, maximum four arguments",
            (1, _) => "at least one argument",
            _ => "at least two arguments",
        };
        Err(parsing(
            self.src,
            n.at,
            format!("error building [{name}]: expects {expected}"),
        ))
    }

    fn type_err(&self, n: &Node, which: &str, arg: &Node, t: Ty, wanted: &str) -> EsError {
        self.err(
            n,
            format!(
                "{which}argument of [{}] must be [{wanted}], found value [{}] type [{}]",
                self.text(n),
                self.text(arg),
                t.name()
            ),
        )
    }

    /// `TO_GEOPOINT` and its like, and `TO_STRING`.
    fn converted(&self, n: &Node, name: &str, mut args: Vec<fun::Arg>) -> EsResult<(E, Ty)> {
        self.arity(n, if name == "to_str" { "to_string" } else { name }, args.len(), (1, 1))?;
        let Some((x, t, a)) = args.pop() else {
            return Err(self.err(n, "missing argument"));
        };
        let text = t.string() || t == Ty::Null;
        let (f, ty, fits, wanted) = match name {
            "to_geopoint" => (Fun::ToGeopoint, Ty::GeoPoint, t == Ty::GeoPoint, "geo_point or string"),
            "to_geoshape" => (
                Fun::ToGeoshape(t),
                Ty::GeoShape,
                t.spatial() || t.grid(),
                "geo_point or geo_shape or geohash or geohex or geotile or string",
            ),
            "to_geohash" => (
                Fun::ToGeohash,
                Ty::Geohash,
                matches!(t, Ty::Geohash | Ty::Long),
                "geohash or long or string",
            ),
            "to_geotile" => (
                Fun::ToGeotile,
                Ty::Geotile,
                matches!(t, Ty::Geotile | Ty::Long),
                "geotile or long or string",
            ),
            "to_geohex" => (
                Fun::ToGeohex,
                Ty::Geohex,
                matches!(t, Ty::Geohex | Ty::Long),
                "geohex or long or string",
            ),
            _ => (
                Fun::ToString(t),
                Ty::Keyword,
                !(t.span() || matches!(t, Ty::Source | Ty::Unsupported)),
                "aggregate_metric_double or boolean or cartesian_point or cartesian_shape or counter_double or counter_integer or counter_long or date_nanos or date_range or datetime or dense_vector or exponential_histogram or flattened or geo_point or geo_shape or geohash or geohex or geotile or histogram or ip or numeric or string or version",
            ),
        };
        if !(fits || text) {
            return Err(self.type_err(n, "", a, t, wanted));
        }
        if t == ty {
            return Ok((x, ty));
        }
        Ok((E::Fun(f, vec![x], Src::of(n)), ty))
    }

    fn spatial(&self, n: &Node, name: &str, mut args: Vec<fun::Arg>) -> EsResult<(E, Ty)> {
        const GEOMETRY: &str = "geo_point, cartesian_point, geo_shape or cartesian_shape";
        const WITH_GRIDS: &str = "geo_point, cartesian_point, geo_shape, cartesian_shape, geohash, geotile or geohex";
        const GEO: &str = "geo_point or geo_shape";
        let arity = match name {
            "st_distance" | "st_intersects" | "st_disjoint" | "st_within" | "st_contains" | "st_simplify" => (2, 2),
            "st_geohash" | "st_geotile" | "st_geohex" => (2, 3),
            "st_x" | "st_y" | "st_envelope" | "st_xmin" | "st_xmax" | "st_ymin" | "st_ymax" | "st_npoints"
            | "st_dimension" | "st_geometrytype" | "st_isempty" => (1, 1),
            _ => return Err(function_error(self.src, n.at, name)),
        };
        self.arity(n, name, args.len(), arity)?;
        // (a constant text is a point where a point or a shape may stand, but not where two are compared)
        for (i, a) in args.iter_mut().enumerate() {
            let to = match (name, i) {
                ("st_geohash" | "st_geotile" | "st_geohex", 1) => Ty::Integer,
                ("st_geohash" | "st_geotile" | "st_geohex", 2) => Ty::GeoShape,
                ("st_simplify", 1) => Ty::Double,
                ("st_distance" | "st_intersects" | "st_disjoint" | "st_within" | "st_contains", _) => continue,
                _ => Ty::GeoPoint,
            };
            self.cast_text(a, to)?;
        }
        let point = |t: Ty| matches!(t, Ty::GeoPoint | Ty::Null);
        let shape = |t: Ty| t.spatial() || t == Ty::Null;
        let check = |i: usize, which: &str, ok: bool, wanted: &str| match ok {
            true => Ok(()),
            false => Err(self.type_err(n, which, args[i].2, args[i].1, wanted)),
        };
        let (f, ty) = match name {
            "st_distance" => {
                let wanted = |other: Ty| match other {
                    Ty::GeoPoint => GEO,
                    _ => "geo_point or cartesian_point",
                };
                check(0, "first ", point(args[0].1), wanted(args[1].1))?;
                check(1, "second ", point(args[1].1), wanted(args[0].1))?;
                (Fun::StDistance, Ty::Double)
            }
            "st_intersects" | "st_disjoint" | "st_within" | "st_contains" => {
                let rel = match name {
                    "st_intersects" => Rel::Intersects,
                    "st_disjoint" => Rel::Disjoint,
                    "st_within" => Rel::Within,
                    _ => Rel::Contains,
                };
                let grids = matches!(rel, Rel::Intersects | Rel::Disjoint);
                let any = if grids { WITH_GRIDS } else { GEOMETRY };
                let (l, r) = (args[0].1, args[1].1);
                let wanted = |other: Ty| match other {
                    t if t.spatial() => GEO,
                    t if grids && t.grid() => "geo_point",
                    _ => any,
                };
                let fits = |t: Ty, other: Ty| match other {
                    o if grids && o.grid() => point(t),
                    Ty::GeoShape => shape(t),
                    _ => shape(t) || grids && t.grid(),
                };
                // (a shape and a cell: the shape is told of)
                check(0, "first ", fits(l, if l.grid() { Ty::Null } else { r }), wanted(r))?;
                check(1, "second ", fits(r, l), wanted(l))?;
                let grid = [l, r].into_iter().find(|t| t.grid());
                (Fun::StRel(rel, grid), Ty::Boolean)
            }
            "st_geohash" | "st_geotile" | "st_geohex" => {
                check(0, "first ", point(args[0].1), "geo_point")?;
                check(1, "second ", matches!(args[1].1, Ty::Integer | Ty::Null), "integer")?;
                if args.len() > 2 {
                    check(2, "third ", matches!(args[2].1, Ty::GeoShape | Ty::Null), "geo_shape")?;
                }
                if args[..2].iter().any(|a| a.1 == Ty::Null) {
                    return Ok((
                        E::Lit(V::Null),
                        match name {
                            "st_geohash" => Ty::Geohash,
                            "st_geotile" => Ty::Geotile,
                            _ => Ty::Geohex,
                        },
                    ));
                }
                for (i, what) in [(1, "precision"), (2, "bounds")] {
                    if args
                        .get(i)
                        .is_some_and(|a| !matches!(a.0, E::Lit(_)) && !fun::written_constant(a.2))
                    {
                        return Err(EsError::illegal(format!("{what} must be foldable")));
                    }
                }
                match name {
                    "st_geohash" => (Fun::StGeohash, Ty::Geohash),
                    "st_geotile" => (Fun::StGeotile, Ty::Geotile),
                    _ => (Fun::StGeohex, Ty::Geohex),
                }
            }
            "st_simplify" => {
                check(0, "first ", shape(args[0].1), GEOMETRY)?;
                check(
                    1,
                    "second ",
                    args[1].1.numeric() || args[1].1 == Ty::Null,
                    "double, float, long or integer",
                )?;
                if args.iter().any(|a| a.1 == Ty::Null) {
                    return Ok((E::Lit(V::Null), Ty::Null));
                }
                if !matches!(args[1].0, E::Lit(_)) && !fun::written_constant(args[1].2) {
                    return Err(EsError::illegal("tolerance must be foldable"));
                }
                (Fun::StSimplify, args[0].1)
            }
            "st_x" | "st_y" => {
                check(0, "", point(args[0].1), "geo_point or cartesian_point")?;
                (if name == "st_x" { Fun::StX } else { Fun::StY }, Ty::Double)
            }
            _ => {
                check(0, "", shape(args[0].1), GEOMETRY)?;
                match name {
                    "st_envelope" if args[0].1 == Ty::Null => return Ok((E::Lit(V::Null), Ty::Null)),
                    "st_envelope" => (Fun::StEnvelope, Ty::GeoShape),
                    "st_xmin" => (Fun::StSide(0), Ty::Double),
                    "st_xmax" => (Fun::StSide(1), Ty::Double),
                    "st_ymin" => (Fun::StSide(2), Ty::Double),
                    "st_ymax" => (Fun::StSide(3), Ty::Double),
                    "st_npoints" => (Fun::StPoints, Ty::Integer),
                    "st_dimension" => (Fun::StDimension, Ty::Integer),
                    "st_geometrytype" => (Fun::StType, Ty::Keyword),
                    _ => (Fun::StIsEmpty, Ty::Boolean),
                }
            }
        };
        Ok((E::Fun(f, args.into_iter().map(|a| a.0).collect(), Src::of(n)), ty))
    }
}

/// "Unknown column [x]", with the names it may stand for.
fn unknown_column(name: &str, cols: &[Col]) -> String {
    /// Each of them is compared with the name.
    const COMPARED: usize = 10_000;
    if name.len() > 100 || cols.len() > COMPARED {
        return format!("Unknown column [{name}]");
    }
    let names: Vec<&str> = cols
        .iter()
        .map(|c| c.name.as_str())
        .filter(|n| n.len() <= 200)
        .collect();
    format!("Unknown column [{name}]{}", did_you_mean(&similar(name, &names)))
}

// ---------------------------------------------------------------- evaluation

/// The value of an expression. Every value of a query is made here, and counted here, whichever step asks for it.
fn eval(e: &E, row: &[V], w: &mut Warnings) -> V {
    match e {
        E::Lit(v) => v.copy(),
        E::Col(i) => row[*i].copy(),
        e => {
            let v = eval_in(e, row, w);
            let size = v.heap();
            crate::util::paced(1 + size / 64);
            crate::memgov::made(size, "esql");
            v
        }
    }
}

/// Calls `f` with the value of an expression, which is not copied when it is there already.
fn seen<R>(e: &E, row: &[V], w: &mut Warnings, f: impl FnOnce(&V, &mut Warnings) -> R) -> R {
    match e {
        E::Lit(v) => f(v, w),
        E::Col(i) => f(&row[*i], w),
        e => {
            let v = eval(e, row, w);
            f(&v, w)
        }
    }
}

/// How two single values compare; `None`: they do not.
fn ordered(a: &V, b: &V) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (V::S(p), V::S(q)) => Some(p.cmp(q)),
        (V::B(p), V::B(q)) => Some(p.cmp(q)),
        (V::I(p), V::I(q)) => Some(p.cmp(q)),
        (V::U(p), V::U(q)) => Some(p.cmp(q)),
        (V::Cell(p), V::Cell(q)) => Some(p.cmp(q)),
        (V::R(a, b), V::R(c, d)) => Some((a, b).cmp(&(c, d))),
        (V::P(..), V::P(..)) | (V::Shape(_), V::Shape(_)) => Some(match group_key(a) == group_key(b) {
            true => std::cmp::Ordering::Equal,
            false => std::cmp::Ordering::Less,
        }),
        _ => a.f64()?.partial_cmp(&b.f64()?),
    }
}

fn eval_in(e: &E, row: &[V], w: &mut Warnings) -> V {
    match e {
        E::Lit(_) | E::Col(_) => eval(e, row, w),
        E::ByType(x, each) => match seen(x, row, w, |v, _| v.copy()) {
            V::Of(t, v) => match each.iter().find(|(of, _)| *of == t) {
                Some((_, e)) => eval(e, &[*v], w),
                None => V::Null,
            },
            v => v,
        },
        // (none is left once the plan is made)
        E::Asked(..) => V::Null,
        E::Answer(i, k) => match row.get(*i) {
            Some(V::M(all)) => all.get(*k).map_or(V::Null, V::copy),
            _ => V::Null,
        },
        E::Holds(x, what) => V::B(seen(x, row, w, |v, _| what.is_in(v))),
        E::Total(all, float) => {
            let each = all.iter().map(|e| eval(e, row, w).f64().unwrap_or(0.0));
            let sum: f64 = each.sum();
            V::D(if *float { f64::from(sum as f32) } else { sum })
        }
        E::Quiet(x) => eval(x, row, &mut Warnings::default()),
        E::IsNull(x, neg) => V::B(seen(x, row, w, |v, _| v.is_null()) != *neg),
        E::Not(x, at) => seen(x, row, w, |v, w| match v {
            V::B(b) => V::B(!b),
            V::M(_) => {
                w.failed(*at, fun::many_values());
                V::Null
            }
            _ => V::Null,
        }),
        E::And(a, b) => match (eval(a, row, w), eval(b, row, w)) {
            // (several values decide nothing, whatever the other side is)
            (V::M(_), _) | (_, V::M(_)) => V::Null,
            (V::B(false), _) | (_, V::B(false)) => V::B(false),
            (V::B(true), V::B(true)) => V::B(true),
            _ => V::Null,
        },
        E::Or(a, b) => match (eval(a, row, w), eval(b, row, w)) {
            (V::M(_), _) | (_, V::M(_)) => V::Null,
            (V::B(true), _) | (_, V::B(true)) => V::B(true),
            (V::B(false), V::B(false)) => V::B(false),
            _ => V::Null,
        },
        E::Neg(x, t, at) => {
            let r = match eval(x, row, w) {
                V::I(i) => match i
                    .checked_neg()
                    .filter(|i| *t != Ty::Integer || i32::try_from(*i).is_ok())
                {
                    Some(i) => Ok(V::I(i)),
                    None => Err(fun::arithmetic(overflow(*t))),
                },
                V::U(0) => Ok(V::U(0)),
                V::U(_) => Err(fun::arithmetic("unsigned_long overflow")),
                V::D(d) => Ok(V::D(-d)),
                V::Period(y, m, d) => match (y.checked_neg(), m.checked_neg(), d.checked_neg()) {
                    (Some(y), Some(m), Some(d)) => Ok(V::Period(y, m, d)),
                    _ => Err(fun::arithmetic("integer overflow")),
                },
                V::Span(l) => time::Length::of(-l.ms())
                    .map(V::Span)
                    .ok_or_else(|| fun::arithmetic("long overflow")),
                V::M(_) => Err(fun::many_values()),
                _ => Ok(V::Null),
            };
            told(r, *at, w)
        }
        E::Arith(op, a, b, t, at) => {
            let (x, y) = (eval(a, row, w), eval(b, row, w));
            told(arith(op, &x, &y, *t), *at, w)
        }
        E::Shift(a, b, sign, t, at) => {
            let (x, by) = (eval(a, row, w), eval(b, row, w));
            told(shift(&x, &by, *sign, *t), *at, w)
        }
        E::Cmp(op, a, b, at) => {
            let compare = |x: &V, y: &V, w: &mut Warnings| {
                if x.is_null() || y.is_null() {
                    return V::Null;
                }
                if matches!(x, V::M(_)) || matches!(y, V::M(_)) {
                    w.failed(*at, fun::many_values());
                    return V::Null;
                }
                let Some(ord) = ordered(x, y) else { return V::Null };
                V::B(match *op {
                    "==" => ord.is_eq(),
                    "!=" => ord.is_ne(),
                    "<" => ord.is_lt(),
                    "<=" => ord.is_le(),
                    ">" => ord.is_gt(),
                    _ => ord.is_ge(),
                })
            };
            seen(a, row, w, |x, w| seen(b, row, w, |y, w| compare(x, y, w)))
        }
        E::In(x, all, at) => seen(x, row, w, |x, w| {
            if x.is_null() {
                return V::Null;
            }
            let (mut null, mut many) = (false, matches!(x, V::M(_)));
            for y in all {
                let hit = seen(y, row, w, |y, _| match (x, y) {
                    (_, V::Null) => {
                        null = true;
                        false
                    }
                    (V::M(_), _) | (_, V::M(_)) => {
                        many = true;
                        false
                    }
                    // (a list knows the two zeros apart, which `==` does not)
                    (x, y) if matches!(x, V::D(_)) || matches!(y, V::D(_)) => {
                        x.f64().zip(y.f64()).is_some_and(|(x, y)| x.to_bits() == y.to_bits())
                    }
                    (x, y) => ordered(x, y).is_some_and(|o| o.is_eq()),
                });
                if hit {
                    return V::B(true);
                }
            }
            if many {
                w.failed(*at, fun::many_values());
                return V::Null;
            }
            if null {
                V::Null
            } else {
                V::B(false)
            }
        }),
        E::Like(x, patterns, at) => seen(x, row, w, |v, w| match v {
            V::S(s) => {
                crate::util::paced(1 + s.len() / 64);
                V::B(patterns.iter().any(|p| p.is_match(s)))
            }
            V::M(_) => {
                w.failed(*at, fun::many_values());
                V::Null
            }
            _ => V::Null,
        }),
        E::Case(all, at) => {
            for pair in all.chunks(2) {
                let [when, then] = pair else {
                    return eval(&pair[0], row, w);
                };
                match eval(when, row, w) {
                    V::B(true) => return eval(then, row, w),
                    V::M(_) => w.failed_as(*at, fun::many_values(), "false"),
                    _ => {}
                }
            }
            V::Null
        }
        E::Coalesce(all) => {
            let mut values = all.iter().map(|e| eval(e, row, w));
            values.find(|v| !v.is_null()).unwrap_or(V::Null)
        }
        E::Call(c, args) => {
            let vals: Vec<V> = args.iter().map(|a| eval(a, row, w)).collect();
            // (many functions go through all of a value)
            crate::util::paced(vals.iter().map(V::heap).sum::<usize>() / 64);
            c.run(&vals, w)
        }
        E::Fun(f, args, at) => {
            let vals: Vec<V> = args.iter().map(|a| eval(a, row, w)).collect();
            shaped(*f, &vals, *at, w)
        }
    }
}

fn told(r: fun::R, at: Src, w: &mut Warnings) -> V {
    r.unwrap_or_else(|t| {
        w.failed(at, t);
        V::Null
    })
}

fn overflow(t: Ty) -> &'static str {
    match t {
        Ty::Integer => "integer overflow",
        Ty::UnsignedLong => "unsigned_long overflow",
        _ => "long overflow",
    }
}

fn arith(op: &str, x: &V, y: &V, t: Ty) -> fun::R {
    use fun::arithmetic;
    let zero = || Err(arithmetic("/ by zero"));
    match (x, y) {
        (V::Null, _) | (_, V::Null) => return Ok(V::Null),
        (V::M(_), _) | (_, V::M(_)) => return Err(fun::many_values()),
        // (a date among nanoseconds: what is out of their range stays above or below all of them)
        (x, _) if op == "place" => return Ok(x.f64().map_or(V::Null, |d| V::I(placed_number(d)))),
        (V::I(ms), _) if op == "ns" => return Ok(V::I(ms.saturating_mul(1_000_000))),
        (V::Period(a, b, c), V::Period(d, e, f)) => {
            let of = |x: i32, y: i32| match op {
                "+" => x.checked_add(y),
                _ => x.checked_sub(y),
            };
            return match (of(*a, *d), of(*b, *e), of(*c, *f)) {
                (Some(y), Some(m), Some(d)) => Ok(V::Period(y, m, d)),
                _ => Err(arithmetic("integer overflow")),
            };
        }
        (V::Span(a), V::Span(b)) => {
            let r = if op == "+" { a.ms() + b.ms() } else { a.ms() - b.ms() };
            return time::Length::of(r)
                .map(V::Span)
                .ok_or_else(|| arithmetic("long overflow"));
        }
        (V::U(x), V::U(y)) => {
            let r = match op {
                "+" => x.checked_add(*y),
                "-" => x.checked_sub(*y),
                "*" => x.checked_mul(*y),
                _ if *y == 0 => return zero(),
                "/" => Some(x / y),
                _ => Some(x % y),
            };
            return r.map(V::U).ok_or_else(|| arithmetic(overflow(t)));
        }
        _ => {}
    }
    if t == Ty::Double {
        let (x, y) = (fun::num(x), fun::num(y));
        return fun::finite_number(match op {
            "+" => x + y,
            "-" => x - y,
            "*" => x * y,
            _ if y == 0.0 => return zero(),
            "/" => x / y,
            _ => x % y,
        });
    }
    let (V::I(x), V::I(y)) = (x, y) else {
        return Ok(V::Null);
    };
    let r = match op {
        "+" => x.checked_add(*y),
        "-" => x.checked_sub(*y),
        "*" => x.checked_mul(*y),
        _ if *y == 0 => return zero(),
        "/" => x.checked_div(*y),
        _ => Some(x.wrapping_rem(*y)),
    };
    r.filter(|r| t != Ty::Integer || i32::try_from(*r).is_ok())
        .map(V::I)
        .ok_or_else(|| arithmetic(overflow(t)))
}

/// A date and a span after it (`sign` 1) or before it (-1).
fn shift(x: &V, by: &V, sign: i64, t: Ty) -> fun::R {
    let i = match (x, by) {
        (V::Null, _) | (_, V::Null) => return Ok(V::Null),
        (V::M(_), _) => return Err(fun::many_values()),
        (x, _) => fun::int(x),
    };
    let far = || fun::arithmetic("long overflow");
    match (by, t) {
        (V::Span(l), Ty::DateNanos) => {
            let ns = i128::from(i) + i128::from(sign) * l.ms() * 1_000_000;
            nanos_kept(i64::try_from(ns).map_err(|_| nanos_end())?)
        }
        (V::Span(l), _) => {
            let ms = i128::from(i) + i128::from(sign) * l.ms();
            let day = ms.div_euclid(i128::from(time::DAY));
            // (the days of java.time)
            if !(-365_243_219_162..=365_241_780_471).contains(&day) {
                return Err(fun::out_of_time(format!(
                    "Invalid value for EpochDay (valid values -365243219162 - 365241780471): {day}"
                )));
            }
            i64::try_from(ms).map(V::I).map_err(|_| far())
        }
        (V::Period(y, m, d), _) => {
            let (ms, rest) = fun::instant(x, t);
            let ms = with_zone(|z| time::shifted(ms, (*y, *m, *d), sign, z)).map_err(|year| match year {
                Some(y) => fun::out_of_time(format!(
                    "Invalid value for Year (valid values -999999999 - 999999999): {y}"
                )),
                None => far(),
            })?;
            if t != Ty::DateNanos {
                return Ok(V::I(ms));
            }
            let ns = time::nanos_of(ms).map_err(|_| nanos_end())?;
            nanos_kept(ns.checked_add(rest).ok_or_else(nanos_end)?)
        }
        _ => Ok(V::Null),
    }
}

fn nanos_end() -> fun::Thrown {
    let last = time::NANOS_LAST;
    fun::out_of_time(format!(
        "Date nanos out of range.  Must be between 1970-01-01T00:00:00Z and {last}"
    ))
}

fn nanos_kept(ns: i64) -> fun::R {
    match ns {
        0.. => Ok(V::I(ns)),
        _ => Err(fun::illegal(
            "Nanosecond dates before 1970-01-01T00:00:00.000Z are not supported.",
        )),
    }
}

/// The points and shapes of an argument.
fn shapes(v: &V) -> Vec<Seen<'_>> {
    v.each().iter().filter_map(Seen::of).collect()
}

/// A function on shapes, with its arguments.
fn shaped(f: Fun, a: &[V], at: Src, w: &mut Warnings) -> V {
    if a.first().is_some_and(V::is_null) {
        return V::Null;
    }
    if let V::M(all) = &a[0] {
        // (these look at all of the values together)
        let whole = matches!(
            f,
            Fun::StDistance
                | Fun::StRel(..)
                | Fun::StEnvelope
                | Fun::StSide(_)
                | Fun::StPoints
                | Fun::StDimension
                | Fun::StIsEmpty
        );
        if matches!(f, Fun::StSimplify | Fun::StType) {
            crate::memgov::raise(unsupported("[st_simplify] and [st_geometrytype] of several shapes"));
        }
        if !whole {
            let mut args = a.to_vec();
            let each = all.iter().map(|v| {
                args[0] = v.clone();
                shaped(f, &args, at, w)
            });
            return V::many(each.filter(|v| !v.is_null()).collect());
        }
    }
    told(shaped_one(f, a), at, w)
}

/// (min_lat, max_lat, min_lon, max_lon) of all of the shapes, as doc values hold them.
fn around(v: &V) -> Option<(f64, f64, f64, f64)> {
    let mut all = crate::geo::Extent::default();
    for v in v.each() {
        add_extent(&mut all, v);
    }
    all.sides()
}

/// Adds a point or a shape to what is around all of them; `false`: it is none.
fn add_extent(all: &mut crate::geo::Extent, v: &V) -> bool {
    match v {
        V::P(lat, lon) => {
            let (lat, lon) = quantized(*lat, *lon);
            all.add(lat, lon);
        }
        V::Shape(s) => match **s {
            Shape::Point(lat, lon) => all.add(lat, lon),
            Shape::BBox(minx, maxx, maxy, miny) => {
                all.add(miny, minx);
                all.add(maxy, maxx);
            }
            Shape::Polys(ref p) => p.iter().flatten().flatten().for_each(|&(lon, lat)| all.add(lat, lon)),
        },
        _ => return false,
    }
    true
}

/// A box with sides as doc values hold them.
fn boxed(minx: f64, maxx: f64, miny: f64, maxy: f64) -> V {
    let ((low, west), (high, east)) = (quantized(miny, minx), quantized(maxy, maxx));
    V::Shape(Shape::BBox(west, east, high, low).into())
}

/// A cell of a grid as a shape.
fn cell_shape(ty: Ty, cell: u64) -> Option<Shape> {
    let ring = if ty == Ty::Geohex {
        let c = h3o::CellIndex::try_from(cell).ok()?;
        let mut ring: Vec<(f64, f64)> = c.boundary().iter().map(|p| (p.lng(), p.lat())).collect();
        ring.push(*ring.first()?);
        ring
    } else {
        let (south, north, west, east) = cell_rect(ty, cell)?;
        vec![
            (west, south),
            (east, south),
            (east, north),
            (west, north),
            (west, south),
        ]
    };
    Some(Shape::Polys(vec![vec![ring]]))
}

/// Whether the point is in the cell: whether its own cell of that size is this one.
fn in_cell(ty: Ty, cell: &V, point: &V) -> bool {
    let (V::Cell(cell), V::P(lat, lon)) = (cell, point) else {
        return false;
    };
    let (lat, lon) = quantized(*lat, *lon);
    match ty {
        Ty::Geohash => geohash_value(lat, lon, (cell & 15) as u32) == *cell,
        Ty::Geotile => geotile_value(lat, lon, (cell >> 58) as u32) == *cell,
        _ => h3o::CellIndex::try_from(*cell)
            .is_ok_and(|c| h3o::LatLng::new(lat, lon).is_ok_and(|p| p.to_cell(c.resolution()) == c)),
    }
}

fn shaped_one(f: Fun, a: &[V]) -> fun::R {
    use fun::illegal;
    Ok(match f {
        Fun::ToString(ty) => V::S(text_of(&a[0], ty)),
        Fun::ToGeopoint => match &a[0] {
            V::S(s) => match read_wkt(s) {
                Ok(Shape::Point(lat, lon)) => V::P(lat, lon),
                Ok(_) => crate::memgov::raise(unsupported(
                    "a [geo_point] that is another shape is not supported by this server",
                )),
                Err(why) => return Err(illegal(why)),
            },
            v => v.clone(),
        },
        Fun::ToGeoshape(ty_of_cell) => match &a[0] {
            V::P(lat, lon) => V::Shape(Shape::Point(*lat, *lon).into()),
            V::S(s) => V::Shape(read_wkt(s).map_err(illegal)?.into()),
            V::Cell(cell) => cell_shape(ty_of_cell, *cell).map_or(V::Null, |s| V::Shape(s.into())),
            v => v.clone(),
        },
        Fun::ToGeohash => match &a[0] {
            V::S(s) => {
                let count = s.chars().count();
                let why = match count {
                    1..=12 => "contains characters outside the geohash alphabet",
                    _ => "length must be between 1 and 12 characters",
                };
                let known = |b: u8| matches!(b, b'0'..=b'9' | b'b'..=b'h' | b'j' | b'k' | b'm' | b'n' | b'p'..=b'z');
                match crate::geo::geohash_parse(s) {
                    Ok((cell, len)) if (1..=12).contains(&count) && s.bytes().all(known) => {
                        V::Cell(cell << 4 | len as u64)
                    }
                    _ => return Err(illegal(format!("Invalid geohash [{s}]: {why}"))),
                }
            }
            V::I(i) => {
                let (level, cell) = (i & 15, *i as u64 >> 4);
                if !(1..=12).contains(&level) {
                    return Err(illegal(format!(
                        "Invalid geohash long [{i}]: level [{level}] must be between 1 and 12"
                    )));
                }
                if cell >> (5 * level) != 0 {
                    return Err(illegal(format!(
                        "Invalid geohash long [{i}]: has bits set above level [{level}]"
                    )));
                }
                V::Cell(*i as u64)
            }
            v => v.clone(),
        },
        Fun::ToGeotile => match &a[0] {
            V::S(s) => {
                let parts: Option<Vec<i32>> = s.split('/').map(|p| p.parse().ok()).collect();
                let Some(&[z, x, y]) = parts.as_deref() else {
                    return Err(illegal(format!(
                        "Invalid geotile_grid hash string of {s}. Must be three integers in a form \"zoom/x/y\"."
                    )));
                };
                if !(0..=29).contains(&z) {
                    return Err(illegal(format!(
                        "Invalid geotile_grid precision of {z}. Must be between 0 and 29."
                    )));
                }
                let most = (1 << z) - 1;
                if !(0..=most).contains(&x) || !(0..=most).contains(&y) {
                    return Err(illegal(format!(
                        "Invalid geotile [{s}]: x and y must be between 0 and {most} for zoom {z}"
                    )));
                }
                V::Cell((z as u64) << 58 | (x as u64) << 29 | y as u64)
            }
            V::I(i) => {
                let (cell, low) = (*i as u64, (1u64 << 29) - 1);
                let (z, x, y) = (cell >> 58, cell >> 29 & low, cell & low);
                if z > 29 {
                    return Err(illegal(format!(
                        "Invalid geotile long [{i}]: Invalid geotile_grid precision of {z}. Must be between 0 and 29."
                    )));
                }
                if x >> z != 0 || y >> z != 0 {
                    return Err(illegal(format!(
                        "Invalid geotile long [{i}]: Zoom/X/Y combination is not valid: {z}/{x}/{y}"
                    )));
                }
                V::Cell(cell)
            }
            v => v.clone(),
        },
        Fun::ToGeohex => match &a[0] {
            V::S(s) => {
                let number = |why: String| Err(fun::Thrown("java.lang.NumberFormatException", why));
                if s.starts_with('-') {
                    return number(format!("Illegal leading minus sign on unsigned string {s}."));
                }
                if s.is_empty() || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return number(format!("For input string: \"{s}\" under radix 16"));
                }
                let Ok(cell) = u64::from_str_radix(s, 16) else {
                    return number(format!("String value {s} exceeds range of unsigned long."));
                };
                match h3o::CellIndex::try_from(cell) {
                    Ok(c) => V::Cell(u64::from(c)),
                    Err(_) => return Err(illegal(format!("Invalid geohex [{s}]: not a valid H3 cell address"))),
                }
            }
            V::I(i) => match h3o::CellIndex::try_from(*i as u64) {
                Ok(c) => V::Cell(u64::from(c)),
                Err(_) => return Err(illegal(format!("Invalid geohex long [{i}]: not a valid H3 cell index"))),
            },
            v => v.clone(),
        },
        Fun::StDistance => {
            // (of several points the nearest two)
            let mut least: Option<f64> = None;
            for x in a[0].each() {
                crate::util::paced(1 + a[1].each().len());
                for y in a[1].each() {
                    let (V::P(la1, lo1), V::P(la2, lo2)) = (x, y) else {
                        continue;
                    };
                    let (p, q) = (quantized(*la1, *lo1), quantized(*la2, *lo2));
                    let d = crate::sloppy::haversin_meters(p.0, p.1, q.0, q.1);
                    least = Some(least.map_or(d, |l| l.min(d)));
                }
            }
            least.map_or(V::Null, V::D)
        }
        Fun::StRel(rel, grid) => {
            if a[1].is_null() {
                return Ok(V::Null);
            }
            if let Some(ty) = grid {
                let (cells, points) = match &a[0] {
                    V::Cell(_) => (&a[0], &a[1]),
                    V::M(all) if matches!(all[0], V::Cell(_)) => (&a[0], &a[1]),
                    _ => (&a[1], &a[0]),
                };
                let hit = points.each().iter().any(|p| {
                    crate::util::paced(1 + cells.each().len());
                    cells.each().iter().any(|c| in_cell(ty, c, p))
                });
                return Ok(V::B(hit == (rel == Rel::Intersects)));
            }
            if !matches!(a[0], V::M(_)) && !matches!(a[1], V::M(_)) {
                return Ok(relate(rel, &a[0], &a[1]).map_or(V::Null, V::B));
            }
            let (x, y) = (shapes(&a[0]), shapes(&a[1]));
            let any = |rel: Rel, x: &Seen, y: &Seen| {
                crate::util::paced(1);
                related(rel, *x, *y)
            };
            V::B(match rel {
                Rel::Intersects => x.iter().any(|x| y.iter().any(|y| any(rel, x, y))),
                Rel::Disjoint => !x.iter().any(|x| y.iter().any(|y| any(Rel::Intersects, x, y))),
                Rel::Within => together(rel, &x, &y),
                Rel::Contains => together(rel, &y, &x),
            })
        }
        Fun::StGeohash | Fun::StGeotile | Fun::StGeohex => {
            let (V::P(lat, lon), V::I(p)) = (&a[0], &a[1]) else {
                return Ok(V::Null);
            };
            let p = *p;
            let range = |name: &str, from: i64, to: i64| match (from..=to).contains(&p) {
                true => Ok(()),
                false => Err(illegal(format!(
                    "Invalid {name}_grid precision of {p}. Must be between {from} and {to}."
                ))),
            };
            let (cell, ty) = if f == Fun::StGeohex {
                range("geohex", 0, 15)?;
                let (Ok(res), Ok(ll)) = (h3o::Resolution::try_from(p as u8), h3o::LatLng::new(*lat, *lon)) else {
                    return Ok(V::Null);
                };
                (u64::from(ll.to_cell(res)), Ty::Geohex)
            } else if f == Fun::StGeohash {
                range("geohash", 1, 12)?;
                (geohash_value(*lat, *lon, p as u32), Ty::Geohash)
            } else {
                range("geotile", 0, 29)?;
                (geotile_value(*lat, *lon, p as u32), Ty::Geotile)
            };
            if let Some(b) = a.get(2) {
                let V::Shape(s) = b else { return Ok(V::Null) };
                // (a cell over the date line has a part on each side of it)
                let cell_box = if ty == Ty::Geohex {
                    let Ok(c) = h3o::CellIndex::try_from(cell) else {
                        return Ok(V::Null);
                    };
                    crate::geo::hex_rings(c)
                } else {
                    let (minlat, maxlat, minlon, maxlon) = cell_rect(ty, cell).unwrap_or_default();
                    vec![vec![vec![
                        (minlon, maxlat),
                        (maxlon, maxlat),
                        (maxlon, minlat),
                        (minlon, minlat),
                        (minlon, maxlat),
                    ]]]
                };
                let meets = |part: &Rings, bounds: &Rings| {
                    let (part, bounds) = (std::slice::from_ref(part), std::slice::from_ref(bounds));
                    let qb = crate::geo::bbox(bounds);
                    // (a cell that only touches the bounds is outside)
                    let (south, north, west, east) = crate::geo::bbox(part);
                    let inside = west < qb.3 && east > qb.2 && south < qb.1 && north > qb.0;
                    inside && crate::geo::shapes_intersect(part, bounds, qb)
                };
                let r = s.rings();
                crate::util::paced(r.iter().flatten().map(Vec::len).sum());
                if !cell_box.iter().any(|c| r.iter().any(|b| meets(c, b))) {
                    return Ok(V::Null);
                }
            }
            V::Cell(cell)
        }
        Fun::StEnvelope => around(&a[0]).map_or(V::Null, |(miny, maxy, minx, maxx)| boxed(minx, maxx, miny, maxy)),
        Fun::StSide(side) => around(&a[0]).map_or(V::Null, |(miny, maxy, minx, maxx)| {
            let ((low, west), (high, east)) = (quantized(miny, minx), quantized(maxy, maxx));
            V::D([west, east, low, high][usize::from(side)])
        }),
        Fun::StPoints => V::I(
            shapes(&a[0])
                .iter()
                .map(|s| match s {
                    Seen::At(..) => 1,
                    Seen::Of(s) => match &***s {
                        Shape::Polys(p) => p.iter().flatten().map(Vec::len).sum::<usize>() as i64,
                        _ => 5,
                    },
                })
                .sum(),
        ),
        Fun::StDimension => {
            let of = |s: &Seen| match s {
                Seen::At(..) => 0,
                Seen::Of(s) => match &***s {
                    Shape::Polys(p) if is_lines(p) => 1,
                    _ => 2,
                },
            };
            shapes(&a[0]).iter().map(of).max().map_or(V::Null, V::I)
        }
        Fun::StType => match shapes(&a[0]).first() {
            None => V::Null,
            Some(Seen::At(..)) => V::S("ST_Point".into()),
            Some(Seen::Of(s)) => V::S(
                match &***s {
                    Shape::Polys(p) => match (is_lines(p), p.len()) {
                        (true, 1) => "ST_LineString",
                        (true, _) => "ST_MultiLineString",
                        (false, 1) => "ST_Polygon",
                        (false, _) => "ST_MultiPolygon",
                    },
                    _ => "ST_Envelope",
                }
                .into(),
            ),
        },
        Fun::StIsEmpty => V::B(false),
        // (a line would be cut at its own end for ever)
        Fun::StSimplify if a[1].f64().is_some_and(|t| t < 0.0) => {
            crate::memgov::raise(EsError::illegal("tolerance must not be negative"))
        }
        Fun::StSimplify => match (&a[0], a[1].f64()) {
            (V::P(..), Some(_)) => a[0].clone(),
            (V::Shape(s), Some(tol)) => match &**s {
                Shape::Polys(polys) => {
                    let lines = is_lines(polys);
                    let out: Vec<Rings> = polys
                        .iter()
                        .filter_map(|p| {
                            let rings: Rings = p.iter().map(|r| douglas_peucker(r, tol)).collect();
                            // a polygon whose outer ring collapses is dropped
                            let least = if lines { 2 } else { 4 };
                            let keep = rings.first().is_some_and(|r| r.len() >= least);
                            keep.then(|| rings.into_iter().filter(|r| lines || r.len() >= 4).collect())
                        })
                        .collect();
                    if out.is_empty() {
                        V::Null
                    } else {
                        V::Shape(Shape::Polys(out).into())
                    }
                }
                _ => a[0].clone(),
            },
            _ => V::Null,
        },
        Fun::StX => match &a[0] {
            V::P(lat, lon) => V::D(quantized(*lat, *lon).1),
            _ => V::Null,
        },
        Fun::StY => match &a[0] {
            V::P(lat, lon) => V::D(quantized(*lat, *lon).0),
            _ => V::Null,
        },
    })
}

/// Douglas–Peucker simplification of a line or a ring, its ends kept.
fn douglas_peucker(pts: &[(f64, f64)], tol: f64) -> Vec<(f64, f64)> {
    if pts.len() < 3 {
        return pts.to_vec();
    }
    let mut keep = vec![false; pts.len()];
    keep[0] = true;
    keep[pts.len() - 1] = true;
    let mut stack = vec![(0, pts.len() - 1)];
    while let Some((i, j)) = stack.pop() {
        crate::util::paced(j - i);
        let ((x0, y0), (x1, y1)) = (pts[i], pts[j]);
        let (dx, dy) = (x1 - x0, y1 - y0);
        let len2 = dx * dx + dy * dy;
        let mut best = (0.0, i);
        for (k, &(x, y)) in pts.iter().enumerate().take(j).skip(i + 1) {
            let d = if len2 == 0.0 {
                ((x - x0).powi(2) + (y - y0).powi(2)).sqrt()
            } else {
                let t = (((x - x0) * dx + (y - y0) * dy) / len2).clamp(0.0, 1.0);
                ((x - x0 - t * dx).powi(2) + (y - y0 - t * dy).powi(2)).sqrt()
            };
            if d > best.0 {
                best = (d, k);
            }
        }
        // (`best` is a point between the two)
        if best.0 > tol && best.1 > i {
            keep[best.1] = true;
            stack.push((i, best.1));
            stack.push((best.1, j));
        }
    }
    pts.iter().zip(keep).filter(|(_, k)| *k).map(|(p, _)| *p).collect()
}

/// A spatial relation between two geometries, as the `geo_shape` query evaluates it for points.
fn relate(rel: Rel, a: &V, b: &V) -> Option<bool> {
    Some(related(rel, Seen::of(a)?, Seen::of(b)?))
}

/// Whether all of `inner` lies in what the shapes of `outer` cover together.
fn together(rel: Rel, inner: &[Seen], outer: &[Seen]) -> bool {
    let point = |s: &&Seen| matches!(s, Seen::At(..));
    let within = |x: Seen, y: Seen| {
        crate::util::paced(1);
        match rel {
            Rel::Contains => related(rel, y, x),
            _ => related(rel, x, y),
        }
    };
    let each = |x: &Seen| outer.iter().any(|y| within(*x, *y));
    let areas = |all: &[Seen]| {
        let areas = all.iter().filter_map(|s| match s {
            Seen::At(..) => None,
            Seen::Of(s) => Some(s.rings()),
        });
        areas.flatten().cloned().collect::<Vec<Rings>>()
    };
    let (x, y) = (areas(inner), areas(outer));
    if x.is_empty() || y.is_empty() {
        return inner.iter().all(each);
    }
    let (x, y) = (Drawn::from(Shape::Polys(x)), Drawn::from(Shape::Polys(y)));
    inner.iter().filter(point).all(each) && within(Seen::Of(&x), Seen::Of(&y))
}

fn related(rel: Rel, sa: Seen, sb: Seen) -> bool {
    use crate::geo;
    let point_in = |lat: f64, lon: f64, s: Seen| -> bool {
        let s = match s {
            Seen::At(la, lo) => return quantized(lat, lon) == quantized(la, lo),
            Seen::Of(s) => s,
        };
        if let Shape::BBox(minx, maxx, maxy, miny) = **s {
            return geo::point_in_box(lat, lon, maxy, minx, miny, maxx);
        }
        match s.outlined() {
            Some(o) => o.whole.holds(lat, lon),
            None => {
                let (a, b, c, d) = geo::bbox(s.rings());
                lat >= a && lat <= b && lon >= c && lon <= d && geo::point_in_shape(lat, lon, s.rings())
            }
        }
    };
    // (a shape lies within a point only if it is that point)
    let is_point = |s: &Drawn, p: Seen| (s.rings().iter().flatten().flatten()).all(|&(lo, la)| point_in(la, lo, p));
    let intersects = || match (sa, sb) {
        (Seen::At(lat, lon), s) | (s, Seen::At(lat, lon)) => point_in(lat, lon, s),
        (Seen::Of(x), Seen::Of(y)) => {
            let (rx, ry) = (x.rings(), y.rings());
            match (x.outlined(), y.outlined()) {
                (_, Some(o)) => geo::shapes_intersect_of(rx, ry, &o.parts, &o.whole),
                (Some(o), None) => geo::shapes_intersect_of(ry, rx, &o.parts, &o.whole),
                (None, None) => geo::shapes_intersect(rx, ry, geo::bbox(ry)),
            }
        }
    };
    let within = |x: Seen, y: Seen, border: bool| match (x, y) {
        (Seen::At(lat, lon), s) => point_in(lat, lon, s),
        (Seen::Of(x), p @ Seen::At(..)) => is_point(x, p),
        (Seen::Of(x), Seen::Of(y)) => match y.outlined() {
            Some(o) => geo::shape_within_of(x.rings(), y.rings(), Some(&o.whole), border),
            None => geo::shape_within(x.rings(), y.rings(), border),
        },
    };
    match rel {
        Rel::Intersects => intersects(),
        Rel::Disjoint => !intersects(),
        Rel::Within => within(sa, sb, true),
        Rel::Contains => within(sb, sa, false),
    }
}

// ---------------------------------------------------------------- pushdown

/// Constant folding of one node: a function or operator whose arguments are all constants is evaluated once. What
/// fails is null and told of, whether there are rows or not.
fn folded(e: E) -> E {
    match e {
        E::Lit(_) | E::Col(_) | E::Asked(..) | E::Answer(..) => e,
        E::And(a, b) => match (*a, *b) {
            (E::Lit(V::B(true)), x) | (x, E::Lit(V::B(true))) => x,
            (E::Lit(V::B(false)), _) | (_, E::Lit(V::B(false))) => E::Lit(V::B(false)),
            (a, b) => constant(E::And(Box::new(a), Box::new(b))),
        },
        E::Or(a, b) => match (*a, *b) {
            (E::Lit(V::B(false)), x) | (x, E::Lit(V::B(false))) => x,
            (E::Lit(V::B(true)), _) | (_, E::Lit(V::B(true))) => E::Lit(V::B(true)),
            (a, b) => constant(E::Or(Box::new(a), Box::new(b))),
        },
        E::Case(mut all, at) => {
            // (the conditions that never hold go at once)
            let never = |c: &[E]| c.len() == 2 && matches!(c[0], E::Lit(V::B(false) | V::Null));
            let n = 2 * all.chunks(2).take_while(|c| never(c)).count();
            all.drain(..n);
            match &all[..] {
                [] | [_] => all.pop().unwrap_or(E::Lit(V::Null)),
                [E::Lit(V::B(true)), ..] => all.swap_remove(1),
                _ => constant(E::Case(all, at)),
            }
        }
        E::Coalesce(mut all) => {
            all.retain(|e| !matches!(e, E::Lit(V::Null)));
            match &all[..] {
                [] => E::Lit(V::Null),
                [E::Lit(_), ..] | [_] => all.swap_remove(0),
                _ => E::Coalesce(all),
            }
        }
        e => constant(e),
    }
}

thread_local! {
    /// What failed of the constants of the query at hand.
    static FOLDED: std::cell::RefCell<Warnings> = std::cell::RefCell::new(Warnings::default());
}

fn constant(e: E) -> E {
    // (null, whatever the other side is)
    if let E::Cmp(_, a, b, _) | E::Arith(_, a, b, ..) | E::Shift(a, b, ..) = &e {
        if matches!(**a, E::Lit(V::Null)) || matches!(**b, E::Lit(V::Null)) {
            return E::Lit(V::Null);
        }
    }
    if !e.parts().iter().all(|e| matches!(e, E::Lit(_))) {
        return e;
    }
    E::Lit(FOLDED.with(|w| eval(&e, &[], &mut w.borrow_mut())))
}

/// [`folded`] for all of an expression.
fn fold(e: E) -> E {
    // (each part is made once: a copy of all below at every step takes the square of the length)
    fn of(e: &E) -> Option<E> {
        e.over(&mut of).map(folded)
    }
    of(&e).unwrap_or(e)
}

/// The whole number of the type `to` next to the one a text stands for, if there is one.
fn whole_of(s: &str, to: Ty) -> Option<i64> {
    let i = match s.parse::<i64>() {
        Ok(i) => i,
        Err(_) => {
            // (half of one goes up, as in Java)
            let d = (fun::java_f64(s)? + 0.5).floor();
            (d >= i64::MIN as f64 && d < i64::MAX as f64).then_some(d as i64)?
        }
    };
    (to == Ty::Long || i32::try_from(i).is_ok()).then_some(i)
}

/// How an index has the values of a field that it can search: conditions Elasticsearch gives to the index compare what is
/// kept there, in the order of the index, and those it looks at row by row compare the values of the column.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Kept {
    /// a whole number between these
    Whole(i64, i64),
    Half,
    Float,
    Double,
    /// as a whole number of this many parts
    Scaled(f64),
    /// as the values of the column are
    Same,
}

impl Kept {
    fn of(m: &crate::mapping::Mapping, f: &crate::mapping::FieldDef) -> Option<Kept> {
        use crate::mapping::FType;
        if matches!(f.ty, FType::Text { .. }) {
            // (a text is searched by its words, unless a keyword under it has it whole)
            return keyword_under(m, f).map(|_| Kept::Same);
        }
        if !f.index || f.constant.is_some() || f.nested.is_some() || f.token_count.is_some() {
            return None;
        }
        Some(match f.ty {
            _ if f.scaling.is_some() => Kept::Scaled(f.scaling?),
            _ if f.declared.as_deref() == Some("unsigned_long") => Kept::Same,
            FType::Long => Kept::Whole(i64::MIN, i64::MAX),
            FType::Integer => Kept::Whole(i32::MIN.into(), i32::MAX.into()),
            FType::Short => Kept::Whole(i16::MIN.into(), i16::MAX.into()),
            FType::Byte => Kept::Whole(i8::MIN.into(), i8::MAX.into()),
            FType::HalfFloat => Kept::Half,
            FType::Float => Kept::Float,
            FType::Double => Kept::Double,
            _ => Kept::Same,
        })
    }

    /// A number as the index would have it, if it would have it at all.
    fn number(self, d: f64) -> Option<f64> {
        let d = match self {
            Kept::Half => crate::query::half(d),
            Kept::Float => f64::from(d as f32),
            _ => d,
        };
        d.is_finite().then_some(d)
    }
}

/// The place of a number in the order of an index, in which -0.0 is below 0.0; and back.
fn placed_number(d: f64) -> i64 {
    let bits = d.to_bits() as i64;
    bits ^ ((bits >> 63) & i64::MAX)
}

fn number_at(place: i64) -> f64 {
    f64::from_bits((place ^ ((place >> 63) & i64::MAX)) as u64)
}

/// A comparison of a field with a constant as the index makes it; `None`: as it is made of rows.
fn compared_there(op: &'static str, x: &E, kept: Kept, v: &V, at: Src) -> Option<E> {
    let with = |op, x: E, v| Some(E::Cmp(op, Box::new(x), Box::new(E::Lit(v)), at));
    match (kept, v) {
        (Kept::Half | Kept::Float | Kept::Double, V::I(_) | V::D(_)) => {
            // (the bounds of a half are floats)
            let equal = matches!(op, "==" | "!=");
            let kept = if kept == Kept::Half && !equal {
                Kept::Float
            } else {
                kept
            };
            let d = kept.number(v.f64()?)?;
            let place = E::Arith("place", Box::new(x.clone()), Box::new(E::Lit(V::I(0))), Ty::Long, at);
            with(op, place, V::I(placed_number(d)))
        }
        (Kept::Scaled(parts), V::I(_) | V::D(_)) if matches!(op, "==" | "!=") => {
            let whole = (v.f64()? * parts + 0.5).floor();
            with(op, x.clone(), V::D(whole / parts))
        }
        // (a double is compared with a long exactly, and one past the longs is none of them)
        (Kept::Whole(..), V::D(d)) if d.is_finite() => {
            const PAST: f64 = 9_223_372_036_854_775_808.0;
            let all = |yes: bool| with(if yes { ">=" } else { "<" }, x.clone(), V::I(i64::MIN));
            if d.abs() >= PAST {
                return all(match op {
                    "==" => false,
                    "!=" => true,
                    "<" | "<=" => *d > 0.0,
                    _ => *d < 0.0,
                });
            }
            let (below, exact) = (d.floor() as i64, d.fract() == 0.0);
            match op {
                "==" | "!=" if !exact => all(op == "!="),
                "<" if !exact => with("<=", x.clone(), V::I(below)),
                ">=" if !exact => with(">", x.clone(), V::I(below)),
                _ => with(op, x.clone(), V::I(below)),
            }
        }
        _ => None,
    }
}

/// Where a column comes from while the plan is still row-for-row over the index: a field of the index (with its type
/// when a condition on it can be a part of the search, and how it is kept there), or an expression of earlier columns.
#[derive(Clone)]
enum Origin {
    /// (the last one: whether a search can ask for the values, see [`Searched::asked`])
    Field(String, Option<Ty>, Option<Kept>, bool),
    Expr(E),
}

/// The most nodes of an expression whose columns were replaced by what they are made of: columns that use one another
/// (`EVAL b = a + a, c = b + b, ...`) double it each time.
const MAX_INLINED: usize = 4_000;

/// The columns the plan has had so far: they keep their places here when `KEEP`, `DROP` and `EVAL` move them.
#[derive(Default)]
struct Origins {
    /// what each of them is made of, in terms of these places
    all: Vec<Origin>,
    /// the places of the columns there are now
    now: Vec<usize>,
}

impl Origins {
    /// An expression over the columns of now, over the places here.
    fn placed(&self, e: &E) -> E {
        crate::memgov::made(std::mem::size_of::<E>() + 16, "esql");
        match e {
            E::Col(i) => E::Col(self.now[*i]),
            e => e.over(&mut |x| Some(self.placed(x))).unwrap_or(E::Lit(V::Null)),
        }
    }
    fn add(&mut self, e: &E) {
        let e = self.placed(e);
        self.now.push(self.all.len());
        self.all.push(Origin::Expr(e));
    }
    fn keep(&mut self, keep: &[usize]) {
        self.now = keep.iter().map(|&i| self.now[i]).collect();
    }
}

/// Replaces columns defined by `EVAL` with their expressions, so that a condition on them can be pushed. `None`: the
/// result would be too large.
fn inline(e: &E, origins: &Origins) -> Option<E> {
    inline_in(
        &origins.placed(e),
        &origins.all,
        &|i| Some(E::Col(i)),
        &Cell::new(MAX_INLINED),
    )
}

/// `field`: what the column of a field becomes.
fn inline_in(e: &E, origins: &[Origin], field: &dyn Fn(usize) -> Option<E>, left: &Cell<usize>) -> Option<E> {
    left.set(left.get().checked_sub(1)?);
    // (the limit is that of one expression, a plan keeps any number of them)
    crate::memgov::made(std::mem::size_of::<E>() + 16, "esql");
    match e {
        E::Col(i) => match &origins[*i] {
            Origin::Expr(x) => inline_in(x, origins, field, left),
            Origin::Field(..) => field(*i),
        },
        E::ByType(..) => None,
        e => e.over(&mut |x| inline_in(x, origins, field, left)),
    }
}

/// [`inline`] for the native executor: also columns that are fields become the field's position among the
/// source's fields (`src`), so that the expression evaluates on a row as the source produces it. `None` also when a
/// column is a field the source does not read.
fn inline_src(e: &E, origins: &Origins, src: &[(String, Ty)]) -> Option<E> {
    if search::asked(e) {
        return None;
    }
    let field = |i: usize| match &origins.all[i] {
        Origin::Field(f, ..) => src.iter().position(|(n, _)| n == f).map(E::Col),
        Origin::Expr(_) => None,
    };
    inline_in(&origins.placed(e), &origins.all, &field, &Cell::new(MAX_INLINED))
}

fn conjuncts(e: E, out: &mut Vec<E>) {
    match e {
        E::And(a, b) => {
            conjuncts(*a, out);
            conjuncts(*b, out);
        }
        other => out.push(other),
    }
}

fn turned(op: &'static str) -> &'static str {
    match op {
        "<" => ">",
        "<=" => ">=",
        ">" => "<",
        ">=" => "<=",
        o => o,
    }
}

/// A constant as a search takes it, for a field of the type.
fn searched(v: &V, ty: Ty) -> Option<J> {
    Some(match (v, ty) {
        (V::I(i), Ty::Datetime) => json!(i),
        (V::S(s), Ty::Keyword) => json!(s),
        (V::S(s), Ty::Ip) => json!(crate::ip::key_text(s)),
        (V::B(b), Ty::Boolean) => json!(b),
        _ => return None,
    })
}

/// The whole numbers a condition can be true for: those between the two, both included.
fn whole_bounds(op: &str, v: &V) -> Option<(i64, i64)> {
    let (at, up) = match v {
        V::I(i) => (Some(*i), Some(*i)),
        V::D(d) if d.is_nan() => return Some((0, -1)),
        // (where doubles are further apart than whole numbers the nearest double is what a row is compared by)
        V::D(d) if d.abs() >= 9_007_199_254_740_992.0 => {
            return Some(match op {
                "==" => (d.next_down() as i64, d.next_up() as i64),
                "<" | "<=" => (i64::MIN, d.next_up() as i64),
                _ => (d.next_down() as i64, i64::MAX),
            })
        }
        V::D(d) if d.fract() != 0.0 => (None, None),
        V::D(d) => (Some(*d as i64), Some(*d as i64)),
        _ => return None,
    };
    let floor = v.f64()?.floor() as i64;
    Some(match (op, at.zip(up)) {
        ("==", Some((a, b))) => (a, b),
        ("==", None) => (0, -1),
        ("<", Some((a, _))) => match a.checked_sub(1) {
            Some(a) => (i64::MIN, a),
            None => (0, -1),
        },
        ("<=", Some((a, _))) => (i64::MIN, a),
        ("<" | "<=", None) => (i64::MIN, floor),
        (">", Some((a, _))) => match a.checked_add(1) {
            Some(a) => (a, i64::MAX),
            None => (0, -1),
        },
        (">=", Some((a, _))) => (a, i64::MAX),
        _ => (floor + 1, i64::MAX),
    })
}

/// A comparison of a field with a constant, as a filter: it finds at least what the rows and the index would. (A search
/// refuses numbers its field can not have: they are above or below all of them.)
fn push_compared(op: &str, field: &str, ty: Ty, kept: Option<Kept>, v: &V) -> Option<J> {
    let none = || Some(json!({"match_none": {}}));
    let any = || Some(json!({"exists": {"field": field}}));
    if v.is_null() {
        return none();
    }
    if op == "!=" {
        return any();
    }
    if let (Ty::DateNanos, V::I(ns)) = (ty, v) {
        // (it has the milliseconds: all rows of the one this is in are looked at)
        let ms = ns.div_euclid(1_000_000);
        let range = match op {
            "==" => json!({"gte": ms, "lte": ms, "format": "epoch_millis"}),
            "<" | "<=" => json!({"lte": ms, "format": "epoch_millis"}),
            _ => json!({"gte": ms, "format": "epoch_millis"}),
        };
        return Some(json!({"range": {field: range}}));
    }
    if ty.numeric() {
        if let Some(Kept::Whole(min, max)) = kept {
            let (lo, hi) = whole_bounds(op, v)?;
            if lo > hi || lo > max || hi < min {
                return none();
            }
            return match (lo > min, hi < max) {
                (false, false) => any(),
                (true, true) if lo == hi => Some(json!({"term": {field: {"value": lo}}})),
                (true, true) => Some(json!({"range": {field: {"gte": lo, "lte": hi}}})),
                (true, false) => Some(json!({"range": {field: {"gte": lo}}})),
                (false, true) => Some(json!({"range": {field: {"lte": hi}}})),
            };
        }
        let d = v.f64()?;
        let kept = match kept? {
            Kept::Half if op != "==" => Kept::Float,
            k @ (Kept::Half | Kept::Float | Kept::Double) => k,
            _ => return None,
        };
        let Some(d) = kept.number(d) else {
            // (above or below all, or not a number)
            return match op {
                "<" | "<=" if d > 0.0 => any(),
                ">" | ">=" if d < 0.0 => any(),
                _ => none(),
            };
        };
        // (the bound itself is looked at row by row: it may be a constant that was rounded, or one of the two zeros)
        return Some(match op {
            "==" if d == 0.0 => json!({"range": {field: {"gte": -0.0, "lte": 0.0}}}),
            "==" => json!({"term": {field: {"value": d}}}),
            "<" | "<=" => json!({"range": {field: {"lte": d + 0.0}}}),
            _ => json!({"range": {field: {"gte": if d == 0.0 { -0.0 } else { d }}}}),
        });
    }
    let x = searched(v, ty)?;
    let name = match op {
        "==" if ty == Ty::Datetime => {
            return Some(json!({"range": {field: {"gte": x, "lte": x, "format": "epoch_millis"}}}))
        }
        "==" => return Some(json!({"term": {field: {"value": x}}})),
        _ if ty == Ty::Boolean => return None,
        "<" => "lt",
        "<=" => "lte",
        ">" => "gt",
        _ => "gte",
    };
    Some(match ty {
        Ty::Datetime => json!({"range": {field: {name: x, "format": "epoch_millis"}}}),
        _ => json!({"range": {field: {name: x}}}),
    })
}

/// A search filter that matches at least every document for which `e` is true; `None` if there is none.
fn push(e: &E, origins: &[Origin]) -> Option<J> {
    // (a field with the name of an option cannot be asked for in a geo query)
    const OPTIONS: &str = "distance unit distance_type validation_method ignore_unmapped boost _name";
    let field = |e: &E| -> Option<String> {
        match e {
            E::Col(i) => match &origins[*i] {
                Origin::Field(f, _, _, true) => Some(f.clone()).filter(|f| !OPTIONS.split(' ').any(|o| o == f)),
                Origin::Field(..) | Origin::Expr(_) => None,
            },
            _ => None,
        }
    };
    let typed = |e: &E| match e {
        E::Col(i) => match &origins[*i] {
            Origin::Field(f, Some(t), kept, _) => Some((f.as_str(), *t, *kept)),
            _ => None,
        },
        _ => None,
    };
    // a field, or the place of its value in an order (see [`compared_there`] and `compared`), and a constant for it
    let against = |e: &E, v: &V| -> Option<(String, Ty, Option<Kept>, V)> {
        Some(match (e, v) {
            (E::Arith("place", x, ..), V::I(at)) => {
                let (f, t, kept) = typed(x)?;
                (f.to_string(), t, kept, V::D(number_at(*at)))
            }
            (E::Arith("ns", x, ..), v) => {
                let (f, _, kept) = typed(x)?;
                (f.to_string(), Ty::DateNanos, kept, v.copy())
            }
            _ => {
                let (f, t, kept) = typed(e)?;
                (f.to_string(), t, kept, v.copy())
            }
        })
    };
    match e {
        E::And(a, b) => match (push(a, origins), push(b, origins)) {
            (Some(a), Some(b)) => Some(json!({"bool": {"filter": [a, b]}})),
            (a, b) => a.or(b),
        },
        E::Or(a, b) => {
            // (a long chain is one list, not as many levels)
            let mut all = vec![push(b, origins)?];
            let mut first = &**a;
            while let E::Or(a, b) = first {
                all.push(push(b, origins)?);
                first = a;
            }
            all.push(push(first, origins)?);
            all.reverse();
            Some(json!({"bool": {"should": all, "minimum_should_match": 1}}))
        }
        E::In(x, all, _) => {
            let (f, ty, _) = typed(match &**x {
                E::Arith("place" | "ns", x, ..) => x,
                x => x,
            })?;
            let one = |v: &E| match v {
                E::Lit(v) => {
                    let (f, ty, kept, v) = against(x, v)?;
                    push_compared("==", &f, ty, kept, &v)
                }
                _ => None,
            };
            if ty.instant() {
                // (a list of dates is as many ranges)
                let each: Vec<J> = all.iter().map(one).collect::<Option<_>>()?;
                return (each.len() <= 1024).then(|| json!({"bool": {"should": each, "minimum_should_match": 1}}));
            }
            // (these names are options of a `terms` query)
            let f = Some(f).filter(|f| !matches!(*f, "boost" | "_name"))?;
            let mut values = Vec::with_capacity(all.len());
            let mut ranges = vec![];
            for v in all {
                match v {
                    E::Lit(V::Null) => {}
                    v @ E::Lit(_) if ty.numeric() => {
                        let mut q = one(v)?;
                        match q.get_mut("term").map(|t| t[f]["value"].take()) {
                            Some(x) => values.push(x),
                            None if q.get("match_none").is_some() => {}
                            None => ranges.push(q),
                        }
                    }
                    E::Lit(v @ (V::S(_) | V::B(_))) => values.push(searched(v, ty)?),
                    _ => return None,
                }
            }
            if !ranges.is_empty() {
                if ranges.len() > 1024 || values.len() > 65_536 {
                    return None;
                }
                if !values.is_empty() {
                    ranges.push(json!({"terms": {f: values}}));
                }
                return Some(json!({"bool": {"should": ranges, "minimum_should_match": 1}}));
            }
            crate::memgov::made(64 * values.len(), "esql");
            Some(match values.len() {
                0 => json!({"match_none": {}}),
                // (the most a search takes)
                1..=65_536 => json!({"terms": {f: values}}),
                _ => return None,
            })
        }
        E::Like(x, patterns, _) => {
            let (f, ..) = typed(x).filter(|(_, t, _)| *t == Ty::Keyword)?;
            let each = patterns.iter().map(|p| {
                let start = p.literal_prefix();
                (!start.is_empty()).then(|| json!({"prefix": {f: {"value": start}}}))
            });
            let each = each.collect::<Option<Vec<J>>>()?;
            Some(json!({"bool": {"should": each, "minimum_should_match": 1}}))
        }
        E::Fun(Fun::StRel(rel, None), a, _) => {
            let (f, shape) = match (&a[0], &a[1]) {
                (x, E::Lit(v)) if field(x).is_some() => (field(x)?, v.clone()),
                (E::Lit(v), y) if field(y).is_some() && matches!(rel, Rel::Intersects | Rel::Disjoint) => {
                    (field(y)?, v.clone())
                }
                _ => return None,
            };
            let s = match shape {
                V::Shape(s) => Shape::clone(&s),
                V::P(lat, lon) => Shape::Point(lat, lon),
                // a null shape: the relation is null, no row matches
                V::Null => return Some(json!({"match_none": {}})),
                _ => return None,
            };
            if *rel == Rel::Contains {
                // (an area may contain more: of that the index says only what it meets)
                let point = |e: &E| typed(e).is_some_and(|(_, t, _)| matches!(t, Ty::GeoPoint));
                if !point(&a[0]) {
                    return None;
                }
                // a point contains a shape only when every vertex of the shape is that point
                return native::never_contained(&s).then(|| json!({"match_none": {}}));
            }
            let q = json!({"geo_shape": {f.clone(): {"shape": s.geojson(), "relation": "intersects"}}});
            match rel {
                Rel::Intersects | Rel::Within => Some(q),
                Rel::Disjoint => Some(json!({"bool": {"filter": [{"exists": {"field": f}}], "must_not": [q]}})),
                Rel::Contains => None,
            }
        }
        E::Cmp(op, l, r, _) => {
            let of = match (&**l, &**r) {
                (l, E::Lit(v)) => against(l, v).map(|of| (*op, of)),
                (E::Lit(v), r) => against(r, v).map(|of| (turned(op), of)),
                _ => None,
            };
            if let Some((op, (f, t, kept, v))) = of {
                return push_compared(op, &f, t, kept, &v);
            }
            // ST_DISTANCE(field, point) <op> number, either way round
            let (d, num, op) = match (&**l, &**r) {
                (E::Fun(Fun::StDistance, a, _), E::Lit(v)) => (a, v.f64()?, *op),
                (E::Lit(v), E::Fun(Fun::StDistance, a, _)) => (a, v.f64()?, turned(op)),
                (E::Fun(g @ (Fun::StGeohash | Fun::StGeotile), a, _), E::Lit(V::Cell(c)))
                | (E::Lit(V::Cell(c)), E::Fun(g @ (Fun::StGeohash | Fun::StGeotile), a, _))
                    if *op == "==" && a.len() == 2 =>
                {
                    // (a tile at the edge of the map has the points past 85 degrees as well, which `geo_grid` does not find)
                    let y = c & 0x1fff_ffff;
                    let f = field(&a[0]).filter(|_| *g == Fun::StGeohash || y > 0 && y + 1 < 1 << (c >> 58))?;
                    let E::Lit(V::I(p)) = a[1] else { return None };
                    return Some(if *g == Fun::StGeohash {
                        if (c & 15) as i64 != p {
                            json!({"match_none": {}})
                        } else {
                            json!({"geo_grid": {f: {"geohash": cell_text(Ty::Geohash, *c)}}})
                        }
                    } else if (c >> 58) as i64 != p {
                        json!({"match_none": {}})
                    } else {
                        json!({"geo_grid": {f: {"geotile": cell_text(Ty::Geotile, *c)}}})
                    });
                }
                _ => return None,
            };
            let (f, (lat, lon)) = match (&d[0], &d[1]) {
                (x, E::Lit(V::P(la, lo))) if field(x).is_some() => (field(x)?, (*la, *lo)),
                (E::Lit(V::P(la, lo)), y) if field(y).is_some() => (field(y)?, (*la, *lo)),
                _ => return None,
            };
            // the search's distance is not computed exactly as ES|QL computes it: widen the bound by a margin
            // and let the rows decide
            let margin = num.abs() * 1e-6 + 1.0;
            let within =
                |m: f64| json!({"geo_distance": {"distance": format!("{m}m"), f.clone(): {"lat": lat, "lon": lon}}});
            match op {
                "<" | "<=" | "==" => Some(if num < 0.0 {
                    json!({"match_none": {}})
                } else {
                    within(num + margin)
                }),
                // (of a document with several points the nearest is what counts)
                ">" | ">=" => {
                    let inner = num - margin;
                    Some(if inner > 0.0 {
                        json!({"bool": {"filter": [{"exists": {"field": f}}], "must_not": [within(inner)]}})
                    } else {
                        json!({"exists": {"field": f}})
                    })
                }
                _ => None,
            }
        }
        // (of a field that is not searched, and of what is no field, the rows tell)
        E::IsNull(x, true) => typed(x).map(|(f, ..)| json!({"exists": {"field": f}})),
        E::Asked(q, _) => Some((**q).clone()),
        E::Quiet(x) => push(x, origins),
        E::Lit(V::B(false)) | E::Lit(V::Null) => Some(json!({"match_none": {}})),
        _ => None,
    }
}

/// The conditions of a query that count against the limit of them: its parts that have none.
fn clauses(q: &J) -> usize {
    crate::util::paced(1);
    let Some(b) = q.get("bool").and_then(J::as_object) else {
        return 1;
    };
    b.values()
        .map(|v| match v {
            J::Array(all) => all.iter().map(clauses).sum(),
            J::Object(_) => clauses(v),
            _ => 0,
        })
        .sum()
}

// ---------------------------------------------------------------- plan and execution

fn cmp_v(a: &V, b: &V) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    match (a, b) {
        (V::Null, V::Null) => Equal,
        (V::S(x), V::S(y)) => x.cmp(y),
        (V::B(x), V::B(y)) => x.cmp(y),
        (V::I(x), V::I(y)) => x.cmp(y),
        (V::U(x), V::U(y)) => x.cmp(y),
        (V::Cell(x), V::Cell(y)) => x.cmp(y),
        (V::R(a, b), V::R(c, d)) => (a, b).cmp(&(c, d)),
        (V::P(a1, o1), V::P(a2, o2)) => {
            let (p, q) = (quantized(*a1, *o1), quantized(*a2, *o2));
            (p.1, p.0).partial_cmp(&(q.1, q.0)).unwrap_or(Equal)
        }
        _ => match (a.f64(), b.f64()) {
            (Some(x), Some(y)) => x.total_cmp(&y),
            _ => Equal,
        },
    }
}

/// A key a value can be grouped by.
fn group_key(v: &V) -> String {
    match v {
        V::Null => "\u{0}".into(),
        V::B(b) => format!("b{b}"),
        V::I(i) => format!("i{i}"),
        V::U(u) => format!("u{u}"),
        V::D(d) => format!("d{}", d.to_bits()),
        V::S(s) => format!("s{s}"),
        V::P(lat, lon) => {
            let q = quantized(*lat, *lon);
            format!("p{}:{}", q.0.to_bits(), q.1.to_bits())
        }
        V::Shape(s) => format!("g{}", s.wkt()),
        V::Cell(c) => format!("c{c}"),
        V::R(from, to) => format!("r{from}:{to}"),
        V::Period(y, m, d) => format!("y{y}:{m}:{d}"),
        V::Span(l) => format!("t{}", l.ms()),
        V::M(all) => format!("m{}", group_keys(all)),
        V::Of(_, v) => group_key(v),
    }
}

/// The key of a group: of all its values, which have no limit in number or length. (Kept twice, by the map and as the
/// order of the groups, and it grows by being copied.)
fn group_keys(values: &[V]) -> String {
    let bytes: usize = values.iter().map(V::heap).sum();
    crate::memgov::made(4 * bytes, "esql");
    let mut out = String::with_capacity(bytes);
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push('\u{1}');
        }
        match v {
            V::S(s) => {
                // (with its length: a text may hold the separator)
                out.push_str(&format!("s{}:", s.len()));
                out.push_str(s);
            }
            V::M(all) => {
                let inner = group_keys(all);
                out.push_str(&format!("m{}:", inner.len()));
                out.push_str(&inner);
            }
            v => out.push_str(&group_key(v)),
        }
    }
    out
}

/// How `DISSECT` and `GROK` take a text apart.
enum Dug {
    /// the pattern, what is put between values appended, and the names
    Dissect(crate::dissect::Dissect, String, Vec<String>),
    Grok(Vec<Arc<crate::grok::Grok>>, Vec<(String, Ty)>),
}

impl Dug {
    fn names(&self) -> Vec<(String, Ty)> {
        match self {
            Dug::Dissect(_, _, names) => names.iter().map(|n| (n.clone(), Ty::Keyword)).collect(),
            Dug::Grok(_, names) => names.clone(),
        }
    }

    /// The values of the new columns for a text.
    fn apart(&self, s: &str, out: &mut [Vec<V>]) -> Result<(), fun::Thrown> {
        crate::memgov::made(2 * s.len() + 64, "esql");
        crate::util::paced(1 + s.len() / 16);
        match self {
            Dug::Dissect(pattern, between, names) => {
                let found = pattern.fields(s, between);
                for (name, v) in found.unwrap_or_default() {
                    if let Some(i) = names.iter().position(|n| *n == name) {
                        out[i].push(V::S(v));
                    }
                }
            }
            Dug::Grok(all, names) => {
                let mut all = all.iter().inspect(|_| crate::util::paced(1 + s.len() / 16));
                let Some(found) = all.find_map(|g| g.texts(s)) else {
                    return Ok(());
                };
                crate::memgov::made(found.iter().map(|f| f.2.len() + 64).sum(), "esql");
                for (name, typ, v) in found {
                    let Some(i) = names.iter().position(|(n, _)| n == name) else {
                        continue;
                    };
                    let bad = || {
                        let why = match v {
                            "" => "empty String".to_string(),
                            v => format!("For input string: \"{v}\""),
                        };
                        fun::Thrown("java.lang.NumberFormatException", why)
                    };
                    out[i].push(match typ {
                        Some("int") => V::I(v.parse::<i32>().map_err(|_| bad())?.into()),
                        Some("long") => V::I(v.parse().map_err(|_| bad())?),
                        Some("float") => V::D(f64::from(fun::java_f64(v).ok_or_else(bad)? as f32)),
                        Some("double") => V::D(fun::java_f64(v).ok_or_else(bad)?),
                        Some("boolean") => V::B(v.eq_ignore_ascii_case("true")),
                        _ => V::S(v.to_string()),
                    });
                }
            }
        }
        Ok(())
    }
}

enum Step {
    Eval(Vec<E>),
    Where(E),
    /// the columns kept, by position
    Project(Vec<usize>),
    Stats(Vec<Agg>, Vec<E>),
    /// `INLINE STATS`: the aggregates, the keys, and what is made of both for each group; that and the keys come after
    /// the columns of each row
    Inline(Vec<Agg>, Vec<E>, Vec<E>),
    Sort(Vec<(E, bool, bool)>),
    Limit(usize),
    LimitBy(usize, Vec<E>),
    /// a row for each value of the column
    Expand(usize),
    Dig(E, Dug, Src),
    /// the column of `_score` becomes this
    Score(usize, E),
}

impl Step {
    /// What it works out from its rows.
    fn expressions(&self) -> Vec<&E> {
        match self {
            Step::Eval(es) => es.iter().collect(),
            Step::Where(e) | Step::Dig(e, ..) | Step::Score(_, e) => vec![e],
            Step::Stats(aggs, keys) | Step::Inline(aggs, keys, _) => {
                let args = aggs.iter().flat_map(|a| a.args.iter().chain(&a.filter));
                args.chain(keys).collect()
            }
            Step::Sort(keys) => keys.iter().map(|k| &k.0).collect(),
            Step::LimitBy(_, keys) => keys.iter().collect(),
            Step::Project(_) | Step::Limit(_) | Step::Expand(_) => vec![],
        }
    }
    /// Puts others in place of the [`Step::expressions`].
    fn rewrite(&mut self, f: &mut dyn FnMut(&E) -> E) {
        let mut one = |e: &mut E| *e = f(e);
        match self {
            Step::Eval(es) => es.iter_mut().for_each(one),
            Step::Where(e) | Step::Dig(e, ..) | Step::Score(_, e) => one(e),
            Step::Stats(aggs, keys) | Step::Inline(aggs, keys, _) => {
                let args = aggs.iter_mut().flat_map(|a| a.args.iter_mut().chain(&mut a.filter));
                args.chain(keys).for_each(one)
            }
            Step::Sort(keys) => keys.iter_mut().for_each(|k| one(&mut k.0)),
            Step::LimitBy(_, keys) => keys.iter_mut().for_each(one),
            Step::Project(_) | Step::Limit(_) | Step::Expand(_) => {}
        }
    }
    /// Whether it needs all of its rows before it gives one.
    fn blocks(&self) -> bool {
        matches!(self, Step::Stats(..) | Step::Inline(..) | Step::Sort(..))
    }
    /// The columns after it, for that many before it.
    fn width(&self, before: usize) -> usize {
        match self {
            Step::Eval(es) => before + es.len(),
            Step::Project(keep) => keep.len(),
            Step::Stats(aggs, keys) => aggs.len() + keys.len(),
            Step::Inline(_, keys, outs) => before + outs.len() + keys.len(),
            Step::Dig(_, dug, _) => before + dug.names().len(),
            _ => before,
        }
    }
}

struct Plan {
    /// the index to read and the fields to load, or none for `ROW`
    source: Option<(String, Vec<(String, Ty)>)>,
    /// how many of the last fields are about the documents (`METADATA`)
    metas: usize,
    row: Vec<V>,
    filter: Vec<J>,
    steps: Vec<Step>,
    cols: Vec<Col>,
    /// the steps up to the first blocking one, as the native executor reads them
    native: native::Steps,
    /// the fields of the source that are not one type
    unions: std::collections::HashSet<String>,
    /// the fields of the source without values
    missing: Missing,
    /// what the headers tell of whatever the rows are
    notes: Vec<String>,
    /// failures of the constants of `ROW`
    failed: Warnings,
    /// queries that give the rows instead of a source: each with the column of its own that every column here is
    arms: Vec<(Plan, Vec<Option<usize>>)>,
    /// of such a query: which of its columns the other one looks at
    needed: Option<Vec<bool>>,
    /// whether the rows are those of `arms`, be there none
    arms_only: bool,
    /// which of the columns of the arms have several types
    arm_unions: Vec<bool>,
    /// what its conditions ask the index
    searches: search::Searches,
}

impl Plan {
    /// The indices that are read, as they were named.
    fn indices(&self) -> Option<String> {
        let arms = self.arms.iter().filter_map(|a| a.0.indices());
        let all: Vec<String> = self.source.iter().map(|s| s.0.clone()).chain(arms).collect();
        (!all.is_empty()).then(|| all.join(","))
    }

    /// Which columns of the source anything of the plan looks at. What nothing looks at is not worked out either.
    fn used(&mut self) -> Vec<bool> {
        fn mark(e: &E, used: &mut [bool]) {
            if let E::Col(i) | E::Answer(i, _) = e {
                used[*i] = true;
            }
            e.parts().into_iter().for_each(|x| mark(x, used));
        }
        let agg = |a: &Agg, used: &mut [bool]| {
            a.args.iter().chain(&a.filter).for_each(|e| mark(e, used));
        };
        // the columns that go into each step
        let mut width = self.source.as_ref().map_or(self.row.len(), |(_, fields)| fields.len());
        let mut widths = Vec::with_capacity(self.steps.len());
        for step in &self.steps {
            widths.push(width);
            width = step.width(width);
        }
        // from the last step to the first: what comes out of a step tells what has to go into it
        // (what is null for every document is not read; a field this server can not read has to be known to have nothing)
        let unread = |c: &Col| matches!(c.lacks(&self.missing), Some(Lacks::Here(_)));
        let mut used: Vec<bool> = (self.cols.iter())
            // (of several types: the other query may make one of them)
            .map(|c| c.ty != Ty::Unsupported || unread(c) || self.needed.is_some() && c.union.is_some())
            .collect();
        if let Some(needed) = &self.needed {
            used.iter_mut().zip(needed).for_each(|(u, n)| *u &= *n);
        }
        used.resize(width, true);
        for (step, width) in self.steps.iter_mut().zip(widths).rev() {
            match step {
                Step::Project(keep) => {
                    let mut before = vec![false; width];
                    for (from, u) in keep.iter().zip(&used) {
                        before[*from] |= *u;
                    }
                    used = before;
                }
                Step::Eval(es) => {
                    let made = used.split_off(width);
                    // (one of them may look at another before it)
                    for (e, u) in es.iter_mut().zip(made).rev() {
                        match u {
                            true => mark(e, &mut used),
                            false => *e = E::Lit(V::Null),
                        }
                    }
                }
                Step::Dig(e, ..) => {
                    used.truncate(width);
                    mark(e, &mut used);
                }
                Step::Expand(i) => used[*i] = true,
                Step::Where(e) => mark(e, &mut used),
                Step::Score(i, e) => match std::mem::replace(&mut used[*i], false) {
                    true => mark(e, &mut used),
                    false => *e = E::Lit(V::D(0.0)),
                },
                Step::Limit(_) => {}
                Step::LimitBy(_, keys) => keys.iter().for_each(|k| mark(k, &mut used)),
                Step::Sort(keys) => keys.iter().for_each(|k| mark(&k.0, &mut used)),
                Step::Stats(aggs, groups) => {
                    used = vec![false; width];
                    groups.iter().for_each(|g| mark(g, &mut used));
                    aggs.iter().for_each(|a| agg(a, &mut used));
                }
                Step::Inline(aggs, groups, _) => {
                    used.truncate(width);
                    groups.iter().for_each(|g| mark(g, &mut used));
                    aggs.iter().for_each(|a| agg(a, &mut used));
                }
            }
        }
        used
    }
}

fn field_cols(srv: &Server, names: &[String]) -> EsResult<(String, Vec<Col>, Missing)> {
    let expr = names.join(",");
    let named = match crate::scope::narrow(srv, "POST", "_query", Some(&expr)) {
        // (nothing but names the caller may not read: they do not exist for it)
        Err(e) if e.status == 403 && names.iter().all(|n| crate::scope::denies(srv, n)) => {
            return Err(EsError::new(
                400,
                "verification_exception",
                format!("Unknown index [{expr}]"),
            ));
        }
        n => n?,
    };
    let expr = named.map_or_else(String::new, |n| n.into_owned());
    if crate::scope::is_limited() && crate::scope::is_nothing(&expr) {
        let none = Col::new(NO_FIELDS, Ty::Null);
        return Ok((expr, vec![none], Missing::new()));
    }
    let indices = srv.cat().resolve(&expr, true).map_err(|e| {
        // (beside one that is there the columns are known, and the search does not find it)
        let some = || {
            names
                .iter()
                .any(|n| srv.cat().resolve(n, true).is_ok_and(|l| !l.is_empty()))
        };
        if e.typ == "index_not_found_exception" && !some() {
            EsError::new(400, "verification_exception", format!("Unknown index [{expr}]"))
        } else {
            e
        }
    })?;
    // (a wildcard that stands for closed indices only is no error)
    if indices.is_empty() && srv.cat().any_like(&expr) {
        return Ok((expr, vec![Col::new(NO_FIELDS, Ty::Null)], Missing::new()));
    }
    if indices.is_empty() {
        return Err(EsError::new(
            400,
            "verification_exception",
            format!("Unknown index [{expr}]"),
        ));
    }
    // name → its types and the indices that have it so
    let mut types: crate::btree::BTreeMap<String, Vec<(Ty, String, Vec<&str>)>> = Default::default();
    for i in indices.iter() {
        let m = i.mapping();
        let below = |path: &str, mut objects: Box<dyn Iterator<Item = &String> + '_>| {
            objects.any(|o| path.strip_prefix(o.as_str()).is_some_and(|r| r.starts_with('.')))
        };
        // (the names Elasticsearch has for its types: some mappings are one type)
        let known = |name: &str| {
            match name {
                "date" => "datetime",
                "constant_keyword" | "wildcard" => "keyword",
                "match_only_text" => "text",
                n => n,
            }
            .to_string()
        };
        let mut had = |path: &str, ty: Ty, name: &str| {
            let name = &known(name);
            if below(path, Box::new(m.nested.keys())) || below(path, Box::new(m.flattened.iter())) {
                return;
            }
            let of = types.entry(path.to_string()).or_default();
            match of.iter_mut().find(|(_, n, _)| n == name) {
                Some((_, _, names)) => names.push(&i.name),
                None => of.push((ty, name.to_string(), vec![&i.name])),
            }
        };
        for (path, f) in m.fields.iter() {
            let name = f.type_name();
            if !f.hidden && !path.contains('#') {
                let ty = if f.shingle != 0 {
                    Ty::Unsupported
                } else {
                    Ty::of_mapping(name)
                };
                had(path, ty, name);
            }
        }
        for (path, d) in m.declared.iter().filter(|(p, _)| !m.fields.contains_key(*p)) {
            let name = d.get("type").and_then(|t| t.as_str());
            if let Some(name) = name.filter(|n| !matches!(*n, "object" | "nested" | "alias")) {
                had(path, Ty::Unsupported, name);
            }
        }
    }
    let mut missing = Missing::new();
    let mut cols = Vec::with_capacity(types.len());
    for (name, mut of) in types {
        let mut union = None;
        let ty = match &of[..] {
            [(ty, declared, _)] => {
                if *ty == Ty::Unsupported {
                    let lacks = match READ_ELSEWHERE.contains(&declared.as_str()) {
                        true => Lacks::Here(declared.clone()),
                        false => Lacks::Type(declared.clone()),
                    };
                    missing.insert(name.clone(), lacks);
                }
                *ty
            }
            _ => {
                of.sort_by(|a, b| a.1.cmp(&b.1));
                let each: Vec<String> = of
                    .iter()
                    .map(|(_, t, i)| format!("[{t}] in [{}]", i.join(", ")))
                    .collect();
                let how = format!("mapped as [{}] incompatible types: {}", of.len(), each.join(", "));
                let how = format!("Cannot use field [{name}] due to ambiguities being {how}");
                let mut types: Vec<Ty> = Vec::new();
                for (t, ..) in &of {
                    if !types.contains(t) {
                        types.push(*t);
                    }
                }
                let dates = types.iter().all(|t| t.instant());
                if !types.contains(&Ty::Unsupported) {
                    union = Some(Arc::new(types));
                }
                if dates {
                    Ty::DateNanos
                } else {
                    let declared = of.iter().map(|o| o.1.clone()).collect();
                    missing.insert(name.clone(), Lacks::Ambiguous(how, declared));
                    Ty::Unsupported
                }
            }
        };
        cols.push(Col {
            union,
            ..Col::new(name, ty)
        });
    }
    Ok((expr, cols, missing))
}

/// The types Elasticsearch has values of in ES|QL and this server has not.
const READ_ELSEWHERE: [&str; 5] = [
    "aggregate_metric_double",
    "date_range",
    "dense_vector",
    "histogram",
    "shape",
];

fn has_values(srv: &Server, index: &str, field: &str) -> EsResult<bool> {
    let q = json!({"query": {"exists": {"field": field}}, "size": 0, "terminate_after": 1, "track_total_hits": 1});
    let (status, r) = srv.call(
        "POST",
        &format!("/{}/_search", crate::util::url_encode(index)),
        vec![],
        &q,
    );
    Ok(status >= 400 || crate::join::whole(r)?["hits"]["total"]["value"] != 0)
}

fn not_read(name: &str, declared: &str) -> EsError {
    unsupported(format!("field [{name}] of type [{declared}]"))
}

/// The columns `METADATA` can name, and their types.
const METADATA: [(&str, Ty); 7] = [
    ("_id", Ty::Keyword),
    ("_index", Ty::Keyword),
    ("_version", Ty::Long),
    ("_source", Ty::Source),
    ("_score", Ty::Double),
    ("_ignored", Ty::Keyword),
    ("_index_mode", Ty::Keyword),
];

/// What a search can do with a field.
#[derive(Clone, Copy, Default)]
struct Searched {
    /// it is one plain field in every index: a condition on it can be a part of the search with the same result
    plain: bool,
    /// how it is kept, if an index can search it
    kept: Option<Kept>,
    /// whether every index that has it answers a query on it at all, be it slowly
    asked: bool,
}

fn searchable(srv: &Server, expr: &str, cols: &[Col]) -> EsResult<Vec<Searched>> {
    use crate::mapping::FType;
    let mut out: Vec<bool> = (cols.iter())
        .map(|c| !matches!(c.ty, Ty::Unsupported | Ty::Flattened) && c.union.is_none())
        .collect();
    if crate::scope::is_limited() && crate::scope::is_nothing(expr) {
        return Ok(vec![Searched::default(); cols.len()]);
    }
    // (`None`: no index has it so far)
    let mut kept: Vec<Option<Option<Kept>>> = vec![None; cols.len()];
    let mut asked = vec![true; cols.len()];
    for index in srv.cat().resolve(expr, true)? {
        let m = index.mapping();
        // (only of places a search is asked for that is not about a plain field)
        for (c, asked) in cols.iter().zip(&mut asked).filter(|(c, _)| c.ty.spatial()) {
            *asked &= !m.get(&c.name).is_some_and(crate::fielddata::unsearchable);
        }
        for ((c, ok), kept) in cols.iter().zip(&mut out).zip(&mut kept).filter(|((_, ok), _)| **ok) {
            // (a field an index does not have is null there)
            let Some(f) = m.get(&c.name) else { continue };
            let how = Kept::of(&m, f);
            *kept = Some(kept.map_or(how, |k| k.filter(|_| k == how)));
            *ok = f.index
                && f.alias_of.is_none()
                && f.null_value.is_none()
                && f.normalizer.is_none()
                && f.constant.is_none()
                && f.token_count.is_none()
                && f.scaling.is_none()
                && f.nested.is_none()
                && matches!(
                    f.ty,
                    FType::Keyword { .. }
                        | FType::Long
                        | FType::Integer
                        | FType::Short
                        | FType::Byte
                        | FType::Double
                        | FType::Float
                        | FType::HalfFloat
                        | FType::Date { .. }
                        | FType::Boolean
                        | FType::Ip
                )
                && matches!(
                    c.ty,
                    Ty::Keyword
                        | Ty::Long
                        | Ty::Integer
                        | Ty::Double
                        | Ty::Datetime
                        | Ty::DateNanos
                        | Ty::Boolean
                        | Ty::Ip
                );
        }
    }
    let all = out.into_iter().zip(kept).zip(asked);
    Ok(all
        .map(|((plain, kept), asked)| Searched {
            plain,
            kept: kept.flatten(),
            asked,
        })
        .collect())
}

/// The keys and columns of a `STATS`, compiled.
struct Grouped {
    aggs: Vec<Agg>,
    keys: Vec<E>,
    /// the columns after it, by the places of aggregates and keys and what is computed from them
    outs: Vec<(E, String, Ty)>,
    /// which of the keys each of its columns is
    key_at: Vec<usize>,
    key_cols: Vec<Col>,
    notes: Vec<String>,
}

/// The name of a column that was given none: its text.
fn column_name(src: &str, f: &Field) -> String {
    match (&f.name, &f.filter) {
        (Some(n), _) => n.clone(),
        (None, Some(_)) => src[f.at..f.end].to_string(),
        (None, None) => src[f.from..f.to].to_string(),
    }
}

fn grouped(cx: &Ctx, cols: &[Col], aggs: &[Field], by: &[Field]) -> EsResult<Grouped> {
    let src = cx.src;
    let mut keys = Vec::with_capacity(by.len());
    let mut key_cols: Vec<Col> = Vec::with_capacity(by.len());
    for g in by {
        crate::util::paced(1 + key_cols.len());
        let (e, t) = cx.at(Place::Key).compile(&g.expr, cols)?;
        if t.span() {
            return Err(verification(
                src,
                g.at,
                format!(
                    "cannot group by on [{}] type for grouping [{}]",
                    t.name(),
                    &src[g.at..g.end]
                ),
            ));
        }
        crate::memgov::made(3 * held(&e), "esql");
        let width = Ctx::width_of(&e);
        keys.push(e);
        key_cols.push(Col {
            width,
            union: None,
            field: None,
            kept: None,
            lacks: None,
            name: column_name(src, g),
            ty: t,
            fixed: None,
            same: next_same(),
        });
    }
    // (of two keys with one name only the last is one)
    let by: Vec<&Field> = by.iter().collect();
    let told: Vec<(String, usize)> = key_cols.iter().zip(&by).map(|(c, g)| (c.name.clone(), g.at)).collect();
    let mut seen = std::collections::HashSet::new();
    let mut stays: Vec<bool> = told.iter().rev().map(|(n, _)| seen.insert(n.as_str())).collect();
    stays.reverse();
    let mut of = stays.iter().copied().cycle();
    let mut kept = || of.next().unwrap_or(true);
    let (mut by, mut keys, mut key_cols) = (by, keys, key_cols);
    by.retain(|_| kept());
    keys.retain(|_| kept());
    key_cols.retain(|_| kept());
    let made = Made {
        cols,
        keys: by
            .iter()
            .zip(&key_cols)
            .zip(&keys)
            .map(|((g, c), e)| (&g.expr, c.name.clone(), c.ty, e.clone()))
            .collect(),
        aggs: Default::default(),
        filter: Default::default(),
    };
    // (the keys that are one column are one key)
    let mut unique: Vec<E> = Vec::with_capacity(keys.len());
    let mut had: HashMap<u64, usize> = HashMap::new();
    let mut key_at = Vec::with_capacity(keys.len());
    for e in &keys {
        let next = unique.len();
        let at = match e {
            E::Col(i) => *had.entry(cols[*i].same).or_insert(next),
            _ => next,
        };
        if at == next {
            unique.push(e.clone());
        }
        key_at.push(at);
    }
    let mut outs = Vec::with_capacity(aggs.len());
    // (what is wrong with each of them is told together, names that stand for nothing before all else)
    let (mut unknown, mut wrong) = (Vec::new(), Vec::new());
    for a in aggs {
        let filter = match &a.filter {
            None => None,
            Some(f) => Some(condition(&cx.at(Place::Argument(f, &made)), f, cols)?),
        };
        let filtered = filter.is_some();
        *made.filter.borrow_mut() = filter;
        let before = made.aggs.borrow().len();
        let (e, t) = match cx.at(Place::Aggregates(&made)).compile(&a.expr, cols) {
            Ok(x) => x,
            Err(e) if e.reason.starts_with("Found 1 problem\n") => {
                crate::memgov::made(2 * e.reason.len() + std::mem::size_of::<EsError>(), "esql");
                match e.reason.contains(": Unknown ") {
                    true => unknown.push(e),
                    false => wrong.push(e),
                }
                continue;
            }
            Err(e) => return Err(e),
        };
        let shown = &src[a.at..a.end];
        if made.aggs.borrow().len() == before {
            if filtered {
                return Err(verification(
                    src,
                    a.at,
                    format!("WHERE clause allowed only for aggregate functions, none found in [{shown}]"),
                ));
            }
            if let E::Col(_) = e {
                return Err(verification(
                    src,
                    a.at,
                    format!("grouping key [{shown}] already specified in the STATS BY clause"),
                ));
            }
            if !has_column(&e) {
                return Err(verification(
                    src,
                    a.at,
                    format!("expected an aggregate function but found [{}]", &src[a.from..a.to]),
                ));
            }
        }
        if t.span() {
            return Err(not_a_column(src, a.at, t, &src[a.from..a.to]));
        }
        outs.push((e, column_name(src, a), t));
    }
    verifications(unknown)?;
    verifications(wrong)?;
    let count = made.aggs.borrow().len();
    for (e, ..) in &mut outs {
        *e = settled(e, count, &key_at);
    }
    // a later column hides an earlier one of the same name
    let mut notes = Vec::new();
    let places: Vec<(&str, usize)> = (outs.iter().zip(aggs).map(|(o, a)| (o.1.as_str(), a.at)))
        .chain(told.iter().map(|(n, at)| (n.as_str(), *at)))
        .collect();
    let mut last: HashMap<&str, usize> = HashMap::new();
    for &(name, at) in places.iter().rev() {
        match last.get(name) {
            Some(&by) if notes.len() < Warnings::MOST => {
                let ((l, c), (bl, bc)) = (line_col(src, at), line_col(src, by));
                notes.push(format!(
                    "Line {l}:{c}: Field '{name}' shadowed by field at line {bl}:{bc}"
                ));
            }
            Some(_) => {}
            None => {
                last.insert(name, at);
            }
        }
    }
    drop(places);
    Ok(Grouped {
        aggs: made.aggs.into_inner(),
        keys: unique,
        outs,
        key_at,
        key_cols,
        notes,
    })
}

fn has_column(e: &E) -> bool {
    matches!(e, E::Col(_)) || e.parts().into_iter().any(has_column)
}

/// An expression over aggregates and keys as one over the rows of `STATS`: the keys come after `aggs` aggregates.
fn settled(e: &E, aggs: usize, key_at: &[usize]) -> E {
    match e {
        E::Col(i) if *i >= KEYS => E::Col(key_at[i - KEYS] + aggs),
        e => e
            .over(&mut |x| Some(settled(x, aggs, key_at)))
            .unwrap_or(E::Lit(V::Null)),
    }
}

fn not_a_column(src: &str, at: usize, t: Ty, text: &str) -> EsError {
    verification(
        src,
        at,
        format!(
            "EVAL does not support type [{}] as the return data type of expression [{text}]",
            t.name()
        ),
    )
}

/// The condition of `WHERE`.
fn condition(cx: &Ctx, n: &Node, cols: &[Col]) -> EsResult<E> {
    let (e, t) = cx.compile(n, cols)?;
    if t != Ty::Boolean && t != Ty::Null {
        return Err(cx.err(
            n,
            format!(
                "Condition expression needs to be boolean, found [{}]",
                t.name().to_uppercase()
            ),
        ));
    }
    Ok(e)
}

/// The columns while the commands of a query are read.
struct Planning {
    p: Plan,
    cols: Vec<Col>,
    origins: Origins,
    /// while the plan reads the index row for row, conditions may still go into the search
    pushable: bool,
}

impl Planning {
    fn fields(&self) -> &[(String, Ty)] {
        self.p.source.as_ref().map_or(&[][..], |s| &s.1)
    }

    /// From here on nothing goes into the search, and the native executor knows no more of the steps.
    fn closed(&mut self) {
        if std::mem::replace(&mut self.pushable, false) {
            self.p.native.opaque = true;
        }
    }

    /// Dates of two kinds become values of one: up to here the column has them as its indices do.
    fn settled(&mut self, cx: &Ctx, i: usize) -> EsResult<()> {
        if self.cols[i].union.is_none() || self.cols[i].ty == Ty::Unsupported {
            return Ok(());
        }
        let name = self.cols[i].name.clone();
        let field = Node {
            ast: Ast::Col(name.clone()),
            at: 0,
            end: 0,
        };
        let (e, ty) = cx.compile(&field, &self.cols)?;
        self.closed();
        let mut keep: Vec<usize> = (0..self.cols.len()).collect();
        keep[i] = self.cols.len();
        let field = self.cols[i].field.clone();
        self.cols.push(Col {
            field,
            ..Col::new(name, ty)
        });
        self.p.steps.push(Step::Eval(vec![e]));
        self.project(keep);
        Ok(())
    }

    /// Keeps these columns, in this order.
    fn project(&mut self, keep: Vec<usize>) {
        self.cols = keep.iter().map(|&i| self.cols[i].clone()).collect();
        if self.pushable {
            self.origins.keep(&keep);
        }
        self.p.steps.push(Step::Project(keep));
    }

    /// Drops the columns before the last `new` that have the name of one of these, or of a later one.
    fn hide(&mut self, new: usize) {
        let mut seen = std::collections::HashSet::new();
        let first = self.cols.len() - new;
        for c in &self.cols[first..] {
            seen.insert(c.name.clone());
        }
        if seen.len() == new && !self.cols[..first].iter().any(|c| seen.contains(&c.name)) {
            return;
        }
        let mut later = std::collections::HashSet::new();
        let mut keep: Vec<usize> = (0..self.cols.len())
            .rev()
            .filter(|&i| match i < first {
                true => !seen.contains(&self.cols[i].name),
                false => later.insert(self.cols[i].name.clone()),
            })
            .collect();
        keep.reverse();
        self.project(keep);
    }

    fn eval(&mut self, e: E, name: String, ty: Ty) {
        // (kept as a step and as what the column is made of)
        crate::memgov::made(3 * held(&e), "esql");
        if self.pushable {
            match inline_src(&e, &self.origins, self.fields()) {
                Some(x) => self.p.native.evals.push(fold(x)),
                None => self.p.native.opaque = true,
            }
            self.origins.add(&e);
        }
        let fixed = match &e {
            E::Lit(v) => Some(v.copy()),
            _ => None,
        };
        let same = match &e {
            E::Col(i) => self.cols[*i].same,
            _ => next_same(),
        };
        let field = match &e {
            E::Col(i) => self.cols[*i].field.clone().map(|f| search::Indexed {
                how: match f.how {
                    search::Known::United => f.how,
                    _ => search::Known::Copied,
                },
                ..f
            }),
            _ => None,
        };
        let kept = match &e {
            E::Col(i) => self.cols[*i].kept,
            _ => None,
        };
        self.cols.push(Col {
            fixed,
            same,
            field,
            kept,
            ..Col::new(name, ty)
        });
        self.p.steps.push(Step::Eval(vec![e]));
        self.hide(1);
    }

    /// Keeps the rows for which a condition is true. What is nothing but calls of full text is a search of its own.
    fn filter(&mut self, e: E) {
        let e = without_null(&e);
        if !search::asked(&e) {
            return self.filter_rows(e);
        }
        let mut each = Vec::new();
        conjuncts(search::simplified(e), &mut each);
        let mut rest: Option<E> = None;
        for c in each {
            if let Some(q) = search::exact(&c) {
                self.p.searches.all.push(q);
                self.p.native.extra_filter = true;
                continue;
            }
            let mut c = c;
            if search::asked(&c) {
                // (as far as it is known what the columns are made of)
                let over = self.pushable.then(|| inline(&c, &self.origins)).flatten().map(fold);
                let place = |e: &E| match e {
                    E::Col(i) => match &self.origins.all[*i] {
                        Origin::Field(f, ..) => self.fields().iter().position(|(n, _)| n == f).map(E::Col),
                        Origin::Expr(_) => None,
                    },
                    _ => None,
                };
                match over.filter(|e| search::light(e, &self.origins.all)) {
                    Some(e) => {
                        let mut of = search::scored(&e);
                        of.iter_mut().for_each(|e| *e = search::with(e, &mut |x| place(x)));
                        self.p.searches.floats.append(&mut of);
                        c = search::quiet(c);
                    }
                    None => self.p.searches.doubles.extend(search::given(&c)),
                }
            }
            rest = Some(match rest {
                Some(r) => E::And(Box::new(r), Box::new(c)),
                None => c,
            });
        }
        if let Some(e) = rest {
            self.filter_rows(e);
        }
    }

    fn filter_rows(&mut self, e: E) {
        let e = match self.pushable {
            true => self.denied(e),
            false => e,
        };
        let e = self.there(e);
        if self.pushable {
            let mut cs = Vec::new();
            // (what cannot be pushed is looked at row by row)
            if let Some(x) = inline(&e, &self.origins) {
                conjuncts(x, &mut cs);
            }
            // (a LIMIT counts the rows before a condition after it: it must get them all)
            for c in cs.iter().filter(|_| !self.p.native.limit_first) {
                if let Some(q) = push(&fold(c.clone()), &self.origins.all) {
                    self.p.filter.push(q);
                }
            }
            let mut cs = Vec::new();
            if self.p.native.limit_first {
                // (a condition after a LIMIT must not take rows away before it counts them)
                self.p.native.opaque = true;
            }
            match inline_src(&e, &self.origins, self.fields()) {
                Some(x) => conjuncts(x, &mut cs),
                None => self.p.native.opaque = true,
            }
            self.p.native.wheres.extend(cs.into_iter().map(fold));
        }
        self.p.steps.push(Step::Where(e));
    }

    /// The conditions that Elasticsearch gives to the index as a whole, as the index decides them.
    fn there(&self, e: E) -> E {
        match e {
            E::And(a, b) => E::And(Box::new(self.there(*a)), Box::new(self.there(*b))),
            e if self.of_index(&e) => self.decided(e),
            e => e,
        }
    }

    fn constant(&self, e: &E) -> Option<V> {
        match e {
            E::Lit(v) => Some(v.copy()),
            E::Col(i) => self.cols.get(*i)?.fixed.as_ref().map(V::copy),
            _ => None,
        }
    }

    fn kept(&self, e: &E) -> Option<Kept> {
        match e {
            // (a date that is compared with nanoseconds is still the field)
            E::Arith("ns", x, ..) => self.kept(x),
            E::Col(i) => self.cols.get(*i)?.kept,
            _ => None,
        }
    }

    /// Whether a condition is made only of fields an index can search and of constants for them.
    fn of_index(&self, e: &E) -> bool {
        search::given_to_index(e, &|e| self.kept(e).is_some(), &|e| self.constant(e).is_some())
    }

    fn decided(&self, e: E) -> E {
        let one = |op: &'static str, x: &E, v: &V, at: Src| match (x, v) {
            // (dates have milliseconds: what is compared with one is cut to them)
            (E::Arith("ns", x, ..), V::I(ns)) => Some(E::Cmp(
                op,
                x.clone(),
                Box::new(E::Lit(V::I(ns.div_euclid(1_000_000)))),
                at,
            )),
            _ => compared_there(op, x, self.kept(x)?, v, at),
        };
        match e {
            E::And(a, b) => E::And(Box::new(self.decided(*a)), Box::new(self.decided(*b))),
            E::Or(a, b) => E::Or(Box::new(self.decided(*a)), Box::new(self.decided(*b))),
            E::Not(x, at) => E::Not(Box::new(self.decided(*x)), at),
            E::Quiet(x) => E::Quiet(Box::new(self.decided(*x))),
            E::Cmp(op, a, b, at) => {
                let made = match (self.constant(&a), self.constant(&b)) {
                    (None, Some(v)) => one(op, &a, &v, at),
                    (Some(v), None) => one(turned(op), &b, &v, at),
                    _ => None,
                };
                made.unwrap_or(E::Cmp(op, a, b, at))
            }
            E::In(x, all, at) => {
                // (all of them over one expression, or none)
                let each: Option<Vec<E>> = (all.iter())
                    .map(|v| match self.constant(v)? {
                        V::Null => Some(E::Lit(V::Null)),
                        v => one("==", &x, &v, at),
                    })
                    .collect();
                let (mut over, mut never) = (None, None);
                let mut values = Vec::with_capacity(all.len());
                for e in each.into_iter().flatten() {
                    match e {
                        E::Cmp("==", x, v, _) => {
                            values.push(*v);
                            over = Some(x);
                        }
                        E::Lit(v) => values.push(E::Lit(v)),
                        // (it is none of the numbers there are)
                        e => never = Some(e),
                    }
                }
                match (over, never) {
                    (Some(x), _) => E::In(x, values, at),
                    (None, Some(e)) if values.is_empty() => e,
                    _ => E::In(x, all, at),
                }
            }
            e => e,
        }
    }

    /// A condition that is denied is one question to the index, which tells of it as a whole.
    fn denied(&self, e: E) -> E {
        let field = |x: &E| match x {
            E::Col(i) => matches!(self.origins.all[self.origins.now[*i]], Origin::Field(_, Some(_), ..)),
            _ => false,
        };
        let plain = |x: &E| matches!(x, E::Lit(_));
        match e {
            E::And(a, b) => E::And(Box::new(self.denied(*a)), Box::new(self.denied(*b))),
            E::Not(x, at) => match *x {
                E::Cmp(op, a, b, _) if field(&a) && plain(&b) || plain(&a) && field(&b) => {
                    E::Not(Box::new(E::Cmp(op, a, b, at)), at)
                }
                E::In(a, all, _) if field(&a) && all.iter().all(plain) => E::Not(Box::new(E::In(a, all, at)), at),
                x => E::Not(Box::new(x), at),
            },
            e => e,
        }
    }

    /// Adds the columns of `STATS` after the rows of its keys and the `count` values before them, which begin at `base`.
    fn grouped_columns(&mut self, g: Grouped, count: usize, base: usize, mut keep: Vec<usize>, mut cols: Vec<Col>) {
        let mut computed = Vec::new();
        let mut taken = std::collections::HashSet::new();
        for (e, name, ty) in g.outs {
            let at = match e {
                E::Col(i) if taken.insert(i) => base + i,
                e => {
                    let shifted = move_by(&e, base);
                    computed.push(shifted);
                    base + count + g.keys.len() + computed.len() - 1
                }
            };
            keep.push(at);
            cols.push(Col::new(name, ty));
        }
        for (k, c) in g.key_at.iter().zip(g.key_cols) {
            keep.push(base + count + k);
            cols.push(c);
        }
        self.p.notes.extend(g.notes);
        if !computed.is_empty() {
            self.p.steps.push(Step::Eval(computed));
        }
        // a later column hides an earlier one of the same name
        let mut seen = std::collections::HashSet::new();
        let mut shown: Vec<usize> = (0..cols.len())
            .rev()
            .filter(|&i| seen.insert(cols[i].name.clone()))
            .collect();
        shown.reverse();
        let keep: Vec<usize> = shown.iter().map(|&i| keep[i]).collect();
        self.cols = shown.iter().map(|&i| cols[i].clone()).collect();
        self.p.steps.push(Step::Project(keep));
    }
}

/// The columns an expression looks at, `by` places further.
fn move_by(e: &E, by: usize) -> E {
    match e {
        E::Col(i) => E::Col(i + by),
        e => e.over(&mut |x| Some(move_by(x, by))).unwrap_or(E::Lit(V::Null)),
    }
}

fn plan(srv: &Server, src: &str, cmds: Vec<Cmd>, spans: &[Src], extra_filter: Option<J>) -> EsResult<Plan> {
    let (mut p, limited) = planned(srv, src, cmds, spans, extra_filter, &After::default())?;
    // the limit of a query without one, or the most any query gives
    if !limited {
        p.notes.insert(
            0,
            format!("No limit defined, adding default limit of [{DEFAULT_LIMIT}]"),
        );
    }
    p.steps
        .push(Step::Limit(if limited { MAX_LIMIT } else { DEFAULT_LIMIT }));
    Ok(p)
}

/// The columns of queries whose rows are put together, by name: null where one has it not. One that is not of one type
/// has no values.
fn united(all: Vec<Plan>, missing: &mut Missing) -> (Vec<Col>, Vec<(Plan, Vec<Option<usize>>)>) {
    let mut cols: Vec<Col> = Vec::new();
    let mut at: HashMap<String, usize> = HashMap::new();
    let mut types: Vec<Vec<(Ty, String)>> = Vec::new();
    let mut places: Vec<Vec<Option<usize>>> = Vec::with_capacity(all.len());
    for p in &all {
        let mut of = vec![None; cols.len()];
        for (i, c) in p.cols.iter().enumerate() {
            crate::util::paced(1);
            if c.name == NO_FIELDS {
                continue;
            }
            let k = *at.entry(c.name.clone()).or_insert_with(|| {
                cols.push(Col::new(c.name.clone(), Ty::Null));
                types.push(Vec::new());
                cols.len() - 1
            });
            of.resize(cols.len(), None);
            of[k] = Some(i);
            let lacks = c.lacks(&p.missing);
            match lacks {
                Some(Lacks::Ambiguous(_, all) | Lacks::Conflict(all)) => {
                    types[k].extend(all.iter().map(|t| (Ty::Unsupported, t.clone())))
                }
                Some(Lacks::Here(t) | Lacks::Type(t)) => types[k].push((c.ty, t.clone())),
                None if c.ty == Ty::Null => {}
                None => types[k].push((c.ty, c.ty.name().to_string())),
            }
            if let Some(l) = lacks {
                missing.entry(c.name.clone()).or_insert_with(|| l.clone());
            }
        }
        places.push(of);
    }
    for ((k, c), of) in cols.iter_mut().enumerate().zip(types) {
        match &of[..] {
            [] => {}
            [first, rest @ ..] if rest.iter().all(|t| t == first) => c.ty = first.0,
            _ => {
                c.ty = Ty::Unsupported;
                // (a conversion makes them one type, if there are values of all)
                let mut each: Vec<Ty> = Vec::new();
                for own in all
                    .iter()
                    .zip(&places)
                    .filter_map(|(p, of)| Some(&p.cols[(*of.get(k)?)?]))
                {
                    let types = own.union.as_ref().map_or(std::slice::from_ref(&own.ty), |u| &u[..]);
                    each.extend(types.iter().filter(|t| **t != Ty::Null));
                }
                each.sort_by_key(|t| t.name());
                each.dedup();
                c.union = (!each.contains(&Ty::Unsupported)).then(|| Arc::new(each));
                let how = Lacks::Conflict(of.into_iter().map(|t| t.1).collect());
                missing.insert(c.name.clone(), how);
            }
        }
    }
    for of in &mut places {
        of.resize(cols.len(), None);
    }
    if cols.is_empty() {
        cols.push(Col::new(NO_FIELDS, Ty::Null));
        places.iter_mut().for_each(|of| of.push(None));
    }
    (cols, all.into_iter().zip(places).collect())
}

/// The column of indices without any.
const NO_FIELDS: &str = "<no-fields>";

/// What a query that is a part of another one is asked by it: the columns that one has, and conditions with searches,
/// which only the indices can answer.
#[derive(Default)]
struct After {
    cols: Vec<String>,
    conditions: Vec<(Node, Src)>,
    known: Known,
}

#[cfg(test)]
thread_local! {
    /// How many plans this thread has made.
    pub(crate) static PLANNED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The columns of the queries of each [`Cmd::Union`], by its number: they are the same whatever comes after it.
type Known = Rc<std::cell::RefCell<HashMap<u64, Rc<(Vec<Col>, Missing)>>>>;

/// The plan but for the limit every query has, and whether the query has one itself.
fn planned(
    srv: &Server,
    src: &str,
    cmds: Vec<Cmd>,
    spans: &[Src],
    extra_filter: Option<J>,
    after: &After,
) -> EsResult<(Plan, bool)> {
    #[cfg(test)]
    PLANNED.with(|n| n.set(n.get() + 1));
    // whether the query limits its rows itself
    let mut limited = false;
    let each_filter = extra_filter.clone();
    let mut it = cmds.into_iter();
    let mut p = Plan {
        source: None,
        metas: 0,
        row: vec![],
        filter: extra_filter.into_iter().collect(),
        steps: vec![],
        cols: vec![],
        unions: Default::default(),
        native: native::Steps::default(),
        missing: Missing::new(),
        notes: vec![],
        failed: Warnings::default(),
        arms: vec![],
        needed: None,
        arms_only: false,
        arm_unions: vec![],
        searches: search::Searches::default(),
    };
    p.native.extra_filter = !p.filter.is_empty();
    // (the filter of the request)
    let asked_first = p.filter.len();
    let mut missing = Missing::new();
    let mut s = Planning {
        p,
        cols: vec![],
        origins: Origins::default(),
        pushable: false,
    };
    search::put_off();
    let first = it.next();
    // whether the queries of this one take the conditions that come after it
    let mut passed = false;
    let mut rest: Vec<(Cmd, Src)> = it.zip(spans.iter().skip(1).copied()).collect();
    // the commands before the one at hand, by name
    let mut before: Vec<&'static str> = first.iter().map(search::word).collect();
    match first {
        Some(Cmd::From(names, metas)) => {
            let (expr, mut fc, without) = field_cols(srv, &names)?;
            missing = without;
            for c in &mut fc {
                c.field = Some(search::Indexed {
                    name: c.name.as_str().into(),
                    how: search::Known::Own,
                });
            }
            let plain = searchable(srv, &expr, &fc)?;
            for (c, how) in fc.iter_mut().zip(&plain) {
                c.kept = how.kept;
            }
            let mut origins: Vec<Origin> = fc
                .iter()
                .zip(plain)
                .map(|(c, how)| Origin::Field(c.name.clone(), how.plain.then_some(c.ty), how.kept, how.asked))
                .collect();
            for (name, at) in metas {
                let Some((name, ty)) = METADATA.iter().find(|m| m.0 == name) else {
                    return Err(verification(src, at, format!("Unresolved metadata pattern [{name}]")));
                };
                s.p.metas += 1;
                fc.push(Col::new(*name, *ty));
                origins.push(Origin::Field(name.to_string(), None, None, false));
            }
            s.p.unions = (fc.iter().filter(|c| c.union.is_some()).map(|c| c.name.clone())).collect();
            s.origins.now = (0..fc.len()).collect();
            s.origins.all = origins;
            s.p.source = Some((expr, fc.iter().map(|c| (c.name.clone(), c.ty)).collect()));
            s.cols = fc;
            s.pushable = true;
        }
        Some(Cmd::Union(id, all)) => {
            // the searches that come before anything but conditions and an order are those of each query
            let mut own = After {
                known: after.known.clone(),
                ..After::default()
            };
            let mut at = 0;
            while let Some((Cmd::Where(_) | Cmd::Sort(_), _)) = rest.get(at) {
                match &rest[at].0 {
                    cmd if search::asks_in(cmd) => {
                        if let (Cmd::Where(n), span) = rest.remove(at) {
                            own.conditions.push((n, span));
                        }
                    }
                    _ => at += 1,
                }
            }
            let plans = |all: Vec<(Vec<Cmd>, Vec<Src>)>, own: &After| {
                let one = |(cmds, spans): (Vec<Cmd>, Vec<Src>)| {
                    go_on()?;
                    planned(srv, src, cmds, &spans, each_filter.clone(), own)
                };
                all.into_iter().map(one).collect::<EsResult<Vec<_>>>()
            };
            let alone = After {
                known: after.known.clone(),
                ..After::default()
            };
            let made = if own.conditions.is_empty() && (after.conditions.is_empty() || at < rest.len()) {
                plans(all, &alone)?
            } else {
                // (what is wrong with one in itself is told of as it stands after all of them)
                let known = after.known.borrow().get(&id).cloned();
                let known = match known {
                    Some(k) => k,
                    None => {
                        let mut without = Missing::new();
                        let made = plans(all.clone(), &alone)?;
                        let (cols, _) = united(made.into_iter().map(|p| p.0).collect(), &mut without);
                        let k = Rc::new((cols, without));
                        after.known.borrow_mut().insert(id, k.clone());
                        k
                    }
                };
                let (cols, without) = &*known;
                let cx = Ctx {
                    src,
                    missing: without,
                    place: Place::Row,
                    from: spans[0],
                };
                for (n, _) in &own.conditions {
                    search::only_score(&cx, n, cols)?;
                    condition(&cx, n, cols)?;
                }
                search::put_off();
                own.cols = cols.iter().map(|c| c.name.clone()).collect();
                own.cols.extend(after.cols.iter().cloned());
                // (with nothing between them, the searches around this query are those of its own queries, too)
                passed = at == rest.len();
                if passed {
                    own.conditions.extend(after.conditions.iter().cloned());
                }
                plans(all, &own)?
            };
            let mut plans = Vec::with_capacity(made.len());
            for (mut p, limits) in made {
                limited |= limits;
                s.p.notes.append(&mut p.notes);
                s.p.failed.join(std::mem::take(&mut p.failed));
                plans.push(p);
            }
            (s.cols, s.p.arms) = united(plans, &mut missing);
            for c in &mut s.cols {
                c.field = Some(search::Indexed {
                    name: c.name.as_str().into(),
                    how: search::Known::United,
                });
            }
            s.p.row = vec![V::Null; s.cols.len()];
            s.p.arms_only = true;
            s.p.arm_unions = s.cols.iter().map(|c| c.union.is_some()).collect();
        }
        Some(Cmd::Row(fields)) => {
            let cx = Ctx {
                src,
                missing: &missing,
                place: Place::Row,
                from: spans[0],
            };
            let mut w = Warnings::default();
            let calls = search::calls(&Cmd::Row(fields.clone()));
            for f in fields {
                crate::util::paced(1 + s.cols.len());
                let (e, t) = cx.compile(&f.expr, &s.cols)?;
                if t.span() {
                    return Err(cx.err(
                        &f.expr,
                        format!("cannot use [{}] directly in a row assignment", cx.text(&f.expr)),
                    ));
                }
                let v = eval(&e, &s.p.row, &mut w);
                let name = column_name(src, &f);
                if let Some(i) = s.cols.iter().position(|c| c.name == name) {
                    s.cols.remove(i);
                    s.p.row.remove(i);
                }
                let fixed = w.of.is_empty().then(|| v.copy());
                s.cols.push(Col {
                    fixed,
                    ..Col::new(name, t)
                });
                s.p.row.push(v);
            }
            s.p.failed = w;
            calls.check(&cx, spans[0], &[], &s.cols, false)?;
        }
        Some(Cmd::ShowInfo) => {
            for (name, v) in crate::api::build_facts(srv) {
                s.cols.push(Col::new(name, Ty::Keyword));
                s.p.row.push(V::S(v));
            }
        }
        _ => return Err(unsupported("query without a source command")),
    }
    let cx = Ctx {
        src,
        missing: &missing,
        place: Place::Row,
        from: spans[0],
    };
    // columns made by EVAL
    let mut evals = 0;
    // the last LIMIT so far, and what must not come after one
    let mut last_limit: Option<Src> = None;
    let mut late: Vec<String> = Vec::new();
    // (those of the query around this one stand for themselves: they may come after what they could not, else)
    let own = rest.len();
    if !after.conditions.is_empty() && !passed {
        let absent = |n: &String| Field {
            name: Some(n.clone()),
            expr: Node {
                ast: Ast::Val(V::Null, Ty::Null),
                at: 0,
                end: 0,
            },
            at: 0,
            end: 0,
            from: 0,
            to: 0,
            filter: None,
        };
        rest.push((Cmd::Eval(after.cols.iter().map(absent).collect()), spans[0]));
        let conditions = after.conditions.iter().map(|(n, at)| (Cmd::Where(n.clone()), *at));
        rest.extend(conditions);
    }
    for (k, (cmd, span)) in rest.into_iter().enumerate() {
        go_on()?;
        let calls = search::calls(&cmd);
        let had = match calls {
            search::Calls::None => vec![],
            _ => s.cols.clone(),
        };
        let word = search::word(&cmd);
        match (&cmd, last_limit) {
            (Cmd::Limit(_) | Cmd::LimitBy(..), _) => last_limit = Some(span),
            (Cmd::InlineStats(..), Some(limit)) => {
                // (it is told of once for each of these: a long one in part)
                let text = |s: Src| {
                    let t = &src[s.at as usize..s.end as usize];
                    t.char_indices().nth(Warnings::SHOWN).map_or(t, |(i, _)| &t[..i])
                };
                let (l, c) = line_col(src, span.at as usize);
                let (ll, Column(lc, _)) = line_col(src, limit.at as usize);
                late.push(format!(
                    "line {l}:{c}: INLINE STATS cannot be used after an explicit or implicit LIMIT command, but was [{}] after [{}] [@{ll}:{lc}]",
                    text(span),
                    text(limit)
                ));
            }
            _ => {}
        }
        match cmd {
            Cmd::Where(n) => {
                search::only_score(&cx, &n, &s.cols)?;
                let e = condition(&cx, &n, &s.cols)?;
                s.filter(e);
            }
            Cmd::Absent(names) => {
                for (name, at) in names {
                    let Some((name, ty)) = METADATA.iter().find(|m| m.0 == name) else {
                        return Err(verification(src, at, format!("Unresolved metadata pattern [{name}]")));
                    };
                    if !s.cols.iter().any(|c| c.name == *name) {
                        s.eval(E::Lit(V::Null), name.to_string(), *ty);
                    }
                }
            }
            Cmd::Eval(fields) if k == own => {
                // (a column that only the others have)
                for name in fields.into_iter().filter_map(|f| f.name) {
                    if !s.cols.iter().any(|c| c.name == name) && name != NO_FIELDS {
                        s.eval(E::Lit(V::Null), name, Ty::Null);
                    }
                }
            }
            Cmd::Eval(fields) => {
                for f in fields {
                    evals += 1;
                    if evals > MAX_EVALS {
                        return Err(unsupported(format!("more than [{MAX_EVALS}] fields in EVAL")));
                    }
                    let (e, t) = cx.compile(&f.expr, &s.cols)?;
                    if t.span() {
                        return Err(not_a_column(src, f.at, t, &src[f.from..f.to]));
                    }
                    s.eval(e, column_name(src, &f), t);
                }
            }
            Cmd::Stats(aggs, by) => {
                let mut g = grouped(&cx, &s.cols, &aggs, &by)?;
                // (a condition of all of them is one of the rows)
                let common = aggs.first().and_then(|f| f.filter.as_ref());
                if let Some(c) = common.filter(|_| by.is_empty()) {
                    let every = |f: &Field| f.filter.as_ref().is_some_and(|x| same(x, c));
                    if aggs.iter().all(every) {
                        s.filter(condition(&cx, c, &s.cols)?);
                        g.aggs.iter_mut().for_each(|a| a.filter = None);
                    }
                }
                if std::mem::replace(&mut s.pushable, false) {
                    let native: Option<Vec<(AggKind, Option<E>)>> = g
                        .aggs
                        .iter()
                        .map(|a| match (&a.args[..], &a.filter) {
                            ([], None) => Some((a.kind, None)),
                            ([e], None) => inline_src(e, &s.origins, s.fields()).map(|x| (a.kind, Some(fold(x)))),
                            _ => None,
                        })
                        .collect();
                    let keys: Option<Vec<E>> = (g.keys.iter())
                        .map(|g| inline_src(g, &s.origins, s.fields()).map(fold))
                        .collect();
                    match (native, keys) {
                        (Some(a), Some(k)) => s.p.native.stats = Some((a, k)),
                        _ => s.p.native.opaque = true,
                    }
                }
                s.p.steps.push(Step::Stats(g.aggs.clone(), g.keys.clone()));
                let count = g.aggs.len();
                s.grouped_columns(g, count, 0, vec![], vec![]);
            }
            Cmd::InlineStats(aggs, by) => {
                s.closed();
                let g = grouped(&cx, &s.cols, &aggs, &by)?;
                let before = s.cols.len();
                let new: std::collections::HashSet<&str> = (g.outs.iter().map(|o| o.1.as_str()))
                    .chain(g.key_cols.iter().map(|c| c.name.as_str()))
                    .collect();
                let keep: Vec<usize> = (0..before)
                    .filter(|&i| !new.contains(s.cols[i].name.as_str()))
                    .collect();
                let cols = keep.iter().map(|&i| s.cols[i].clone()).collect();
                drop(new);
                let outs: Vec<E> = g.outs.iter().map(|o| o.0.clone()).collect();
                s.p.steps.push(Step::Inline(g.aggs.clone(), g.keys.clone(), outs));
                let count = g.outs.len();
                let outs = g.outs.into_iter().enumerate();
                let g = Grouped {
                    outs: outs.map(|(i, (_, name, ty))| (E::Col(i), name, ty)).collect(),
                    ..g
                };
                s.grouped_columns(g, count, before, keep, cols);
            }
            Cmd::Sort(orders) => {
                let mut keys = Vec::new();
                for o in orders {
                    let (e, t) = cx.compile(&o.expr, &s.cols)?;
                    if t.spatial() || t.grid() || t.span() || matches!(t, Ty::Source | Ty::DateRange | Ty::Flattened) {
                        return Err(cx.err(&o.expr, format!("cannot sort on {}", t.name())));
                    }
                    keys.push((e, o.desc, o.nulls_first));
                }
                if std::mem::replace(&mut s.pushable, false) {
                    let inl: Option<Vec<(E, bool, bool)>> = keys
                        .iter()
                        .map(|(e, d, n)| inline_src(e, &s.origins, s.fields()).map(|x| (fold(x), *d, *n)))
                        .collect();
                    match inl {
                        Some(k) => s.p.native.sort = Some(k),
                        None => s.p.native.opaque = true,
                    }
                }
                s.p.steps.push(Step::Sort(keys));
            }
            Cmd::Limit(n) => {
                s.cols.iter_mut().for_each(|c| c.kept = None);
                if s.pushable {
                    s.p.native.limit_first = true;
                }
                limited = true;
                s.p.steps.push(Step::Limit(n));
            }
            Cmd::LimitBy(n, exprs) => {
                // (rows are counted per group in their order: nothing after it can be pushed below it)
                s.closed();
                s.cols.iter_mut().for_each(|c| c.kept = None);
                let mut keys = Vec::with_capacity(exprs.len());
                for x in &exprs {
                    let (e, t) = cx.at(Place::Key).compile(x, &s.cols)?;
                    if t.span() {
                        return Err(cx.err(
                            x,
                            format!("cannot group by on [{}] type for grouping [{}]", t.name(), cx.text(x)),
                        ));
                    }
                    keys.push(e);
                }
                s.p.steps.push(Step::LimitBy(n, keys));
            }
            Cmd::Keep(names) => {
                // (a column stands where the last name that matches it puts it, its own name before a pattern)
                let mut place: Vec<Option<(u8, usize)>> = vec![None; s.cols.len()];
                let by_name = Names::of(&s.cols);
                // (the first one that is not there is told of)
                if let Some((n, at)) = names.iter().find(|(n, _)| !n.contains(STAR) && !by_name.has(n)) {
                    return Err(verification(src, *at, unknown_column(n, &s.cols)));
                }
                let last: HashMap<&str, usize> = names.iter().enumerate().map(|(k, (n, _))| (n.as_str(), k)).collect();
                for (k, (n, at)) in names.iter().enumerate() {
                    if last.get(n.as_str()) != Some(&k) {
                        continue;
                    }
                    let rank = match n.as_str() {
                        "\u{1}" => 2,
                        n if n.contains(STAR) => 1,
                        _ => 0,
                    };
                    let put = |i: usize| {
                        if place[i].is_none_or(|(r, _)| r >= rank) {
                            place[i] = Some((rank, k));
                        }
                    };
                    if !by_name.each(n, put)? && n != "\u{1}" {
                        return Err(no_match(src, *at, n));
                    }
                }
                let mut keep: Vec<usize> = (0..s.cols.len()).filter(|&i| place[i].is_some()).collect();
                keep.sort_by_key(|&i| place[i].map(|p| p.1));
                s.project(keep);
            }
            Cmd::Drop(names) => {
                let mut dropped = vec![false; s.cols.len()];
                let by_name = Names::of(&s.cols);
                let mut had = std::collections::HashSet::new();
                for (n, at) in &names {
                    if !had.insert(n.as_str()) {
                        continue;
                    }
                    if !by_name.each(n, |i| dropped[i] = true)? {
                        return Err(match n.contains(STAR) {
                            true => no_match(src, *at, n),
                            false => verification(src, *at, unknown_column(n, &s.cols)),
                        });
                    }
                }
                s.project((0..dropped.len()).filter(|&i| !dropped[i]).collect());
            }
            Cmd::Rename(pairs) => {
                let mut gone: HashMap<String, String> = HashMap::new();
                for ((old, at), (new, _)) in pairs {
                    crate::util::paced(1 + 3 * s.cols.len());
                    let Some(i) = s.cols.iter().position(|c| c.name == old) else {
                        return Err(verification(
                            src,
                            at,
                            match gone.get(&old) {
                                Some(to) => format!(
                                    "Column [{old}] renamed to [{to}] and is no longer available [{old} AS {new}]"
                                ),
                                None => unknown_column(&old, &s.cols),
                            },
                        ));
                    };
                    if old == new {
                        continue;
                    }
                    let lacks = s.cols[i].lacks(&missing).cloned();
                    if let Some(why) = lacks.as_ref().and_then(|l| l.told(&old)) {
                        return Err(verification(src, at, why));
                    }
                    s.cols[i].lacks = lacks.map(Arc::new);
                    if let Some(j) = s.cols.iter().position(|c| c.name == new) {
                        s.cols[i].name = new.clone();
                        s.project((0..s.cols.len()).filter(|&k| k != j).collect());
                    } else {
                        s.cols[i].name = new.clone();
                    }
                    s.cols.iter_mut().filter(|c| c.name == new).for_each(|c| {
                        c.width = None;
                        if let Some(f) = c.field.as_mut().filter(|f| f.how == search::Known::Own) {
                            f.how = search::Known::Renamed;
                        }
                        if c.ty == Ty::Unsupported {
                            c.union = None;
                        }
                    });
                    gone.insert(old, new);
                }
            }
            Cmd::MvExpand(name, at) => {
                s.closed();
                let Some(i) = s.cols.iter().position(|c| c.name == name) else {
                    return Err(verification(src, at, unknown_column(&name, &s.cols)));
                };
                s.settled(&cx, i)?;
                s.cols[i].fixed = None;
                s.cols[i].same = next_same();
                s.cols[i].field = None;
                s.cols[i].kept = None;
                s.p.steps.push(Step::Expand(i));
            }
            Cmd::Dissect(input, pattern, at, between) => {
                let invalid = |why: String| parsing(src, at, why);
                if let Some(k) = pattern.find("%{*").or(pattern.find("%{&")) {
                    let key = pattern[k..].split_inclusive('}').next().unwrap_or("");
                    return Err(invalid(format!(
                        "Reference keys not supported in dissect patterns: [{key}]"
                    )));
                }
                let pattern = crate::dissect::Dissect::parse(&pattern)
                    .map_err(|_| invalid(format!("Invalid pattern for dissect: [{pattern}]")))?;
                let names = pattern.names();
                s.dig(&cx, span, &input, "Dissect", Dug::Dissect(pattern, between, names))?;
            }
            Cmd::Grok(input, patterns, at) => {
                let mut all = Vec::with_capacity(patterns.len());
                let mut names: Vec<(String, Ty)> = Vec::new();
                for pattern in &patterns {
                    let g = crate::grok::Grok::compile(pattern, &Default::default())
                        .map_err(|why| parsing(src, at, format!("Invalid pattern [{pattern}] for grok: {why}")))?;
                    for (name, typ) in g.fields() {
                        let ty = match typ {
                            Some("int") => Ty::Integer,
                            Some("long") => Ty::Long,
                            Some("double" | "float") => Ty::Double,
                            Some("boolean") => Ty::Boolean,
                            _ => Ty::Keyword,
                        };
                        match names.iter().find(|(n, _)| n == name) {
                            Some((_, t)) if *t != ty => {
                                return Err(parsing(
                                    src,
                                    at,
                                    format!("Invalid GROK pattern [{pattern}]: the attribute [{name}] is defined multiple times with different types"),
                                ))
                            }
                            Some(_) => {}
                            None => names.push((name.to_string(), ty)),
                        }
                    }
                    all.push(g);
                }
                names.sort_by(|a, b| a.0.cmp(&b.0));
                s.dig(&cx, span, &input, "Grok", Dug::Grok(all, names))?;
            }
            Cmd::From(..) | Cmd::Row(_) | Cmd::Union(..) | Cmd::ShowInfo => {
                return Err(unsupported("a source command after the first"))
            }
        }
        calls.check(&cx, span, &before, &had, k >= own)?;
        if let Some(e) = search::put_off() {
            return Err(e);
        }
        if k != own {
            before.push(word);
        }
    }
    if !late.is_empty() {
        late.reverse();
        let many = if late.len() == 1 { "" } else { "s" };
        return Err(EsError::new(
            400,
            "verification_exception",
            format!("Found {} problem{many}\n{}", late.len(), late.join("\n")),
        ));
    }
    for i in 0..s.cols.len() {
        s.settled(&cx, i)?;
    }
    s.p.cols = s.cols;
    s.p.missing = missing;
    // (those pushed only spare rows: a search takes no more conditions than that, and the steps have them all)
    let needed = s.p.filter[..asked_first].iter().chain(&s.p.searches.all);
    let mut count: usize = needed.map(clauses).sum();
    let mut at = 0;
    s.p.filter.retain(|q| {
        at += 1;
        let n = if at > asked_first { clauses(q) } else { 0 };
        let fits = count + n <= crate::query::limits::MAX_CLAUSE_COUNT || n == 0;
        count += if fits { n } else { 0 };
        fits
    });
    search::settle(&mut s.p)?;
    Ok((s.p, limited))
}

fn no_match(src: &str, at: usize, pattern: &str) -> EsError {
    verification(
        src,
        at,
        format!("No matches found for pattern [{}]", pattern.replace(STAR, "*")),
    )
}

impl Planning {
    /// `DISSECT` and `GROK`: their columns come last.
    fn dig(&mut self, cx: &Ctx, at: Src, input: &Node, what: &str, dug: Dug) -> EsResult<()> {
        self.closed();
        let (e, t) = cx.compile(input, &self.cols)?;
        if !(t.string() || t == Ty::Null) {
            return Err(cx.err(
                input,
                format!(
                    "{what} only supports KEYWORD or TEXT values, found expression [{}] type [{}]",
                    cx.text(input),
                    t.name().to_uppercase()
                ),
            ));
        }
        let names = dug.names();
        let new = names.len();
        self.cols.extend(names.into_iter().map(|(name, ty)| Col::new(name, ty)));
        self.p.steps.push(Step::Dig(e, dug, at));
        self.hide(new);
        Ok(())
    }
}

/// The columns by name, for `KEEP` and `DROP` with many names.
struct Names {
    by: crate::btree::BTreeMap<String, Vec<usize>>,
    /// The bytes of names that were compared with patterns.
    seen: std::cell::Cell<usize>,
}

impl Names {
    fn of(cols: &[Col]) -> Names {
        let mut by: crate::btree::BTreeMap<String, Vec<usize>> = Default::default();
        for (i, c) in cols.iter().enumerate() {
            by.entry(c.name.clone()).or_default().push(i);
        }
        Names {
            by,
            seen: Default::default(),
        }
    }

    fn has(&self, name: &str) -> bool {
        self.by.contains_key(name)
    }

    /// Gives `f` the columns that `pattern` matches; whether there are any.
    fn each(&self, pattern: &str, mut f: impl FnMut(usize)) -> EsResult<bool> {
        /// About a second of comparing.
        const MOST: usize = 1 << 30;
        let Some(star) = pattern.find(STAR) else {
            let found = self.by.get(pattern);
            found.into_iter().flatten().for_each(|&i| f(i));
            return Ok(found.is_some());
        };
        let start = &pattern[..star];
        let from = (std::ops::Bound::Included(start), std::ops::Bound::Unbounded);
        let mut any = false;
        for (name, at) in self.by.range::<str, _>(from).take_while(|(n, _)| n.starts_with(start)) {
            let seen = self.seen.get() + name.len() + pattern.len() + 32;
            self.seen.set(seen);
            if seen > MOST {
                return Err(EsError::illegal(
                    "too many patterns of column names for this many columns",
                ));
            }
            if wildcard(pattern, name) {
                at.iter().for_each(|&i| f(i));
                any = true;
            }
        }
        Ok(any)
    }
}

fn wildcard(pattern: &str, name: &str) -> bool {
    if !pattern.contains(STAR) {
        return pattern == name;
    }
    let parts: Vec<&str> = pattern.split(STAR).collect();
    let mut rest = name;
    for (i, part) in parts.iter().enumerate() {
        if i == 0 {
            match rest.strip_prefix(part) {
                Some(r) => rest = r,
                None => return false,
            }
        } else if i == parts.len() - 1 {
            return rest.ends_with(part);
        } else {
            match rest.find(part) {
                Some(at) => rest = &rest[at + part.len()..],
                None => return false,
            }
        }
    }
    true
}

/// The groups of a `STATS`: the keys of each and what its aggregates keep.
#[derive(Default)]
struct Groups {
    by: HashMap<String, usize>,
    all: Vec<(Vec<V>, Vec<AggState>)>,
}

impl Groups {
    /// The most groups one row can be in.
    const MOST: usize = 1 << 20;

    fn state(aggs: &[Agg]) -> Vec<AggState> {
        crate::memgov::made(aggs.len() * std::mem::size_of::<AggState>() + 64, "esql");
        aggs.iter().map(|_| AggState::default()).collect()
    }

    /// Calls `f` with the keys of every group a row with these keys is in: one for each of the values of a key.
    fn each(keys: &[V], mut f: impl FnMut(&[V])) {
        if !keys.iter().any(|k| matches!(k, V::M(_))) {
            return f(keys);
        }
        let of: Vec<Vec<&V>> = keys
            .iter()
            .map(|k| match k {
                V::M(all) => {
                    let mut seen = std::collections::HashSet::new();
                    all.iter().filter(|v| seen.insert(group_key(v))).collect()
                }
                one => vec![one],
            })
            .collect();
        let many = of.iter().try_fold(1usize, |n, k| n.checked_mul(k.len()));
        if many.is_none_or(|n| n > Self::MOST) {
            crate::memgov::raise(EsError::illegal(format!(
                "the values of the grouping keys of a row make more than [{}] groups",
                Self::MOST
            )));
        }
        let mut at = vec![0; keys.len()];
        loop {
            crate::util::paced(1);
            let one: Vec<V> = at.iter().zip(&of).map(|(i, k)| k[*i].copy()).collect();
            f(&one);
            // (the last key changes first)
            let mut k = at.len();
            loop {
                if k == 0 {
                    return;
                }
                k -= 1;
                at[k] += 1;
                if at[k] < of[k].len() {
                    break;
                }
                at[k] = 0;
            }
        }
    }

    fn add(&mut self, aggs: &[Agg], groups: &[E], row: &[V], w: &mut Warnings) {
        let keys: Vec<V> = groups.iter().map(|g| eval(g, row, w)).collect();
        Self::each(&keys, |keys| {
            crate::util::paced(4 + aggs.len());
            let key = group_keys(keys);
            let next = self.all.len();
            let i = *self.by.entry(key).or_insert(next);
            if i == next {
                self.all.push((keys.iter().map(V::copy).collect(), Self::state(aggs)));
            }
            for (a, st) in aggs.iter().zip(self.all[i].1.iter_mut()) {
                a.add(st, row, w);
            }
        });
    }

    /// The aggregates of every group, with its keys.
    fn results(self, aggs: &[Agg], grouped: bool, w: &mut Warnings) -> Vec<(Vec<V>, Vec<V>)> {
        let mut all = self.all;
        if all.is_empty() && !grouped {
            all.push((vec![], Self::state(aggs)));
        }
        all.into_iter()
            .inspect(|_| crate::util::paced(4 + aggs.len()))
            .map(|(keys, st)| (aggs.iter().zip(st).map(|(a, s)| a.result(s, w)).collect(), keys))
            .collect()
    }
}

/// What a step keeps between rows.
enum State {
    None,
    /// rows passed by `LIMIT` so far
    Taken(usize),
    /// rows passed by `LIMIT ... BY`, per group
    PerGroup(HashMap<String, usize>),
    Groups(Groups),
    /// `INLINE STATS`: the rows wait for the groups
    Inline(Groups, Vec<Vec<V>>),
    Rows(Vec<Vec<V>>),
    /// the columns that are another one again ([`repeated`])
    Places(Vec<(usize, usize)>),
}

/// Rows flowing through the steps. The steps that need all of their rows first keep them; [`Exec::finish`] lets them go
/// on from there.
struct Exec<'a> {
    steps: &'a [Step],
    states: Vec<State>,
    /// the steps before this one get no more rows: a `LIMIT` after them is full
    full: usize,
    out: Vec<Vec<V>>,
    done: bool,
    w: Warnings,
    emitted: u64,
    /// rows handled, and why no more are taken (the memory of the server)
    handled: usize,
    refused: Option<EsError>,
    /// rows on their way, and the steps they go to
    work: Vec<(usize, Vec<V>)>,
    /// what takes the rows instead of `out`; `false`: no more
    sink: Option<Sink<'a>>,
    /// who may want no more rows, and is told how many there were
    watched: Option<Arc<crate::asyncs::Watched>>,
}

type Sink<'a> = &'a mut dyn FnMut(Vec<V>) -> bool;

/// The rows of a query, the warnings, and how many rows its steps gave.
type Finished = (Vec<Vec<V>>, Warnings, u64);

impl<'a> Exec<'a> {
    fn new(steps: &'a [Step]) -> Self {
        let state = |s: &Step| match s {
            Step::Limit(_) => State::Taken(0),
            Step::LimitBy(..) => State::PerGroup(HashMap::new()),
            Step::Stats(..) => State::Groups(Groups::default()),
            Step::Inline(..) => State::Inline(Groups::default(), vec![]),
            Step::Sort(_) => State::Rows(vec![]),
            Step::Project(keep) => State::Places(repeated(keep)),
            _ => State::None,
        };
        Exec {
            steps,
            states: steps.iter().map(state).collect(),
            full: 0,
            out: vec![],
            done: false,
            w: Warnings::default(),
            emitted: 0,
            handled: 0,
            refused: None,
            work: vec![],
            sink: None,
            watched: crate::asyncs::watched(),
        }
    }

    /// The first step that needs all of its rows.
    fn blocking(&self) -> usize {
        self.steps.iter().position(Step::blocks).unwrap_or(self.steps.len())
    }

    /// Pushes one row of the source through the steps.
    fn push(&mut self, row: Vec<V>) {
        if self.done {
            return;
        }
        if let Some(w) = &self.watched {
            use std::sync::atomic::Ordering::Relaxed;
            let values = row.iter().filter(|v| !v.is_null()).count();
            w.documents.fetch_add(1, Relaxed);
            w.values.fetch_add(values as u64, Relaxed);
        }
        self.feed(0, row);
        // (asked behind it: each row that was counted has gone through)
        self.is_stopped();
    }

    /// Whether the source is to read no more. What the steps have of it by now they bring to an end.
    fn is_stopped(&mut self) -> bool {
        let stopped = self.watched.as_ref().is_some_and(|w| w.stopped());
        self.done |= stopped;
        stopped
    }

    /// Gives a row to the step `at` and to those after it.
    fn feed(&mut self, at: usize, row: Vec<V>) {
        self.work.push((at, row));
        while let Some((at, row)) = self.work.pop() {
            if at < self.full {
                continue;
            }
            self.handled += 1;
            crate::util::paced(8);
            if self.handled.is_multiple_of(16) {
                if let Err(e) = go_on() {
                    (self.done, self.refused) = (true, Some(e));
                    self.work.clear();
                    return;
                }
            }
            self.through(at, row);
        }
    }

    fn through(&mut self, at: usize, mut row: Vec<V>) {
        let steps = self.steps;
        for (i, step) in steps.iter().enumerate().skip(at) {
            match (step, &mut self.states[i]) {
                (Step::Eval(es), _) => {
                    for e in es {
                        let v = eval(e, &row, &mut self.w);
                        row.push(v);
                    }
                }
                (Step::Where(e), _) => {
                    if !matches!(eval(e, &row, &mut self.w), V::B(true)) {
                        return;
                    }
                }
                (Step::Score(c, e), _) => row[*c] = eval(e, &row, &mut self.w),
                (Step::Project(keep), State::Places(again)) => row = project(row, keep, again),
                (Step::Limit(n), State::Taken(taken)) => {
                    if *taken < *n {
                        *taken += 1;
                    } else {
                        self.fill(i);
                        return;
                    }
                    if *taken == *n {
                        self.fill(i);
                    }
                }
                (Step::LimitBy(n, keys), State::PerGroup(groups)) => {
                    if !within_group(groups, *n, keys, &row, &mut self.w) {
                        return;
                    }
                }
                (Step::Expand(c), _) => {
                    if let V::M(all) = &mut row[*c] {
                        let all = std::mem::take(all);
                        crate::util::paced(all.len() * row.len());
                        crate::memgov::made(all.len() * (row.iter().map(V::heap).sum::<usize>() + 32), "esql");
                        // (the last of them is taken first from the end)
                        for v in all.into_iter().rev() {
                            let mut one = row.clone();
                            one[*c] = v;
                            self.work.push((i + 1, one));
                        }
                        return;
                    }
                }
                (Step::Dig(e, dug, at), _) => {
                    let v = eval(e, &row, &mut self.w);
                    crate::util::paced(v.heap());
                    let mut found = vec![Vec::new(); dug.names().len()];
                    let mut each = v.each().iter();
                    if let Err(t) = each.try_for_each(|v| dug.apart(fun::text(v), &mut found)) {
                        self.w.failed(*at, t);
                        found.iter_mut().for_each(Vec::clear);
                    }
                    row.extend(found.into_iter().map(V::many));
                }
                (Step::Stats(aggs, keys), State::Groups(g)) => {
                    self.emitted += 1;
                    return g.add(aggs, keys, &row, &mut self.w);
                }
                (Step::Inline(aggs, keys, _), State::Inline(g, rows)) => {
                    self.emitted += 1;
                    g.add(aggs, keys, &row, &mut self.w);
                    return rows.push(row);
                }
                (Step::Sort(keys), State::Rows(rows)) => {
                    self.emitted += 1;
                    rows.push(row);
                    // a sort followed by a limit keeps only the best rows
                    let next = steps[i + 1..].iter().find(|s| !matches!(s, Step::Project(_)));
                    if let Some(Step::Limit(n)) = next {
                        if rows.len() > 2 * n.max(&1) + 1024 {
                            sort_rows(rows, keys, &mut self.w);
                            rows.truncate(*n);
                        }
                    }
                    return;
                }
                _ => unreachable!("a step has the state made for it"),
            }
        }
        self.emitted += 1;
        match &mut self.sink {
            None => self.out.push(row),
            Some(give) => {
                if !give(row) {
                    self.fill(steps.len());
                }
            }
        }
    }

    /// The `LIMIT` at `i` takes no more rows.
    fn fill(&mut self, i: usize) {
        self.full = self.full.max(i + 1);
        // (what comes before the first step that waits for its rows is the source)
        self.done = true;
    }

    /// Ends the input: the steps that kept their rows give them on, one after the other.
    fn finish(self) -> EsResult<Finished> {
        self.finish_from(0)
    }

    /// Ends the input with the rows the first blocking step gives, computed elsewhere (the native executor's
    /// `STATS`): runs everything after that step on them.
    fn finish_with(mut self, rows: Vec<Vec<V>>) -> EsResult<Finished> {
        let stop = self.blocking();
        for r in rows {
            self.feed(stop + 1, r);
        }
        self.finish_from(stop + 1)
    }

    fn finish_from(mut self, first: usize) -> EsResult<Finished> {
        let steps = self.steps;
        for (i, step) in steps.iter().enumerate().skip(first) {
            // (rows were left out: what there is would pass for the whole answer)
            if let Some(e) = self.refused {
                return Err(e);
            }
            go_on()?;
            match (step, std::mem::replace(&mut self.states[i], State::None)) {
                (Step::Stats(aggs, keys), State::Groups(g)) => {
                    for (mut row, keys) in g.results(aggs, !keys.is_empty(), &mut self.w) {
                        row.extend(keys);
                        self.feed(i + 1, row);
                    }
                }
                (Step::Inline(aggs, keys, outs), State::Inline(g, rows)) => {
                    let mut by: HashMap<String, usize> = HashMap::new();
                    let mut results: Vec<Vec<V>> = Vec::new();
                    for (mut row, keys) in g.results(aggs, !keys.is_empty(), &mut self.w) {
                        crate::util::paced(1);
                        by.insert(group_keys(&keys), results.len());
                        row.extend(keys);
                        results.push(outs.iter().map(|e| eval(e, &row, &mut self.w)).collect());
                    }
                    for mut row in rows {
                        if self.full > i {
                            break;
                        }
                        let of: Vec<V> = keys.iter().map(|k| eval(k, &row, &mut self.w)).collect();
                        let mut found: Vec<Vec<V>> = vec![vec![]; outs.len()];
                        Groups::each(&of, |keys| {
                            crate::util::paced(4);
                            if let Some(i) = by.get(&group_keys(keys)) {
                                for (f, v) in found.iter_mut().zip(&results[*i]) {
                                    f.extend(v.copy().into_each());
                                }
                            }
                        });
                        row.extend(found.into_iter().map(V::many));
                        row.extend(of);
                        self.feed(i + 1, row);
                    }
                }
                (Step::Sort(keys), State::Rows(mut rows)) => {
                    sort_rows(&mut rows, keys, &mut self.w);
                    for r in rows {
                        if self.full > i {
                            break;
                        }
                        self.feed(i + 1, r);
                    }
                }
                _ => {}
            }
        }
        match self.refused {
            Some(e) => Err(e),
            None => Ok((self.out, self.w, self.emitted)),
        }
    }
}

impl V {
    /// The values there are, moved.
    fn into_each(self) -> Vec<V> {
        match self {
            V::Null => vec![],
            V::M(all) => all,
            one => vec![one],
        }
    }
}

/// Of the columns `keep` those that are there before (one key may be two columns): their places, and those of the
/// first.
fn repeated(keep: &[usize]) -> Vec<(usize, usize)> {
    let mut first: HashMap<usize, usize> = HashMap::with_capacity(keep.len());
    let again = keep.iter().enumerate().filter_map(|(i, k)| {
        let at = *first.entry(*k).or_insert(i);
        (at != i).then_some((i, at))
    });
    again.collect()
}

/// The columns `keep` of a row, in that order; `again`: [`repeated`].
fn project(mut row: Vec<V>, keep: &[usize], again: &[(usize, usize)]) -> Vec<V> {
    let mut out: Vec<V> = (keep.iter())
        .map(|&k| std::mem::replace(&mut row[k], V::Null))
        .collect();
    for &(i, first) in again {
        out[i] = out[first].copy();
    }
    out
}

/// The bytes of an expression.
fn held(e: &E) -> usize {
    std::mem::size_of::<E>()
        + match e {
            E::Lit(v) => v.heap(),
            e => e.parts().into_iter().map(held).sum(),
        }
}

/// Counts the row in its group; `false`: the group already has its `n` rows.
fn within_group(groups: &mut HashMap<String, usize>, n: usize, keys: &[E], row: &[V], w: &mut Warnings) -> bool {
    let values: Vec<V> = keys.iter().map(|k| eval(k, row, w)).collect();
    let key = group_keys(&values);
    let seen = groups.entry(key).or_default();
    *seen += 1;
    *seen <= n
}

/// What a row is sorted by: of several values the least, or the greatest where the order is descending.
fn sort_key(v: V, desc: bool) -> V {
    let V::M(all) = v else { return v };
    let wanted = if desc {
        std::cmp::Ordering::Greater
    } else {
        std::cmp::Ordering::Less
    };
    all.into_iter()
        .reduce(|b, v| if cmp_v(&v, &b) == wanted { v } else { b })
        .unwrap_or(V::Null)
}

fn sort_rows(rows: &mut [Vec<V>], keys: &[(E, bool, bool)], w: &mut Warnings) {
    let mut keyed: Vec<(Vec<V>, usize)> = rows
        .iter()
        .enumerate()
        .map(|(i, r)| {
            crate::util::paced(1);
            let of = |(e, desc, _): &(E, bool, bool)| sort_key(eval(e, r, w), *desc);
            (keys.iter().map(of).collect(), i)
        })
        .collect();
    keyed.sort_by(|a, b| {
        crate::util::paced(1);
        for (k, (_, desc, nulls_first)) in keys.iter().enumerate() {
            let (x, y) = (&a.0[k], &b.0[k]);
            let o = match (x.is_null(), y.is_null()) {
                (true, true) => std::cmp::Ordering::Equal,
                (true, false) => {
                    if *nulls_first {
                        std::cmp::Ordering::Less
                    } else {
                        std::cmp::Ordering::Greater
                    }
                }
                (false, true) => {
                    if *nulls_first {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                }
                _ => {
                    let o = cmp_v(x, y);
                    if *desc {
                        o.reverse()
                    } else {
                        o
                    }
                }
            };
            if o != std::cmp::Ordering::Equal {
                return o;
            }
        }
        a.1.cmp(&b.1)
    });
    let order: Vec<usize> = keyed.into_iter().map(|(_, i)| i).collect();
    let copy: Vec<Vec<V>> = order.iter().map(|&i| std::mem::take(&mut rows[i])).collect();
    for (slot, r) in rows.iter_mut().zip(copy) {
        *slot = r;
    }
}

/// The key of an address of a query.
fn ip_of(s: &str) -> Result<String, String> {
    crate::ip::parse(s)
        .map(|a| crate::ip::key(&a))
        .ok_or_else(|| format!("'{s}' is not an IP string literal."))
}

/// The keyword of a `text` field that has all its values, which Elasticsearch reads instead, and the length from which
/// it leaves values out.
fn keyword_under<'a>(
    m: &'a crate::mapping::Mapping,
    f: &crate::mapping::FieldDef,
) -> Option<(&'a crate::mapping::FieldDef, usize)> {
    let is = |f: &crate::mapping::FieldDef, k: &str, default: bool| {
        let v = f.extra.get(k).map(|v| v == &J::Bool(true) || v == "true");
        v.unwrap_or(default)
    };
    if is(f, "store", false) {
        return None;
    }
    let start = format!("{}.", f.path);
    let subs = m
        .fields
        .range(start.clone()..)
        .take_while(|(n, _)| n.starts_with(&start));
    let mut subs = subs
        .map(|(_, k)| k)
        .filter(|k| k.source_path == f.path && k.type_name() == "keyword");
    let k = subs.find(|k| k.normalizer.is_none() && (is(k, "doc_values", true) || is(k, "store", false)))?;
    if !matches!(k.ty, crate::mapping::FType::Keyword { .. }) {
        return None;
    }
    is(k, "doc_values", true).then_some((k, k.longest()))
}

/// Whether a value of `_source` is one of the field only if the index has seen it as such, as Elasticsearch decides it: a
/// document older than the field, or than what the field asks of its values, has none. What leaves no trace in the index
/// (a text without norms, a field that is neither indexed nor has doc values, a shape) is as it was written.
fn seen_by_index(m: &crate::mapping::Mapping, name: &str, ty: Ty) -> bool {
    // (an empty text has no vectors)
    let Some(f) = m.get(name).filter(|f| !crate::semantic::is_semantic(f)) else {
        return false;
    };
    let is = |f: &crate::mapping::FieldDef, k: &str| f.extra.get(k).is_none_or(|v| v == &J::Bool(true) || v == "true");
    // (a text that has a keyword under it is that keyword)
    match ty {
        _ if ty.spatial() => false,
        // (a text that `ignore_above` leaves out is in `_source` only)
        Ty::Flattened if f.longest() < usize::MAX => false,
        Ty::Text if keyword_under(m, f).is_none() => is(f, "index") && is(f, "norms"),
        _ => is(f, "index") || is(f, "doc_values"),
    }
}

/// The values of a field in a document as the index has them: with `null_value`, `copy_to` and the parent of a
/// multi-field, after the normalizer, in the precision of its type, and several of them in the order of doc values.
fn field_value(r: &crate::present::Reader<'_>, name: &str, ty: Ty, src: &J) -> EsResult<V> {
    let Some(f) = r.mapping.get(name) else {
        return Ok(V::Null);
    };
    // the values as they were written
    let written = || {
        let mut raw = Vec::new();
        for path in crate::present::paths(r.mapping, f) {
            crate::hitfields::source_holders(src, path, &mut raw);
        }
        let mut flat = Vec::with_capacity(raw.len());
        for v in raw {
            match v {
                J::Array(all) => flat.extend(all),
                v => flat.push(v),
            }
        }
        flat.retain(|v| !v.is_null());
        flat
    };
    if ty == Ty::Flattened {
        return Ok(flattened(r, f, src));
    }
    if ty.spatial() {
        let mut raw = Vec::new();
        let null = f.null_value.as_ref().unwrap_or(&J::Null);
        for path in crate::present::paths(r.mapping, f) {
            crate::hitfields::source_holders_or(src, path, null, &mut raw);
        }
        let made = crate::fieldscript::of(f)
            .map(|def| crate::fieldscript::run(f, def, r.whole.unwrap_or(src), r.mapping, r.analyzers, r.index, false));
        let made = made.map(crate::fieldscript::or_none).unwrap_or_default();
        raw.extend(&made);
        let mut out = Vec::new();
        for v in raw {
            spatial_values(v, f, ty, &mut out)?;
        }
        return Ok(V::many(out));
    }
    let format = ty.instant().then_some("epoch_millis");
    // (a text has no doc values: those of a keyword under it, unless it leaves one out, or the words as written)
    let vals = match keyword_under(r.mapping, f).filter(|_| ty == Ty::Text) {
        Some((k, longest)) => {
            let long = |v: &&J| {
                v.as_str()
                    .is_some_and(|s| s.len() > longest && s.encode_utf16().count() > longest)
            };
            match longest < usize::MAX && written().iter().any(long) {
                true => crate::present::values(r, f, src, format, false),
                false => crate::present::values(r, k, src, format, true),
            }
        }
        None => crate::present::values(r, f, src, format, ty != Ty::Text),
    };
    let whole = |v: &J| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok()));
    let one = |v: J| -> Option<V> {
        Some(match (ty, v) {
            (_, J::Null) => return None,
            (Ty::Boolean, v) => V::B(v == J::Bool(true) || v == 1 || v == "true"),
            // (what is scaled is divided here, and multiplied by the reciprocal where columns are read)
            (Ty::Double, v) => V::D(match f.scaling {
                Some(k) => (v.as_f64()? * k).round() / k,
                None => v.as_f64()?,
            }),
            (Ty::Ip, J::String(s)) => V::S(ip_of(&s).ok()?),
            (Ty::Version, J::String(s)) => V::S(crate::version::key(&s)),
            (Ty::Keyword | Ty::Text, J::String(s)) => V::S(s),
            (Ty::Keyword | Ty::Text, v) => V::S(v.to_string()),
            (Ty::UnsignedLong, v) => V::U(v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))?),
            (Ty::DateNanos, v) => V::I(whole(&v)?.saturating_mul(1_000_000)),
            (_, v) => V::I(whole(&v)?),
        })
    };
    let mut out: Vec<V> = vals.into_iter().filter_map(one).collect();
    if ty == Ty::DateNanos {
        // (the columns keep milliseconds: what is past them is in the text)
        let texts = written();
        let null = f.null_value.as_ref();
        let read = |v: &J| {
            let s = v.as_str()?;
            let nanos = |s: &str| time::nanos(s, &crate::tz::Zone::UTC).ok();
            nanos(s).or_else(|| nanos(&s.replacen(' ', "T", 1)))
        };
        let mut exact: Vec<i64> = texts.iter().copied().chain(null).filter_map(read).collect();
        // (each value the index has is told more of by the text that is of the same millisecond)
        for v in &mut out {
            let V::I(kept) = v else { continue };
            let same = |n: &i64| n.div_euclid(1_000_000) == kept.div_euclid(1_000_000);
            if let Some(i) = exact.iter().position(same) {
                *kept = exact.swap_remove(i);
            }
        }
        out.sort_by(cmp_v);
    }
    Ok(V::many(out))
}

/// A `flattened` as its doc values have it: every key with the names of the objects around it, and the texts of its
/// values, in order and each once.
fn flattened(r: &crate::present::Reader<'_>, f: &crate::mapping::FieldDef, src: &J) -> V {
    use crate::btree::{BTreeMap, BTreeSet};
    type Keys = BTreeMap<String, BTreeSet<String>>;
    fn take(at: &mut String, v: &J, null: Option<&str>, out: &mut Keys) {
        let value = match v {
            J::Object(o) => {
                let up = at.len();
                for (k, v) in o {
                    if up > 0 {
                        at.push('.');
                    }
                    at.push_str(k);
                    take(at, v, null, out);
                    at.truncate(up);
                }
                return;
            }
            J::Array(a) => return a.iter().for_each(|v| take(at, v, null, out)),
            J::Null => match null {
                Some(null) => null.to_string(),
                None => return,
            },
            J::String(s) => s.clone(),
            v => v.to_string(),
        };
        crate::memgov::made(at.len() + value.len() + 2 * std::mem::size_of::<String>(), "esql");
        out.entry(at.clone()).or_default().insert(value);
    }
    let mut raw = Vec::new();
    for path in crate::present::paths(r.mapping, f) {
        crate::hitfields::source_holders(src, path, &mut raw);
    }
    let mut keys = Keys::new();
    for v in raw {
        // (only the leaves of an object have a key)
        if v.is_object() || v.is_array() {
            take(
                &mut String::new(),
                v,
                f.null_value.as_ref().and_then(J::as_str),
                &mut keys,
            );
        }
    }
    if keys.is_empty() {
        return V::Null;
    }
    let one = |all: BTreeSet<String>| match all.len() {
        1 => all.into_iter().next().map_or(J::Null, J::String),
        _ => J::Array(all.into_iter().map(J::String).collect()),
    };
    let object: serde_json::Map<String, J> = keys.into_iter().map(|(k, all)| (k, one(all))).collect();
    V::S(J::Object(object).to_string())
}

/// The points or shapes a value of `_source` stands for.
fn spatial_values(v: &J, f: &crate::mapping::FieldDef, ty: Ty, out: &mut Vec<V>) -> EsResult<()> {
    match v {
        J::Null => {}
        // (a point may be written as two numbers)
        J::Array(a) if ty == Ty::GeoShape || a.first().is_some_and(|x| !x.is_number()) => {
            for v in a {
                spatial_values(v, f, ty, out)?;
            }
        }
        v if ty == Ty::GeoPoint && crate::present::passed_over(f, v) => {}
        v if ty == Ty::GeoPoint => out.extend(
            crate::present::points_of(f, v)
                .into_iter()
                .map(|(lat, lon)| V::P(lat, lon)),
        ),
        v => match shape_of_source(v, crate::index::closes_rings(f)) {
            Some(sh) => out.push(V::Shape(sh.into())),
            // (it was ignored when the document came)
            None if f.ignore_malformed && crate::index::parse_shape(v, false, false).is_none() => {}
            None => {
                let name = &f.path;
                return Err(unsupported(format!(
                    "the geo_shape value of [{name}] is not supported in ES|QL by this server (only points, polygons, multipolygons and envelopes)"
                )));
            }
        },
    }
    Ok(())
}

/// A `geo_shape` source value (WKT or GeoJSON) as a shape.
fn shape_of_source(v: &J, close: bool) -> Option<Shape> {
    if let J::String(t) = v {
        return parse_wkt(t, close);
    }
    let ty = v.get("type")?.as_str()?.to_ascii_lowercase();
    let c = v.get("coordinates")?;
    let pt = |x: &J| -> Option<(f64, f64)> { Some((x.get(0)?.as_f64()?, x.get(1)?.as_f64()?)) };
    let ring = |x: &J| -> Option<Vec<(f64, f64)>> { x.as_array()?.iter().map(pt).collect() };
    let closed = |x: &J| -> Option<Vec<(f64, f64)>> {
        let mut r = ring(x)?;
        if close && r.first() != r.last() {
            r.push(r[0]);
        }
        Some(r)
    };
    let poly = |x: &J| -> Option<Rings> { x.as_array()?.iter().map(closed).collect() };
    Some(match ty.as_str() {
        "point" => {
            let (lon, lat) = pt(c)?;
            Shape::Point(lat, lon)
        }
        "polygon" => Shape::Polys(vec![poly(c)?]),
        "linestring" => Shape::Polys(vec![crate::geo::line_part(ring(c)?)]),
        "multilinestring" => Shape::Polys(
            c.as_array()?
                .iter()
                .map(|l| ring(l).map(crate::geo::line_part))
                .collect::<Option<_>>()?,
        ),
        "multipolygon" => Shape::Polys(c.as_array()?.iter().map(poly).collect::<Option<_>>()?),
        "envelope" => {
            let ((minx, maxy), (maxx, miny)) = (pt(c.get(0)?)?, pt(c.get(1)?)?);
            Shape::BBox(minx, maxx, maxy, miny)
        }
        _ => return None,
    })
}

thread_local! {
    /// The time zone of the query, when it is not that of UTC.
    static ZONE: std::cell::RefCell<Option<crate::tz::Zone>> = const { std::cell::RefCell::new(None) };
    /// The time of the query, which is one for all of it.
    static NOW: std::cell::RefCell<Option<i64>> = const { std::cell::RefCell::new(None) };
}

/// Calls `f` with the time zone of the query.
fn with_zone<R>(f: impl FnOnce(&crate::tz::Zone) -> R) -> R {
    let zone = ZONE.with_borrow(Clone::clone);
    f(zone.as_ref().unwrap_or(&crate::tz::Zone::UTC))
}

fn query_now() -> i64 {
    NOW.with_borrow(|n| *n).unwrap_or_else(now_ms)
}

/// The text of a single value of the type, as `TO_STRING` gives it.
fn text_of(v: &V, ty: Ty) -> String {
    let date = |ms: i64| with_zone(|z| crate::datemath::format_date(Some("strict_date_optional_time"), ms, z));
    match (v, ty) {
        (V::S(k), Ty::Ip) => crate::ip::key_text(k),
        (V::S(k), Ty::Version) => crate::version::text(k),
        (V::S(s), _) => s.clone(),
        (V::I(ms), Ty::Datetime) => date(*ms),
        (V::I(ns), Ty::DateNanos) => with_zone(|z| time::nanos_text(*ns, z)),
        (V::I(i), _) => i.to_string(),
        (V::U(u), _) => u.to_string(),
        (V::D(d), _) => jd(*d),
        (V::B(b), _) => b.to_string(),
        (V::P(lat, lon), _) => format!("POINT ({} {})", jd(*lon), jd(*lat)),
        (V::Shape(s), _) => s.wkt(),
        (V::Cell(c), _) => cell_text(ty, *c),
        (V::R(from, to), _) => format!("{}..{}", date(*from), date(*to)),
        (v, _) => parse::written_plain(v),
    }
}

fn render(v: &V, ty: Ty) -> J {
    if ty == Ty::Unsupported {
        return J::Null;
    }
    // (a point of a shape is written with some 40 characters)
    crate::memgov::made(v.heap() * if matches!(v, V::Shape(_)) { 3 } else { 1 }, "esql");
    match (v, ty) {
        (V::Null, _) => J::Null,
        (V::M(all), _) => J::Array(all.iter().map(|v| render(v, ty)).collect()),
        (V::S(s), Ty::Source | Ty::Flattened) => {
            crate::util::read_back(s.as_bytes(), "the source of a document").unwrap_or_else(|e| crate::memgov::raise(e))
        }
        (V::I(i), Ty::Integer | Ty::Long) => json!(i),
        (V::U(u), _) => json!(u),
        (V::B(b), _) => J::Bool(*b),
        (V::D(d), _) if d.is_finite() => json!(d),
        (V::D(d), _) => json!(match () {
            () if d.is_nan() => "NaN",
            () if *d < 0.0 => "-Infinity",
            () => "Infinity",
        }),
        (v, _) => J::String(text_of(v, ty)),
    }
}

/// What `METADATA` tells of a document.
fn meta_value(name: &str, hit: &J) -> V {
    let text = |v: &J| v.as_str().map_or(V::Null, |s| V::S(s.to_string()));
    match name {
        "_id" | "_index" => text(&hit[name]),
        "_version" => hit[name].as_i64().map_or(V::Null, V::I),
        "_source" => match &hit[name] {
            J::Null => V::Null,
            J::String(s) if s.starts_with(crate::util::raw_mark()) => V::S(s[crate::util::raw_mark().len()..].into()),
            v => V::S(v.to_string()),
        },
        // (no condition gives a score here)
        "_score" => V::D(0.0),
        _ => V::many(hit[name].as_array().into_iter().flatten().map(text).collect()),
    }
}

/// `_index_mode` of the documents of an index.
fn mode_of(index: &Index) -> V {
    let settings = Arc::clone(&index.settings.read().unwrap_or_else(|p| p.into_inner()));
    V::S(crate::tseries::mode(&settings).unwrap_or_else(|| "standard".into()))
}

/// serde_json's text of an answer.
fn json_bytes(v: &J) -> Vec<u8> {
    let mut out = crate::util::Counted::default();
    let _ = serde_json::to_writer(&mut out, v);
    out.into_vec()
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Whether the work goes on: there is memory for it, and the time of the request ([`crate::util::in_time`]) is not over.
/// Every loop over rows, segments or pages asks this or counts its steps with [`crate::util::paced`].
fn go_on() -> EsResult<()> {
    crate::util::in_time();
    crate::memgov::check_search("esql")
}

pub fn handle(srv: &Server, req: &crate::http::Request) -> EsResult<crate::http::Response> {
    handle_within(srv, req, std::time::Duration::from_secs(600))
}

/// [`handle`] for a query that may take so long.
pub(crate) fn handle_within(
    srv: &Server,
    req: &crate::http::Request,
    most: std::time::Duration,
) -> EsResult<crate::http::Response> {
    let end = std::time::Instant::now() + most;
    let done = crate::util::finished_by(end, || crate::search::until(end, || answer(srv, req)));
    done.filter(|_| std::time::Instant::now() < end).unwrap_or_else(|| {
        let reason = format!("the query took longer than [{}s]", most.as_secs());
        Err(EsError::new(429, "timeout_exception", reason))
    })
}

/// The rows of a search into the steps, as a scroll over the `_source` of all documents: for clusters with nodes that
/// have no [`rows`]. How many documents there were, and how many values.
fn scrolled(srv: &Server, p: &Plan, mut search: J, ex: &mut Exec) -> EsResult<(u64, u64)> {
    let Some((index, fields)) = &p.source else {
        return Ok((0, 0));
    };
    let plain = fields.len() - p.metas;
    let whole = search["_source"] == true;
    // (which fields the index has of a document is told with it: each is a named query that decides nothing)
    let cat = srv.cat().resolve(index, true)?;
    let named = |i: usize| format!("\u{0}{i}");
    let seen: Vec<bool> = (fields[..plain].iter())
        .map(|(n, _)| {
            let of = |m: &crate::mapping::Mapping| {
                let ty = m.get(n).map(|f| Ty::of_mapping(f.type_name()));
                ty.is_some_and(|ty| ty != Ty::Unsupported && seen_by_index(m, n, ty))
            };
            cat.iter().any(|i| of(&i.mapping()))
        })
        .collect();
    let there = |i: usize| {
        let name = &fields[i].0;
        let mut all = vec![json!({"exists": {"field": name}})];
        // (a keyword under a text has the value that stands for a null, too)
        for index in &cat {
            let m = index.mapping();
            let text = m.get(name).filter(|f| f.ty.is_text());
            if let Some((k, _)) = text.and_then(|f| keyword_under(&m, f)) {
                let k = json!({"exists": {"field": k.path}});
                if !all.contains(&k) {
                    all.push(k);
                }
            }
        }
        json!({"bool": {"should": all, "_name": named(i)}})
    };
    let asked: Vec<J> = (0..plain).filter(|&i| seen[i]).map(there).collect();
    if !asked.is_empty() {
        let groups: Vec<J> = asked
            .chunks(500)
            .map(|c| json!({"bool": {"should": c, "must": {"match_all": {}}}}))
            .collect();
        let main = match search["query"].take() {
            J::Null => json!({"match_all": {}}),
            q => q,
        };
        search["query"] = json!({"bool": {"filter": main, "should": groups}});
    }
    let (mut documents, mut values) = (0, 0);
    // the indices by name, and what of a document the fields are read from
    let indices: HashMap<String, (Arc<Index>, Arc<crate::mapping::Mapping>)> = srv
        .cat()
        .resolve(index, true)?
        .into_iter()
        .map(|i| {
            let m = i.mapping();
            (i.name.clone(), (i, m))
        })
        .collect();
    let mut err = None;
    crate::byquery::scan(
        srv,
        index,
        &[],
        None,
        search,
        whole,
        |_| true,
        |hits| {
            for h in hits {
                let src = crate::util::source_of(h);
                // (an index made since then has nothing the plan knows of)
                let Some((index, mapping)) = h["_index"].as_str().and_then(|n| indices.get(n)) else {
                    continue;
                };
                let reader = crate::present::Reader {
                    mapping,
                    analyzers: &index.analyzers,
                    index: &index.name,
                    whole: None,
                };
                let told: Vec<&str> = h["matched_queries"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(J::as_str)
                    .collect();
                let mut row = Vec::with_capacity(fields.len());
                for (i, (name, ty)) in fields.iter().enumerate() {
                    // (of several types a value has that of its index)
                    let own = match p.unions.contains(name) {
                        true => mapping.get(name).map(|f| Ty::of_mapping(f.type_name())),
                        false => None,
                    };
                    let ty = &own.unwrap_or(*ty);
                    if *ty == Ty::Unsupported {
                        row.push(V::Null);
                        continue;
                    }
                    if i >= plain {
                        row.push(match name.as_str() {
                            "_index_mode" => mode_of(index),
                            _ => meta_value(name, h),
                        });
                        continue;
                    }
                    if seen[i] && !told.contains(&&*named(i)) && seen_by_index(mapping, name, *ty) {
                        row.push(V::Null);
                        continue;
                    }
                    match field_value(&reader, name, *ty, &src) {
                        Ok(v) => {
                            if !v.is_null() {
                                values += 1;
                            }
                            row.push(match own {
                                Some(t) if !v.is_null() => V::Of(t, Box::new(v)),
                                _ => v,
                            })
                        }
                        Err(e) => {
                            err = Some(e);
                            return Ok(false);
                        }
                    }
                }
                documents += 1;
                ex.push(row);
                if ex.done {
                    return Ok(false);
                }
            }
            Ok(true)
        },
    )?;
    match err {
        Some(e) => Err(e),
        None => Ok((documents, values)),
    }
}

/// What came of a plan: how many documents and values were read for it, too.
struct Ran {
    finished: Finished,
    documents: u64,
    values: u64,
}

/// Runs a plan. `sink` gets its rows, if there is one.
fn run(srv: &Server, p: &mut Plan, sink: Option<Sink>) -> EsResult<Ran> {
    ran(srv, p, sink).map_err(|e| match e.typ.as_str() {
        _ if !p.searches.full => e,
        // (what a shard cannot make a query of)
        "number_format_exception" => crate::api::in_index(e, "", ""),
        "parse_exception" if e.reason.starts_with("failed to parse date field") => {
            let why = format!("failed to create query: {}", e.reason);
            EsError::new(400, "query_shard_exception", why)
        }
        _ => e,
    })
}

fn ran(srv: &Server, p: &mut Plan, sink: Option<Sink>) -> EsResult<Ran> {
    // the fields nothing looks at are not read: neither what they have nor how many values matters
    let used = p.used();
    let metas = p.metas;
    if let Some((index, fields)) = &mut p.source {
        for (i, (name, ty)) in fields.iter_mut().enumerate() {
            if !used.get(i).copied().unwrap_or(false) {
                p.unions.remove(name);
                *ty = Ty::Unsupported;
            } else if let Some(Lacks::Here(t)) = p.missing.get(name) {
                // (a field that no document has a value of is read all the same)
                if has_values(srv, index, name)? {
                    return Err(not_read(name, t));
                }
                *ty = Ty::Unsupported;
            }
        }
    }
    // (each as it is, so that what is wrong with one is told without what is around it)
    let searched = p
        .searches
        .all
        .iter()
        .chain(p.searches.questions.iter().map(|q| &q.0["query"]));
    let mut full = false;
    for q in searched {
        full = true;
        crate::query::parse_inner(q)?;
    }
    if full {
        p.searches.full = true;
    }
    // (a score that nothing looks at is not worked out, nor is an answer)
    let looked = |name: &str, p: &Plan| {
        let fields = p.source.as_ref().map_or(&[][..], |s| &s.1);
        let plain = fields.len() - p.metas;
        fields[plain..].iter().any(|(n, t)| n == name && *t != Ty::Unsupported)
    };
    let scored = looked("_score", p) && !p.searches.all.is_empty();
    if !scored {
        p.filter.append(&mut p.searches.all);
    }
    if !looked(rows::ANSWERS, p) {
        p.searches.questions.clear();
    }
    let failed = std::mem::take(&mut p.failed);
    let mut arms = std::mem::take(&mut p.arms);
    let p = &*p;
    let mut ex = Exec::new(&p.steps);
    ex.w = failed;
    if let Some(s) = sink {
        ex.sink = Some(s);
    }
    let mut documents = 0u64;
    let mut values = 0u64;
    let mut blocked = None;
    let native_src = match &p.source {
        Some((index, fields))
            if native::enabled() && p.unions.is_empty() && !scored && p.searches.questions.is_empty() =>
        {
            native::prepare(srv, p, index, fields)
        }
        _ => None,
    };
    match (&p.source, native_src) {
        (None, _) if p.arms_only => {
            for (arm, of) in &mut arms {
                if ex.done {
                    break;
                }
                let mut needed = vec![false; arm.cols.len()];
                for (i, u) in of.iter().zip(&used) {
                    if let (Some(i), true) = (i, u) {
                        needed[*i] = true;
                    }
                }
                arm.needed = Some(needed);
                // (where the types differ, a value carries its own)
                let tag = |(i, several): (&Option<usize>, &bool)| {
                    let own = &arm.cols[(*i).filter(|_| *several)?];
                    own.union.is_none().then_some(own.ty)
                };
                let tags: Vec<Option<Ty>> = of.iter().zip(&p.arm_unions).map(tag).collect();
                let mut give = |mut row: Vec<V>| {
                    // (each column once: no two here are one of the other's)
                    let one = |(i, tag): (&Option<usize>, &Option<Ty>)| match (
                        i.map_or(V::Null, |i| std::mem::replace(&mut row[i], V::Null)),
                        tag,
                    ) {
                        (V::Null, _) => V::Null,
                        (v, Some(t)) => V::Of(*t, Box::new(v)),
                        (v, None) => v,
                    };
                    ex.push(of.iter().zip(&tags).map(one).collect());
                    !ex.done
                };
                let ran = run(srv, arm, Some(&mut give))?;
                documents += ran.documents;
                values += ran.values;
                ex.w.join(ran.finished.1);
            }
        }
        (None, _) => ex.push(p.row.iter().map(V::copy).collect()),
        (Some(_), Some(src)) => {
            let out = native::run(&src, p, &mut ex)?;
            documents = out.documents;
            values = out.values;
            blocked = out.rows;
        }
        (Some((index, fields)), None) => {
            let mut names = std::collections::HashSet::new();
            let mut all = false;
            let plain = fields.len() - metas;
            for i in srv.cat().resolve(index, true)? {
                let m = i.mapping();
                let read = fields[..plain]
                    .iter()
                    .filter(|(n, t)| *t != Ty::Unsupported || p.unions.contains(n));
                for f in read.filter_map(|(n, _)| m.get(n)) {
                    // (a script may read all of the document)
                    all |= crate::fieldscript::of(f).is_some();
                    names.extend(crate::present::paths(&m, f).into_iter().map(|p| p.to_string()));
                }
            }
            // (what `METADATA` names comes last)
            let plain = fields.len() - metas;
            let wanted = |name: &str| fields[plain..].iter().any(|(n, t)| n == name && *t != Ty::Unsupported);
            let whole = wanted("_source");
            let source = match (whole || all, names.is_empty()) {
                (true, _) => J::Bool(true),
                (_, true) => J::Bool(false),
                _ => json!(names),
            };
            let mut search = json!({"query": {"match_all": {}}, "_source": source, "size": PAGE});
            if !p.filter.is_empty() {
                search["query"] = json!({"bool": {"filter": p.filter}});
            }
            if scored {
                search["query"] = json!({"bool": {"filter": p.filter, "must": p.searches.all}});
            }
            if wanted("_version") {
                search["version"] = J::Bool(true);
            }
            let asked = rows::Asked {
                fields: fields.clone(),
                own: fields.iter().map(|(n, _)| p.unions.contains(n)).collect(),
                metas: plain,
                search: search.clone(),
                scored,
                questions: p.searches.questions.clone(),
            };
            let shards = match native::enabled() {
                true => rows::open(srv, index, asked)?,
                false => None,
            };
            (documents, values) = match shards {
                Some(shards) => shards.stream(&mut ex)?,
                None if scored || !p.searches.questions.is_empty() => {
                    return Err(unsupported(
                        "_score, SCORE and searches within other conditions need nodes of 1.4 only, and there is an older one",
                    ))
                }
                None => scrolled(srv, p, search, &mut ex)?,
            };
        }
    }
    if let Some(e) = ex.refused.take() {
        return Err(e);
    }
    let finished = match blocked {
        Some(rows) => ex.finish_with(rows)?,
        None => ex.finish()?,
    };
    Ok(Ran {
        finished,
        documents,
        values,
    })
}

/// An option of the body that is true or false, or the text of one of the two.
fn flag(k: &str, v: &J) -> EsResult<bool> {
    match v {
        J::Bool(b) => Ok(*b),
        J::String(s) => match s.as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => {
                let why = format!("Failed to parse value [{s}] as only [true] or [false] are allowed.");
                Err(unread(k, EsError::illegal(why)))
            }
        },
        v => Err(unfit(k, v)),
    }
}

/// The error of an option whose value is of another type.
fn unfit(k: &str, v: &J) -> EsError {
    let of = crate::templates::token(v);
    EsError::x_content(format!(
        "[{{pos}}] [esql/query] {k} doesn't support values of type: {of}"
    ))
    .at_value(k)
}

/// The error of an option whose value is not understood, and why.
fn unread(k: &str, why: EsError) -> EsError {
    let mut e = EsError::x_content(format!("[{{pos}}] [esql/query] failed to parse field [{k}]")).at_value(k);
    e.extra.push(("caused_by".into(), J::Object(why.cause())));
    e
}

fn answer(srv: &Server, req: &crate::http::Request) -> EsResult<crate::http::Response> {
    if let Some(f) = req.param("format") {
        if f != "json" {
            return Err(unsupported(format!(
                "response format [{f}] is not supported by this server"
            )));
        }
    }
    // stages (obs): parse — the body and the query text; plan; execute — up to the response tree; serialize
    let trace = crate::obs::current();
    let c = crate::obs::clock(&trace);
    let body: J = if req.body.is_empty() {
        J::Null
    } else {
        crate::jsonin::from_slice(&req.body)
            .map_err(|e| EsError::x_content(format!("Failed to parse request body: {e}")))?
    };
    let o = match body {
        J::Object(o) => o,
        J::Null => Map::new(),
        v => {
            let of = crate::templates::token(&v);
            return Err(EsError::x_content(format!(
                "[1:1] [esql/query] Expected START_OBJECT but was: {of}"
            )));
        }
    };
    let mut zone = None;
    let mut params = Params::default();
    let mut told_of_buckets = false;
    let (mut columnar, mut with_execution) = (false, false);
    for (k, v) in &o {
        match k.as_str() {
            "query" | "locale" if !v.is_string() => return Err(unfit(k, v)),
            "filter" if !v.is_object() => return Err(unfit(k, v)),
            "query" | "filter" | "locale" => {}
            "columnar" => columnar = flag(k, v)?,
            "include_execution_metadata" => with_execution = flag(k, v)?,
            // (there are no other clusters to tell of)
            "include_ccs_metadata" => {
                flag(k, v)?;
            }
            "profile" if !flag(k, v)? => {}
            "params" => params = Params::of(v)?,
            "time_zone" => {
                let name = crate::mapping::json_word(v);
                zone = Some(
                    crate::tz::Zone::parse(&name)
                        .ok_or_else(|| unread(k, EsError::illegal(format!("Invalid time zone [{name}]"))))?,
                );
            }
            "settings" if !v.is_object() => return Err(unfit(k, v)),
            "settings" => {
                for (name, v) in v.as_object().into_iter().flatten() {
                    match name.as_str() {
                        // (says of the columns of BUCKET how wide it is)
                        "column_metadata" if v.is_boolean() => told_of_buckets = v == &J::Bool(true),
                        _ => return Err(EsError::x_content(format!("Unknown setting [{name}] under [settings]"))),
                    }
                }
            }
            "profile" | "tables" => {
                return Err(unsupported(format!(
                    "request option [{k}] is not supported by this server"
                )))
            }
            other => {
                return Err(EsError::x_content(format!(
                    "[1:2] [esql/query] unknown field [{other}]"
                )))
            }
        }
    }
    let query = o.get("query").and_then(|q| q.as_str()).ok_or_else(|| {
        EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: [query] is required;",
        )
    })?;
    if query.len() > MAX_QUERY_LENGTH && query.chars().count() > MAX_QUERY_LENGTH {
        return Err(EsError::parsing(format!(
            "ESQL statement is too large [{} characters > {MAX_QUERY_LENGTH}]",
            query.chars().count()
        )));
    }
    let listed = crate::asyncs::listed(srv, query);
    view::none_yet();
    let (from, set) = parse::settings(query)?;
    for s in set {
        let told = |why: String| Err(parsing(query, s.at, why));
        let wrong = |why: String| told(format!("Error validating setting [{}]: {why}", s.name));
        let of_type = |ty: &str| told(format!("Setting [{}] must be of type {ty}", s.name));
        let unread = || {
            Err(unsupported(format!(
                "setting [{}] of SET is not supported by this server",
                s.name
            )))
        };
        match (s.name.as_str(), &s.value) {
            ("time_zone", J::String(name)) => match crate::tz::Zone::parse(name) {
                Some(z) => zone = Some(z),
                None => return wrong(format!("Invalid time zone [{name}]")),
            },
            ("column_metadata", J::Bool(b)) => told_of_buckets = *b,
            ("unmapped_fields", J::String(how)) => match how.to_ascii_uppercase().as_str() {
                "DEFAULT" => {}
                "NULLIFY" | "LOAD" => return unread(),
                _ => {
                    return wrong(format!(
                        "Invalid unmapped_fields resolution [{how}], must be one of [DEFAULT, NULLIFY, LOAD]"
                    ))
                }
            },
            ("approximation", J::Bool(false)) => {}
            ("approximation", _) => return unread(),
            ("project_routing", J::String(_)) => return wrong("cross-project search not enabled".into()),
            ("time_zone" | "unmapped_fields" | "project_routing", _) => return of_type("KEYWORD"),
            ("column_metadata", _) => return of_type("BOOLEAN"),
            (name, _) => return told(format!("Unknown setting [{name}]")),
        }
    }
    let _zone = crate::util::lend(&ZONE, zone.filter(|z| *z != crate::tz::Zone::UTC));
    let start = now_ms();
    let t0 = std::time::Instant::now();
    let _now = crate::util::lend(&NOW, Some(start));
    let mut parser = Parser::after(query, from, &params)?;
    let cmds = parser.query()?;
    let mut deprecated = std::mem::take(&mut parser.deprecated);
    let spans = std::mem::take(&mut parser.spans);
    drop(parser);
    let (text, cmds, spans) = view::expand(srv, query, cmds, spans, &mut deprecated)?;
    let query = text.as_str();
    crate::obs::stage(&trace, 0, "parse", c, || json!({"part": "esql"}));
    let c = crate::obs::clock(&trace);
    FOLDED.with(|w| *w.borrow_mut() = Warnings::default());
    let mut p = plan(srv, query, cmds, &spans, o.get("filter").cloned())?;
    p.failed.join(FOLDED.with(|w| std::mem::take(&mut *w.borrow_mut())));
    crate::obs::stage(&trace, 0, "plan", c, || J::Null);
    let c_exec = crate::obs::clock(&trace);
    let indices = p.indices();
    let ran = run(srv, &mut p, None)?;
    let (rows, warnings, emitted) = ran.finished;
    let (documents, values) = (ran.documents, ran.values);
    let took = t0.elapsed();
    let column = |c: &Col| {
        let mut out = json!({"name": c.name, "type": c.ty.column()});
        if c.ty == Ty::Unsupported {
            match c.lacks(&p.missing) {
                Some(Lacks::Here(t)) => out["type"] = json!(t),
                Some(Lacks::Type(t)) => out["original_types"] = json!([t]),
                Some(Lacks::Conflict(all)) => out["original_types"] = json!(all),
                Some(Lacks::Ambiguous(_, all)) => {
                    out["original_types"] = json!(all);
                    out["suggested_cast"] = json!("keyword");
                }
                None => {}
            }
        }
        if let Some(width) = c.width.as_ref().filter(|_| told_of_buckets) {
            out["_meta"] = json!({"bucket": width});
        }
        out
    };
    let drop_null = req.flag("drop_null_columns");
    let shown: Vec<usize> = (0..p.cols.len())
        .filter(|&i| !drop_null || rows.iter().any(|r| !r[i].is_null()))
        .collect();
    let columns: Vec<J> = shown.iter().map(|&i| column(&p.cols[i])).collect();
    let values_json: Vec<J> = if columnar {
        shown
            .iter()
            .map(|&i| J::Array(rows.iter().map(|r| render(&r[i], p.cols[i].ty)).collect()))
            .collect()
    } else {
        rows.iter()
            .map(|r| J::Array(shown.iter().map(|&i| render(&r[i], p.cols[i].ty)).collect()))
            .collect()
    };
    let took_ms = took.as_millis() as i64;
    let mut out = Map::new();
    out.insert("took".into(), json!(took_ms));
    out.insert("is_partial".into(), json!(listed.query.is_cut()));
    out.insert("completion_time_in_millis".into(), json!(start + took_ms));
    out.insert("documents_found".into(), json!(documents));
    out.insert("values_loaded".into(), json!(values));
    out.insert("rows_emitted".into(), json!(emitted));
    out.insert("bytes_read".into(), json!(0));
    out.insert("read_nanos".into(), json!(0));
    out.insert("cpu_nanos".into(), json!(took.as_nanos() as u64));
    out.insert("start_time_in_millis".into(), json!(start));
    out.insert("expiration_time_in_millis".into(), json!(start + 432_000_000));
    if drop_null {
        out.insert("all_columns".into(), p.cols.iter().map(column).collect());
    }
    out.insert("columns".into(), J::Array(columns));
    out.insert("values".into(), J::Array(values_json));
    if let Some(index) = indices.filter(|_| with_execution) {
        let index = &index;
        let shards: usize = srv.cat().resolve(index, true)?.iter().map(|i| i.shards.len()).sum();
        let here = json!({
            "status": "successful", "indices": index, "took": took_ms,
            "_shards": {"total": shards, "successful": shards, "skipped": 0, "failed": 0},
        });
        out.insert(
            "_clusters".into(),
            json!({
                "total": 1, "successful": 1, "running": 0, "skipped": 0, "partial": 0, "failed": 0,
                "details": {"(local)": here},
            }),
        );
    }
    crate::obs::stage(&trace, 0, "execute", c_exec, || json!({"documents": documents}));
    let c = crate::obs::clock(&trace);
    let mut resp = crate::http::Response::json(200, json_bytes(&J::Object(out)));
    crate::obs::stage(&trace, 0, "serialize", c, || json!({"bytes": resp.body.len()}));
    let mut had = std::collections::HashSet::new();
    let notes = deprecated.into_iter().chain(p.notes).chain(warnings.told(query));
    let mut size = 0;
    for m in notes.filter(|m| had.insert(m.clone())) {
        let text = format!("299 Elasticsearch-9.5.7 \"{}\"", warning_text(&m));
        size += text.len();
        if size > Warnings::HEADERS {
            break;
        }
        resp.headers.push(("Warning".into(), text));
    }
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(q: &str) -> EsResult<Vec<Cmd>> {
        Parser::new(q, &Params::default())?.query()
    }

    #[test]
    fn suggestions() {
        assert_eq!(
            unknown_function("NOPE"),
            "Unknown function [NOPE], did you mean any of [top, now]?"
        );
        assert_eq!(
            unknown_function("ST_GEOHX"),
            "Unknown function [ST_GEOHX], did you mean any of [st_geohex, st_geohash, to_geohex, st_geotile, st_x, st_xmax, st_ymax, to_geohash]?"
        );
        assert_eq!(
            unknown_function("COUNTT"),
            "Unknown function [COUNTT], did you mean any of [count, round, round_to, chunk, concat, to_counter, mv_count]?"
        );
        assert_eq!(
            unknown_function("COUN"),
            "Unknown function [COUN], did you mean any of [count, round, chunk, cos, cosh, mv_count]?"
        );
        assert_eq!(unknown_function("XQ"), "Unknown function [XQ]");
    }

    #[test]
    fn java_doubles() {
        assert_eq!(jd(12345678.5), "1.23456785E7");
        assert_eq!(jd(1e-5), "1.0E-5");
        assert_eq!(jd(1e8), "1.0E8");
        assert_eq!(jd(0.001), "0.001");
        assert_eq!(jd(49.0), "49.0");
        assert_eq!(jd(-0.029515), "-0.029515");
    }

    #[test]
    fn wkt() {
        assert!(parse_wkt("BBOX((-0.1, 15.0, 61.0, 48.0))", false).is_none());
        assert_eq!(
            parse_wkt("BBOX(2.20, 2.40, 48.95, 48.75)", false).unwrap().wkt(),
            "BBOX (2.2, 2.4, 48.95, 48.75)"
        );
        assert_eq!(
            parse_wkt("POLYGON((-0.1 49.0, 5.0 48.0, 15.0 49.0, -0.1 49.0))", false)
                .unwrap()
                .wkt(),
            "POLYGON ((-0.1 49.0, 5.0 48.0, 15.0 49.0, -0.1 49.0))"
        );
        assert!(matches!(
            parse_wkt("POINT(7.0 55.0)", false),
            Some(Shape::Point(55.0, 7.0))
        ));
    }

    #[test]
    fn deep_nesting_is_a_parse_error() {
        let q = format!("ROW x = {}1{}", "(".repeat(5000), ")".repeat(5000));
        let e = parsed(&q).unwrap_err();
        assert_eq!(e.status, 400);
        let q = format!("ROW x = {}1", "- ".repeat(5000));
        assert!(parsed(&q).is_err());
    }

    #[test]
    fn parse_errors() {
        let q = "FROM osmgeopoints | FOO x";
        let e = parsed(q).unwrap_err();
        assert!(
            e.reason
                .starts_with("line 1:21: mismatched input 'FOO' expecting {'change_point'"),
            "{}",
            e.reason
        );
    }
}

/// The text of a `Warning` header as Elasticsearch writes it (`HeaderWarning`): quotes and backslashes escaped, what a
/// header cannot hold percent-encoded.
fn warning_text(m: &str) -> String {
    let mut out = String::with_capacity(m.len());
    for c in m.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            '\t' | ' '..='$' | '&'..='~' | '\u{80}'..='\u{ff}' => out.push(c),
            c => {
                for b in c.encode_utf8(&mut [0; 4]).bytes() {
                    out.push_str(&format!("%{b:02X}"));
                }
            }
        }
    }
    out
}

#[test]
fn warnings_stay_in_their_header() {
    assert_eq!(warning_text("a \"b\" \\ 5%\r\nX: 1"), "a \\\"b\\\" \\\\ 5%25%0D%0AX: 1");
}
