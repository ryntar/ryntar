//! The definitions of the geo bucket aggregations: `geo_distance`, `geohash_grid`, `geotile_grid`. Their
//! buckets are collected in `ext`.
use super::ext::{known_fields, x_field_error};
use crate::error::{EsError, EsResult};
use crate::geo;
use serde_json::Value as J;

/// `geo_distance`: ranges of the distance of a point to an origin.
#[derive(Debug)]
pub struct DistDef {
    pub field: String,
    pub(super) lat: f64,
    pub(super) lon: f64,
    /// units in a meter
    pub(super) per_meter: f64,
    pub(super) plane: bool,
    pub keyed: bool,
    /// (key, from, to), in the order of the response
    pub ranges: Vec<(Option<String>, f64, Option<f64>)>,
}

impl DistDef {
    pub fn parse(name: &str, v: &J) -> EsResult<DistDef> {
        const KIND: &str = "geo_distance";
        known_fields(
            KIND,
            v,
            &["field", "origin", "ranges", "unit", "distance_type", "keyed"],
        )?;
        let unit = match v.get("unit") {
            None => 1.0,
            Some(u) => u
                .as_str()
                .and_then(geo::unit_meters)
                .ok_or_else(|| x_field_error(KIND, "unit", format!("No distance unit match [{}]", text(u))))?,
        };
        let plane = match v.get("distance_type") {
            None => false,
            Some(t) => match t.as_str().map(|s| s.to_ascii_lowercase()).as_deref() {
                Some("arc") => false,
                Some("plane") => true,
                _ => {
                    return Err(x_field_error(
                        KIND,
                        "distance_type",
                        format!("No geo distance for [{}]", text(t)),
                    ))
                }
            },
        };
        let mut ranges = Vec::new();
        let list = match v.get("ranges") {
            Some(J::Array(a)) => &a[..],
            // (one range stands for a list of it)
            Some(r @ J::Object(_)) => std::slice::from_ref(r),
            _ => &[],
        };
        for r in list {
            let bad = |why: String| x_field_error(KIND, "ranges", format!("Failed to parse object: {why}"));
            let Some(o) = r.as_object() else {
                return Err(bad("an object is expected".into()));
            };
            for (k, x) in o {
                let known = match k.as_str() {
                    "key" => x.is_string() || x.is_null(),
                    "from" | "to" => true,
                    _ => false,
                };
                if !known {
                    return Err(bad(format!("unknown field [{k}] found")));
                }
            }
            let key = r.get("key").and_then(|k| k.as_str()).map(str::to_string);
            let (from, to) = (super::range_bound(r, "from")?, super::range_bound(r, "to")?);
            ranges.push((key, from.unwrap_or(0.0), to));
        }
        super::fits_buckets(ranges.len())?;
        ranges.sort_by(|a, b| {
            let to = |r: &(Option<String>, f64, Option<f64>)| r.2.unwrap_or(f64::INFINITY);
            a.1.total_cmp(&b.1).then(to(a).total_cmp(&to(b)))
        });
        let field = required_field(v)?;
        let origin = v
            .get("origin")
            .ok_or_else(|| EsError::request(format!("Aggregation [{name}] must define an [origin].")))?;
        let (lat, lon) = geo::read_point(origin).map_err(|why| x_field_error(KIND, "origin", why))?;
        Ok(DistDef {
            field,
            lat,
            lon,
            per_meter: 1.0 / unit,
            plane,
            keyed: v.get("keyed").and_then(|k| k.as_bool()).unwrap_or(false),
            ranges,
        })
    }

    /// The bounds of the ranges in order, each once, and for every range the stretches between them that it takes in:
    /// those from the first to the second, without it. (Stretch `k` has `k` bounds below or at its beginning.)
    pub(super) fn stretches(&self) -> (Vec<f64>, Vec<(usize, usize)>) {
        let mut at: Vec<f64> = self.ranges.iter().flat_map(|r| [Some(r.1), r.2]).flatten().collect();
        at.retain(|b| !b.is_nan());
        at.sort_by(f64::total_cmp);
        at.dedup();
        let upto = |x: f64| at.partition_point(|b| *b <= x);
        let all = self.ranges.iter();
        let of = all.map(|(_, from, to)| match from.is_nan() || to.is_some_and(f64::is_nan) {
            // (no distance is above or below what is no number)
            true => (0, 0),
            false => (upto(*from), to.map_or(at.len() + 1, upto)),
        });
        let of = of.collect();
        (at, of)
    }

    /// The distance of a point to the origin, in the unit of the ranges.
    #[inline]
    pub fn distance(&self, lat: f64, lon: f64) -> f64 {
        let meters = if self.plane {
            geo::plane_m(self.lat, self.lon, lat, lon)
        } else {
            geo::sloppy_m(self.lat, self.lon, lat, lon)
        };
        meters * self.per_meter
    }

    /// [`DistDef::distance`] with what depends on the origin alone computed once (the same bits).
    pub(super) fn origin_terms(&self) -> DistFrom<'_> {
        DistFrom {
            def: self,
            sloppy: geo::SloppyFrom::new(self.lat, self.lon),
        }
    }
}

/// See [`DistDef::origin_terms`].
pub(super) struct DistFrom<'a> {
    def: &'a DistDef,
    sloppy: geo::SloppyFrom,
}

impl DistFrom<'_> {
    #[inline]
    pub(super) fn distance(&self, lat: f64, lon: f64) -> f64 {
        let d = self.def;
        let meters = if d.plane {
            geo::plane_m(d.lat, d.lon, lat, lon)
        } else {
            self.sloppy.m(lat, lon)
        };
        meters * d.per_meter
    }
}

fn text(v: &J) -> String {
    v.as_str().map_or_else(|| v.to_string(), str::to_string)
}

fn required_field(v: &J) -> EsResult<String> {
    v.get("field")
        .and_then(|f| f.as_str())
        .map(str::to_string)
        .ok_or_else(|| EsError::request("Required one of fields [field], but none were specified."))
}

/// The tiles of a zoom a bounding box takes in (Elasticsearch's `GeoTileBoundedPredicate`).
#[derive(Debug, Clone, Copy)]
struct TileBox {
    left: u32,
    right: u32,
    min_y: u32,
    max_y: u32,
}

/// The most cells one `geo_shape` polygon is counted in.
const MAX_SHAPE_CELLS: u64 = 65_536;

/// `geohash_grid`, `geotile_grid` and `geohex_grid`: a bucket per cell of a grid.
#[derive(Debug)]
pub struct GridDef {
    pub field: String,
    pub tile: bool,
    /// H3 cells (`geohex_grid`)
    pub hex: bool,
    pub precision: u32,
    pub size: usize,
    pub shard_size: usize,
    /// top, left, bottom, right
    bounds: Option<[f64; 4]>,
    tiles: Option<TileBox>,
}

impl GridDef {
    pub fn parse(kind: &str, name: &str, v: &J) -> EsResult<GridDef> {
        let tile = kind == "geotile_grid";
        let hex = kind == "geohex_grid";
        known_fields(kind, v, &["field", "precision", "size", "shard_size", "bounds"])?;
        let whole = |x: &J| match x {
            J::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|x| x as i64)),
            J::String(s) => s.trim().parse::<i64>().ok(),
            _ => None,
        };
        let precision = match v.get("precision") {
            None if tile => 7,
            None if hex => 5,
            None => 5,
            Some(p) => {
                let n = match (whole(p), tile) {
                    (Some(n), _) => n,
                    // the cells of a geohash grid may be given by their size
                    (None, false) if !hex && p.is_string() && geo::parse_distance(p).is_some_and(|m| m >= 0.0) => {
                        geo::geohash_len_for(geo::parse_distance(p).unwrap_or(0.0)) as i64
                    }
                    (None, _) => {
                        let mut e = x_field_error(kind, "precision", format!("For input string: \"{}\"", text(p)));
                        e.extra[0].1["type"] = "number_format_exception".into();
                        return Err(e);
                    }
                };
                let (low, high, what) = if tile {
                    (0, 29, "geotile_grid")
                } else if hex {
                    (0, 15, "geohex_grid")
                } else {
                    (1, 12, "geohash aggregation")
                };
                if n < low || n > high {
                    return Err(x_field_error(
                        kind,
                        "precision",
                        format!("Invalid {what} precision of {n}. Must be between {low} and {high}."),
                    ));
                }
                n as u32
            }
        };
        let count = |key: &str| -> EsResult<Option<usize>> {
            match v.get(key) {
                None => Ok(None),
                Some(x) => match whole(x) {
                    Some(n) if n > 0 => Ok(Some(n as usize)),
                    _ => Err(x_field_error(
                        kind,
                        key,
                        format!(
                            "[{}] must be greater than 0. Found [{}] in [{name}]",
                            camel(key),
                            text(x)
                        ),
                    )),
                },
            }
        };
        let size = count("size")?.unwrap_or(10_000);
        let shard_size = match count("shard_size")? {
            Some(n) => n.max(size),
            // the size a shard returns when none is asked for (`BucketUtils.suggestShardSideQueueSize`)
            None => (size as f64 * 1.5 + 10.0).min(i32::MAX as f64) as usize,
        };
        let bounds = match v.get("bounds") {
            None => None,
            Some(b) => Some(parse_bounds(b).map_err(|why| x_field_error(kind, "bounds", why))?),
        };
        // (tiles that only touch the box are left out, as in Elasticsearch: so is the last row, for a box that is all
        // beyond the latitudes of tiles)
        let tiles = bounds.filter(|_| tile).map(|[top, left, bottom, right]| {
            let n = 1u32 << precision;
            let (x0, y0) = (geo::tile_x(left, n), geo::tile_y(top, n));
            let (_, _, first_south, first_east) = geo::tile_rect(precision, x0, y0);
            let (x1, y1) = (geo::tile_x(right, n), geo::tile_y(bottom, n));
            let (last_north, last_west, _, _) = geo::tile_rect(precision, x1, y1);
            TileBox {
                left: if first_east == left { x0 + 1 } else { x0 },
                min_y: if first_south >= top { y0 + 1 } else { y0 },
                right: if last_west == right { x1 } else { x1 + 1 },
                max_y: if last_north <= bottom { y1 } else { y1 + 1 },
            }
        });
        Ok(GridDef {
            field: required_field(v)?,
            tile,
            hex,
            precision,
            size,
            shard_size,
            bounds,
            tiles,
        })
    }

    /// A tile as answers name it, `zoom/x/y`, and its number by that name.
    pub fn tile_name(&self, cell: i64) -> String {
        format!("{}/{}/{}", self.precision, cell >> 29, cell & ((1 << 29) - 1))
    }

    pub fn tile_number(&self, name: &str) -> EsResult<i64> {
        match geo::GridCell::tile(name) {
            Ok(geo::GridCell::Tile(z, x, y)) if (0..1 << 29).contains(&x) && (0..1 << 29).contains(&y) && z >= 0 => {
                Ok(x << 29 | y)
            }
            Ok(_) => Err(crate::error::EsError::illegal(format!(
                "Invalid geotile_grid hash string of {name}"
            ))),
            Err(e) => Err(crate::error::EsError::illegal(e)),
        }
    }

    /// The cell a point (as the doc values hold it) is counted in, when the bounds take it.
    #[inline]
    pub fn cell(&self, lat: f64, lon: f64) -> Option<i64> {
        self.cell_in(lat, lon, None)
    }

    /// [`GridDef::cell`], with the rows of a tile grid taken from `rows` (made for this grid's zoom).
    #[inline]
    pub fn cell_in(&self, lat: f64, lon: f64, rows: Option<&mut geo::TileRows>) -> Option<i64> {
        if self.tile {
            let n = 1u32 << self.precision;
            let y = match rows {
                Some(r) => r.y(lat),
                None => geo::tile_y(lat, n),
            };
            let x = geo::tile_x(lon, n);
            if let (Some([_, left, _, right]), Some(t)) = (self.bounds, self.tiles) {
                let inside = t.min_y <= y
                    && t.max_y > y
                    && if right < left {
                        t.left <= x || t.right > x
                    } else {
                        t.left <= x && t.right > x
                    };
                // (a point on the edge of the box does not help its tile, which only touches it)
                if !inside {
                    return None;
                }
            }
            return Some((x as i64) << 29 | y as i64);
        }
        if self.hex {
            let res = h3o::Resolution::try_from(self.precision as u8).ok()?;
            let cell = h3o::LatLng::new(lat, lon).ok()?.to_cell(res);
            if let Some([top, left, bottom, right]) = self.bounds {
                if !in_bounds(lat, lon, top, left, bottom, right) {
                    // (a cell counts when its bounding box overlaps the box)
                    let ring = cell.boundary();
                    let lats = ring.iter().map(|p| p.lat());
                    let (min_lat, max_lat) = lats.fold((f64::MAX, f64::MIN), |(a, b), x| (a.min(x), b.max(x)));
                    let lons: Vec<f64> = ring.iter().map(|p| p.lng()).collect();
                    let (mut min_lon, mut max_lon) = lons
                        .iter()
                        .fold((f64::MAX, f64::MIN), |(a, b), &x| (a.min(x), b.max(x)));
                    if max_lon - min_lon > 180.0 {
                        // the cell crosses the antimeridian: take it whole in longitude
                        (min_lon, max_lon) = (-180.0, 180.0);
                    }
                    let inside = bottom <= max_lat
                        && top >= min_lat
                        && if right < left {
                            left <= max_lon || right >= min_lon
                        } else {
                            left <= max_lon && right >= min_lon
                        };
                    if !inside {
                        return None;
                    }
                }
            }
            return Some(u64::from(cell) as i64);
        }
        let cell = geo::geohash_cell(lat, lon, self.precision);
        if let Some([top, left, bottom, right]) = self.bounds {
            if !(bottom < lat && lat < top && left < lon && lon < right) {
                let (min_lat, max_lat, min_lon, max_lon) = geo::geohash_rect(cell, self.precision);
                // (cells that only touch the box are left out, as in Elasticsearch)
                let inside = bottom < max_lat
                    && top > min_lat
                    && if right < left {
                        left < max_lon || right > min_lon
                    } else {
                        left < max_lon && right > min_lon
                    };
                if !inside {
                    return None;
                }
            }
        }
        // (the number Elasticsearch orders the cells by: the bits, then the length)
        Some((cell << 4 | self.precision as u64) as i64)
    }

    fn too_many() -> crate::error::EsError {
        crate::error::EsError::illegal(format!(
            "a [geo_shape] polygon covers more than {MAX_SHAPE_CELLS} cells of the grid; this server counts polygons in \
             at most that many cells"
        ))
    }

    /// The cells a `geo_shape` value is counted in: the cell of a point, every cell a polygon intersects.
    pub fn shape_cells(&self, shape: &[Vec<Vec<(f64, f64)>>]) -> EsResult<Vec<i64>> {
        if let [poly] = shape {
            if let [ring] = poly.as_slice() {
                if let [(lon, lat)] = ring.as_slice() {
                    let (lat, lon) = geo::quantize(*lat, *lon);
                    // (the tiles end before the poles, and a shape is in those it meets)
                    if self.tile && lat.abs() > geo::TILE_MAX_LAT {
                        return Ok(Vec::new());
                    }
                    return Ok(self.cell(lat, lon).into_iter().collect());
                }
            }
        }
        // (what every cell is compared with is made once)
        let outline = geo::Outline::new(shape);
        let bounds: Vec<_> = shape.iter().map(|p| geo::bbox(std::slice::from_ref(p))).collect();
        let meets = |cell: &[Vec<Vec<(f64, f64)>>]| {
            crate::util::paced(64);
            geo::shapes_intersect_of(cell, shape, &bounds, &outline)
        };
        if self.hex {
            // from the cells of the vertices, the neighbours a polygon reaches (its parts are connected)
            let res = h3o::Resolution::try_from(self.precision as u8).map_err(|_| Self::too_many())?;
            let mut seen = std::collections::HashSet::new();
            let of = |(lon, lat): (f64, f64)| h3o::LatLng::new(lat, lon).ok().map(|p| p.to_cell(res));
            let mut out = Vec::new();
            // the cells of the bounds, where those are less than the shape takes in
            if let Some([top, left, bottom, right]) = self.bounds {
                let wide = if left <= right {
                    right - left
                } else {
                    right - left + 360.0
                };
                let all: f64 = bounds.iter().map(|b| (b.1 - b.0) * (b.3 - b.2)).sum();
                if (top - bottom) * wide < all {
                    let middle = (left + wide / 2.0 + 180.0).rem_euclid(360.0) - 180.0;
                    let corners = [(left, top), (right, top), (left, bottom), (right, bottom)];
                    let mut todo: Vec<h3o::CellIndex> = corners.into_iter().filter_map(of).collect();
                    todo.extend(of((middle, (top + bottom) / 2.0)));
                    while let Some(c) = todo.pop() {
                        crate::util::paced(4);
                        if !seen.insert(c) {
                            continue;
                        }
                        let centre = h3o::LatLng::from(c);
                        let Some(id) = self.cell(centre.lat(), centre.lng()) else {
                            continue;
                        };
                        if seen.len() as u64 > MAX_SHAPE_CELLS {
                            return Err(Self::too_many());
                        }
                        if meets(&geo::hex_rings(c)) {
                            out.push(id);
                        }
                        todo.extend(c.grid_disk::<Vec<_>>(1));
                    }
                    out.sort_unstable();
                    return Ok(out);
                }
            }
            let mut todo: Vec<h3o::CellIndex> = shape.iter().flatten().flatten().copied().filter_map(of).collect();
            while let Some(c) = todo.pop() {
                if !seen.insert(c) {
                    continue;
                }
                if seen.len() as u64 > MAX_SHAPE_CELLS {
                    return Err(Self::too_many());
                }
                if !meets(&geo::hex_rings(c)) {
                    continue;
                }
                let centre = h3o::LatLng::from(c);
                if let Some(id) = self.cell(centre.lat(), centre.lng()) {
                    out.push(id);
                }
                todo.extend(c.grid_disk::<Vec<_>>(1));
            }
            out.sort_unstable();
            out.dedup();
            return Ok(out);
        }
        // (each part by its own bounds: those of all may take in half of the world, as for a shape over the date line)
        let mut out = Vec::new();
        let mut looked = std::collections::HashSet::new();
        for part in shape {
            self.cells_around(geo::bbox(std::slice::from_ref(part)), &meets, &mut looked, &mut out)?;
        }
        out.sort_unstable();
        out.dedup();
        Ok(out)
    }

    /// The cells within these bounds (south, north, west, east) that `meets` takes. `looked`: the columns and rows of those
    /// that were looked at for the shape so far, by its other parts.
    fn cells_around(
        &self,
        (mut min_lat, mut max_lat, mut min_lon, mut max_lon): (f64, f64, f64, f64),
        meets: &dyn Fn(&[Vec<Vec<(f64, f64)>>]) -> bool,
        looked: &mut std::collections::HashSet<(i64, i64)>,
        out: &mut Vec<i64>,
    ) -> EsResult<()> {
        let most = |n: u64| match n > MAX_SHAPE_CELLS {
            true => Err(Self::too_many()),
            false => Ok(()),
        };
        // (whether the cell is a new one)
        let mut look = |x: i64, y: i64| {
            crate::util::paced(1);
            let new = looked.insert((x, y));
            most(looked.len() as u64).map(|()| new)
        };
        // only the cells the bounds take in (a box across the date line is left whole)
        if let Some([top, left, bottom, right]) = self.bounds {
            min_lat = min_lat.max(bottom);
            max_lat = max_lat.min(top);
            if left <= right {
                min_lon = min_lon.max(left);
                max_lon = max_lon.min(right);
            }
            if min_lat > max_lat || min_lon > max_lon {
                return Ok(());
            }
        }
        let rect = |s: f64, n: f64, w: f64, e: f64| vec![vec![vec![(w, n), (e, n), (e, s), (w, s), (w, n)]]];
        // (cells are tested by their centres: the cell keeps its bounds filter)
        let take = |s: f64, n: f64, w: f64, e: f64, out: &mut Vec<i64>| {
            let r = rect(s, n, w, e);
            if meets(&r) {
                if let Some(c) = self.cell((s + n) / 2.0, (w + e) / 2.0) {
                    out.push(c);
                }
            }
        };
        if self.tile {
            let n = 1u32 << self.precision;
            let (x0, x1) = (geo::tile_x(min_lon, n), geo::tile_x(max_lon, n));
            let (y0, y1) = (geo::tile_y(max_lat, n), geo::tile_y(min_lat, n));
            most((x1 - x0 + 1) as u64 * (y1 - y0 + 1) as u64)?;
            for x in x0..=x1 {
                for y in y0..=y1 {
                    if !look(x as i64, y as i64)? {
                        continue;
                    }
                    let (north, west, south, east) = geo::tile_rect(self.precision, x, y);
                    take(south, north, west, east, out);
                }
            }
        } else {
            let bits = 5 * self.precision;
            let (w, h) = (
                360.0 / (1u64 << bits.div_ceil(2)) as f64,
                180.0 / (1u64 << (bits / 2)) as f64,
            );
            let (nx, ny) = (
                ((max_lon - min_lon) / w).floor() as u64 + 2,
                ((max_lat - min_lat) / h).floor() as u64 + 2,
            );
            most(nx.saturating_mul(ny))?;
            let col0 = ((min_lon + 180.0) / w).floor();
            let row0 = ((min_lat + 90.0) / h).floor();
            for i in 0..nx {
                for j in 0..ny {
                    let west = -180.0 + (col0 + i as f64) * w;
                    let south = -90.0 + (row0 + j as f64) * h;
                    if west >= 180.0 || south >= 90.0 || !look(col0 as i64 + i as i64, row0 as i64 + j as i64)? {
                        continue;
                    }
                    take(south, south + h, west, west + w, out);
                }
            }
        }
        Ok(())
    }

    /// The key of a cell as the response prints it.
    pub fn key(&self, cell: i64) -> String {
        if self.tile {
            format!("{}/{}/{}", self.precision, cell >> 29, cell & ((1 << 29) - 1))
        } else if self.hex {
            format!("{:x}", cell as u64)
        } else {
            geo::geohash_text(cell as u64 >> 4, self.precision)
        }
    }
}

fn camel(key: &str) -> &str {
    if key == "shard_size" {
        "shardSize"
    } else {
        key
    }
}

/// Whether a bounding box holds a point, its edges included.
fn in_bounds(lat: f64, lon: f64, top: f64, left: f64, bottom: f64, right: f64) -> bool {
    lat >= bottom
        && lat <= top
        && if left <= right {
            lon >= left && lon <= right
        } else {
            lon >= left || lon <= right
        }
}

/// A bounding box as top, left, bottom, right.
fn parse_bounds(b: &J) -> Result<[f64; 4], String> {
    let keys = || b.as_object().into_iter().flat_map(|o| o.keys());
    let known = |k: &&String| {
        let corner = |k: &str| matches!(k, "top_left" | "bottom_right" | "top_right" | "bottom_left");
        corner(k) || matches!(k.as_str(), "top" | "left" | "bottom" | "right" | "wkt")
    };
    if let Some(k) = keys().find(|k| !known(k)) {
        return Err(format!("failed to parse bounding box. unexpected field [{k}]"));
    }
    if b.get("wkt").is_some() && keys().count() > 1 {
        return Err(
            "failed to parse bounding box. Conflicting definition found using well-known text and explicit corners."
                .into(),
        );
    }
    let out = geo::parse_box(b).map_err(|e| format!("failed to parse bounding box. {e}"))?;
    if let Some(lat) = [out[0], out[2]].into_iter().find(|lat| !(-90.0..=90.0).contains(lat)) {
        let lat = crate::util_fmt::java_double_string(lat);
        return Err(format!("invalid latitude {lat}; must be between -90.0 and 90.0"));
    }
    Ok(out)
}
