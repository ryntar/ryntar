//! Geometry for geo_bounding_box and geo_shape (intersects). Points are quantized as in Lucene (`GeoEncodingUtils`),
//! so that rectangle boundaries match Elasticsearch.
type Rings = Vec<Vec<(f64, f64)>>;

const LAT_DECODE: f64 = 180.0 / 4294967296.0;
const LON_DECODE: f64 = 360.0 / 4294967296.0;

fn enc_lat(lat: f64) -> i64 {
    if lat >= 90.0 {
        return i32::MAX as i64;
    }
    (lat / LAT_DECODE).floor() as i64
}
fn enc_lat_ceil(lat: f64) -> i64 {
    if lat >= 90.0 {
        return i32::MAX as i64;
    }
    (lat / LAT_DECODE).ceil() as i64
}
fn enc_lon(lon: f64) -> i64 {
    if lon >= 180.0 {
        return i32::MAX as i64;
    }
    (lon / LON_DECODE).floor() as i64
}
fn enc_lon_ceil(lon: f64) -> i64 {
    if lon >= 180.0 {
        return i32::MAX as i64;
    }
    (lon / LON_DECODE).ceil() as i64
}

/// Point inside a rectangle (top_left, bottom_right), handling the date line crossing.
pub fn point_in_box(lat: f64, lon: f64, top: f64, left: f64, bottom: f64, right: f64) -> bool {
    let (la, lo) = (enc_lat(lat), enc_lon(lon));
    if la < enc_lat_ceil(bottom) || la > enc_lat(top) {
        return false;
    }
    if left <= right {
        lo >= enc_lon_ceil(left) && lo <= enc_lon(right)
    } else {
        lo >= enc_lon_ceil(left) || lo <= enc_lon(right)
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

fn point_in_ring(x: f64, y: f64, ring: &[(f64, f64)]) -> bool {
    let mut inside = false;
    let n = ring.len();
    if n < 3 {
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

fn point_in_poly(x: f64, y: f64, poly: &Rings) -> bool {
    match poly.split_first() {
        Some((outer, holes)) => point_in_ring(x, y, outer) && !holes.iter().any(|h| point_in_ring(x, y, h)),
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

fn polys_intersect(a: &[Rings], b: &[Rings]) -> bool {
    for pa in a {
        for pb in b {
            // a vertex of one lies inside the other
            if pa.first().and_then(|r| r.first()).is_some_and(|&(x, y)| {
                point_in_poly(x, y, pb) || pb.first().is_some_and(|r| r.len() == 1 && r[0] == (x, y))
            }) {
                return true;
            }
            if pb
                .first()
                .and_then(|r| r.first())
                .is_some_and(|&(x, y)| point_in_poly(x, y, pa))
            {
                return true;
            }
            for ra in pa {
                for rb in pb {
                    for ea in ra.windows(2) {
                        for eb in rb.windows(2) {
                            if segs_intersect(ea[0], ea[1], eb[0], eb[1]) {
                                return true;
                            }
                        }
                    }
                    if ra.len() == 1 && rb.len() == 1 && ra[0] == rb[0] {
                        return true;
                    }
                }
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

/// Whether a point lies in (or on a vertex of) a shape.
pub fn point_in_shape(lat: f64, lon: f64, shape: &[Rings]) -> bool {
    shape
        .iter()
        .any(|p| point_in_poly(lon, lat, p) || p.iter().any(|r| r.contains(&(lon, lat))))
}

/// Whether `inner` lies entirely within `outer`: every vertex of it is inside and no edge leaves.
pub fn shape_within(inner: &[Rings], outer: &[Rings]) -> bool {
    let mut any = false;
    for pi in inner {
        for ring in pi {
            for &(x, y) in ring {
                any = true;
                if !outer
                    .iter()
                    .any(|po| point_in_poly(x, y, po) || po.iter().any(|r| r.contains(&(x, y))))
                {
                    return false;
                }
            }
            // an edge that properly crosses the boundary of `outer` leaves it
            for e in ring.windows(2) {
                for po in outer {
                    for ro in po {
                        for eo in ro.windows(2) {
                            let (d1, d2) = (orient(eo[0], eo[1], e[0]), orient(eo[0], eo[1], e[1]));
                            let (d3, d4) = (orient(e[0], e[1], eo[0]), orient(e[0], e[1], eo[1]));
                            if ((d1 > 0.0 && d2 < 0.0) || (d1 < 0.0 && d2 > 0.0))
                                && ((d3 > 0.0 && d4 < 0.0) || (d3 < 0.0 && d4 > 0.0))
                            {
                                return false;
                            }
                        }
                    }
                }
            }
        }
    }
    any
}

pub fn shapes_intersect(shape: &[Rings], query: &[Rings], qb: (f64, f64, f64, f64)) -> bool {
    let sb = bbox(shape);
    if sb.1 < qb.0 || sb.0 > qb.1 || sb.3 < qb.2 || sb.2 > qb.3 {
        return false;
    }
    polys_intersect(shape, query)
}

/// Mean earth radius in meters, as Lucene's `SloppyMath` / Elasticsearch use for `arc` distances.
const EARTH_MEAN_RADIUS_M: f64 = 6_371_008.771_4;

/// Great-circle (`arc`) distance between two points in meters.
pub fn haversine_m(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let (p1, p2) = (lat1.to_radians(), lat2.to_radians());
    let dp = (lat2 - lat1).to_radians();
    let dl = (lon2 - lon1).to_radians();
    let a = (dp / 2.0).sin().powi(2) + p1.cos() * p2.cos() * (dl / 2.0).sin().powi(2);
    2.0 * EARTH_MEAN_RADIUS_M * a.sqrt().min(1.0).asin()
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

/// A distance such as `200km`, `1.5mi` or a bare number of meters → meters.
pub fn parse_distance(v: &serde_json::Value) -> Option<f64> {
    match v {
        serde_json::Value::Number(n) => n.as_f64(),
        serde_json::Value::String(s) => {
            let s = s.trim();
            let split = s
                .char_indices()
                .find(|(_, c)| c.is_ascii_alphabetic())
                .map_or(s.len(), |(i, _)| i);
            let n: f64 = s[..split].trim().parse().ok()?;
            let unit = s[split..].trim();
            Some(n * if unit.is_empty() { 1.0 } else { unit_meters(unit)? })
        }
        _ => None,
    }
}

/// A point in any of the forms Elasticsearch accepts: `{lat, lon}`, `[lon, lat]`, `"lat,lon"`, a geohash,
/// WKT `POINT (lon lat)` or GeoJSON → (lat, lon).
pub fn parse_point(v: &serde_json::Value) -> Option<(f64, f64)> {
    use serde_json::Value as J;
    let num = |x: &J| match x {
        J::Number(n) => n.as_f64(),
        J::String(s) => s.trim().parse().ok(),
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
                return Some((a.trim().parse().ok()?, b.trim().parse().ok()?));
            }
            let upper = s.to_ascii_uppercase();
            if let Some(rest) = upper.strip_prefix("POINT") {
                let inner = rest.trim().strip_prefix('(')?.strip_suffix(')')?;
                let mut it = inner.split_whitespace();
                let lon: f64 = it.next()?.parse().ok()?;
                let lat: f64 = it.next()?.parse().ok()?;
                return Some((lat, lon));
            }
            geohash_center(s)
        }
        _ => None,
    }
}

const GEOHASH_ALPHABET: &[u8] = b"0123456789bcdefghjkmnpqrstuvwxyz";

/// Bounds of a geohash cell: (min_lat, max_lat, min_lon, max_lon).
pub fn geohash_bounds(hash: &str) -> Option<(f64, f64, f64, f64)> {
    if hash.is_empty() || hash.len() > 12 {
        return None;
    }
    let (mut lat, mut lon) = ((-90.0f64, 90.0f64), (-180.0f64, 180.0f64));
    let mut even = true;
    for c in hash.bytes() {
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

fn geohash_center(hash: &str) -> Option<(f64, f64)> {
    let (a, b, c, d) = geohash_bounds(hash)?;
    Some(((a + b) / 2.0, (c + d) / 2.0))
}

#[cfg(test)]
mod distance_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn containment_of_points_and_shapes() {
        let square =
            |x0: f64, y0: f64, x1: f64, y1: f64| vec![vec![vec![(x0, y0), (x1, y0), (x1, y1), (x0, y1), (x0, y0)]]];
        let big = square(0.0, 0.0, 10.0, 10.0);
        assert!(point_in_shape(5.0, 5.0, &big));
        assert!(!point_in_shape(11.0, 5.0, &big));
        assert!(shape_within(&square(2.0, 2.0, 4.0, 4.0), &big));
        assert!(!shape_within(&square(8.0, 8.0, 12.0, 12.0), &big));
        assert!(!shape_within(&big, &square(2.0, 2.0, 4.0, 4.0)));
        assert!(!shape_within(&square(20.0, 20.0, 21.0, 21.0), &big));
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
        assert!((lat - 57.64911).abs() < 1e-5 && (lon - 10.40744).abs() < 1e-5);
        let (a, b, c, d) = geohash_bounds("u4").unwrap();
        assert!(a < 57.6 && 57.6 < b && c < 10.4 && 10.4 < d);
    }
}
