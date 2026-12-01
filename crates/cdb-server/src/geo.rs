//! Геометрия для geo_bounding_box и geo_shape (intersects). Точки квантуются как в Lucene (`GeoEncodingUtils`),
//! чтобы границы прямоугольника совпадали с Elasticsearch.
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

/// Точка внутри прямоугольника (top_left, bottom_right), с переходом через линию перемены дат.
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
            // вершина одного внутри другого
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

pub fn shapes_intersect(shape: &[Rings], query: &[Rings], qb: (f64, f64, f64, f64)) -> bool {
    let sb = bbox(shape);
    if sb.1 < qb.0 || sb.0 > qb.1 || sb.3 < qb.2 || sb.2 > qb.3 {
        return false;
    }
    polys_intersect(shape, query)
}
