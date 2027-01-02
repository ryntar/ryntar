//! Geo commands on sorted sets, as in Redis (geo.c, geohash.c, geohash_helper.c): a point is a member whose
//! score is its 52-bit geohash; searches look at the 9 cells around the centre.
use super::{float, syntax};
use crate::ctx::wrongtype;
use crate::ctx::{note, Ctx};
use crate::num::parse_f64;
use crate::resp::Reply;
use crate::types::{Bytes, Value, ZSet};

const STEP_MAX: u32 = 26;
const LAT_MIN: f64 = -85.051_128_78;
const LAT_MAX: f64 = 85.051_128_78;
const LON_MIN: f64 = -180.0;
const LON_MAX: f64 = 180.0;
const D_R: f64 = std::f64::consts::PI / 180.0;
const EARTH_R: f64 = 6_372_797.560_856;
const MERCATOR_MAX: f64 = 20_037_726.37;

#[derive(Clone, Copy, PartialEq, Default)]
struct Hash {
    bits: u64,
    step: u32,
}

#[derive(Clone, Copy, Default)]
struct Area {
    lat: (f64, f64),
    lon: (f64, f64),
}

fn interleave(x: u32, y: u32) -> u64 {
    const B: [u64; 5] = [
        0x5555_5555_5555_5555,
        0x3333_3333_3333_3333,
        0x0F0F_0F0F_0F0F_0F0F,
        0x00FF_00FF_00FF_00FF,
        0x0000_FFFF_0000_FFFF,
    ];
    const S: [u32; 5] = [1, 2, 4, 8, 16];
    let (mut x, mut y) = (x as u64, y as u64);
    for i in (0..5).rev() {
        x = (x | (x << S[i])) & B[i];
        y = (y | (y << S[i])) & B[i];
    }
    x | (y << 1)
}

fn deinterleave(v: u64) -> u64 {
    const B: [u64; 6] = [
        0x5555_5555_5555_5555,
        0x3333_3333_3333_3333,
        0x0F0F_0F0F_0F0F_0F0F,
        0x00FF_00FF_00FF_00FF,
        0x0000_FFFF_0000_FFFF,
        0x0000_0000_FFFF_FFFF,
    ];
    const S: [u32; 6] = [0, 1, 2, 4, 8, 16];
    let (mut x, mut y) = (v, v >> 1);
    for i in 0..6 {
        x = (x | (x >> S[i])) & B[i];
        y = (y | (y >> S[i])) & B[i];
    }
    x | (y << 32)
}

fn encode(lon_r: (f64, f64), lat_r: (f64, f64), lon: f64, lat: f64, step: u32) -> Option<Hash> {
    if step > 32 || step == 0 || !(LON_MIN..=LON_MAX).contains(&lon) || !(LAT_MIN..=LAT_MAX).contains(&lat) {
        return None;
    }
    if lat < lat_r.0 || lat > lat_r.1 || lon < lon_r.0 || lon > lon_r.1 {
        return None;
    }
    let lat_off = (lat - lat_r.0) / (lat_r.1 - lat_r.0) * (1u64 << step) as f64;
    let lon_off = (lon - lon_r.0) / (lon_r.1 - lon_r.0) * (1u64 << step) as f64;
    Some(Hash {
        bits: interleave(lat_off as u32, lon_off as u32),
        step,
    })
}

fn encode_wgs(lon: f64, lat: f64, step: u32) -> Option<Hash> {
    encode((LON_MIN, LON_MAX), (LAT_MIN, LAT_MAX), lon, lat, step)
}

fn decode(h: Hash) -> Option<Area> {
    if h.bits == 0 && h.step == 0 {
        return None;
    }
    let sep = deinterleave(h.bits);
    let (ilat, ilon) = (sep as u32 as f64, (sep >> 32) as u32 as f64);
    let div = (1u64 << h.step) as f64;
    let (lat_s, lon_s) = (LAT_MAX - LAT_MIN, LON_MAX - LON_MIN);
    Some(Area {
        lat: (LAT_MIN + (ilat / div) * lat_s, LAT_MIN + ((ilat + 1.0) / div) * lat_s),
        lon: (LON_MIN + (ilon / div) * lon_s, LON_MIN + ((ilon + 1.0) / div) * lon_s),
    })
}

/// The point of a score.
fn point(score: f64) -> Option<(f64, f64)> {
    let a = decode(Hash {
        bits: score as u64,
        step: STEP_MAX,
    })?;
    let lon = ((a.lon.0 + a.lon.1) / 2.0).clamp(LON_MIN, LON_MAX);
    let lat = ((a.lat.0 + a.lat.1) / 2.0).clamp(LAT_MIN, LAT_MAX);
    Some((lon, lat))
}

fn align52(h: Hash) -> u64 {
    h.bits << (52 - h.step * 2)
}

fn move_x(h: &mut Hash, d: i8) {
    if d == 0 {
        return;
    }
    let mut x = h.bits & 0xaaaa_aaaa_aaaa_aaaa;
    let y = h.bits & 0x5555_5555_5555_5555;
    let zz = 0x5555_5555_5555_5555u64 >> (64 - h.step * 2);
    if d > 0 {
        x = x.wrapping_add(zz + 1);
    } else {
        x |= zz;
        x = x.wrapping_sub(zz + 1);
    }
    x &= 0xaaaa_aaaa_aaaa_aaaau64 >> (64 - h.step * 2);
    h.bits = x | y;
}

fn move_y(h: &mut Hash, d: i8) {
    if d == 0 {
        return;
    }
    let x = h.bits & 0xaaaa_aaaa_aaaa_aaaa;
    let mut y = h.bits & 0x5555_5555_5555_5555;
    let zz = 0xaaaa_aaaa_aaaa_aaaau64 >> (64 - h.step * 2);
    if d > 0 {
        y = y.wrapping_add(zz + 1);
    } else {
        y |= zz;
        y = y.wrapping_sub(zz + 1);
    }
    y &= 0x5555_5555_5555_5555u64 >> (64 - h.step * 2);
    h.bits = x | y;
}

fn moved(h: Hash, dx: i8, dy: i8) -> Hash {
    let mut n = h;
    move_x(&mut n, dx);
    move_y(&mut n, dy);
    n
}

fn lat_distance(a: f64, b: f64) -> f64 {
    EARTH_R * ((b * D_R) - (a * D_R)).abs()
}

pub fn distance(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let (lon1r, lon2r) = (lon1 * D_R, lon2 * D_R);
    let v = ((lon2r - lon1r) / 2.0).sin();
    if v == 0.0 {
        return lat_distance(lat1, lat2);
    }
    let (lat1r, lat2r) = (lat1 * D_R, lat2 * D_R);
    let u = ((lat2r - lat1r) / 2.0).sin();
    let a = u * u + lat1r.cos() * lat2r.cos() * v * v;
    2.0 * EARTH_R * a.sqrt().asin()
}

#[derive(Clone, Copy)]
enum Shape {
    Radius(f64),
    Box(f64, f64),
}

struct Search {
    lon: f64,
    lat: f64,
    shape: Shape,
    /// Meters in one unit.
    conv: f64,
}

impl Search {
    /// The distance to a point when it is inside, in meters.
    fn within(&self, lon: f64, lat: f64) -> Option<f64> {
        match self.shape {
            Shape::Radius(r) => {
                let d = distance(self.lon, self.lat, lon, lat);
                (d <= r * self.conv).then_some(d)
            }
            Shape::Box(w, h) => {
                let (w, h) = (w * self.conv, h * self.conv);
                if lat_distance(self.lat, lat) > h / 2.0 {
                    return None;
                }
                if distance(lon, lat, self.lon, lat) > w / 2.0 {
                    return None;
                }
                Some(distance(self.lon, self.lat, lon, lat))
            }
        }
    }

    fn bounds(&self) -> [f64; 4] {
        let (hh, hw) = match self.shape {
            Shape::Radius(r) => (r * self.conv, r * self.conv),
            Shape::Box(w, h) => (h * self.conv / 2.0, w * self.conv / 2.0),
        };
        let lat_d = (hh / EARTH_R) / D_R;
        let top = (hw / EARTH_R / ((self.lat + lat_d) * D_R).cos()) / D_R;
        let bottom = (hw / EARTH_R / ((self.lat - lat_d) * D_R).cos()) / D_R;
        let south = self.lat < 0.0;
        [
            if south { self.lon - bottom } else { self.lon - top },
            self.lat - lat_d,
            if south { self.lon + bottom } else { self.lon + top },
            self.lat + lat_d,
        ]
    }

    /// The centre cell and its 8 neighbours (zero where not needed): centre, N, S, E, W, NE, NW, SE, SW.
    fn cells(&self) -> [Hash; 9] {
        let b = self.bounds();
        let (min_lon, min_lat, max_lon, max_lat) = (b[0], b[1], b[2], b[3]);
        let r = match self.shape {
            Shape::Radius(r) => r,
            Shape::Box(w, h) => ((w / 2.0) * (w / 2.0) + (h / 2.0) * (h / 2.0)).sqrt(),
        } * self.conv;
        let mut steps = steps_by_radius(r, self.lat);
        let build = |steps: u32| {
            let h = encode_wgs(self.lon, self.lat, steps).unwrap_or_default();
            [
                h,
                moved(h, 0, 1),
                moved(h, 0, -1),
                moved(h, 1, 0),
                moved(h, -1, 0),
                moved(h, 1, 1),
                moved(h, -1, 1),
                moved(h, 1, -1),
                moved(h, -1, -1),
            ]
        };
        let mut n = build(steps);
        let area = |h: Hash| decode(h).unwrap_or_default();
        let dec = area(n[1]).lat.1 < max_lat
            || area(n[2]).lat.0 > min_lat
            || area(n[3]).lon.1 < max_lon
            || area(n[4]).lon.0 > min_lon;
        if steps > 1 && dec {
            steps -= 1;
            n = build(steps);
        }
        if steps >= 2 {
            let a = area(n[0]);
            let z = Hash::default();
            if a.lat.0 < min_lat {
                n[2] = z;
                n[8] = z;
                n[7] = z;
            }
            if a.lat.1 > max_lat {
                n[1] = z;
                n[5] = z;
                n[6] = z;
            }
            if a.lon.0 < min_lon {
                n[4] = z;
                n[8] = z;
                n[6] = z;
            }
            if a.lon.1 > max_lon {
                n[3] = z;
                n[7] = z;
                n[5] = z;
            }
        }
        n
    }
}

fn steps_by_radius(mut r: f64, lat: f64) -> u32 {
    if r == 0.0 {
        return 26;
    }
    let mut step: i32 = 1;
    while r < MERCATOR_MAX {
        r *= 2.0;
        step += 1;
    }
    step -= 2;
    if !(-66.0..=66.0).contains(&lat) {
        step -= 1;
        if !(-80.0..=80.0).contains(&lat) {
            step -= 1;
        }
    }
    step.clamp(1, 26) as u32
}

struct Found {
    member: Bytes,
    dist: f64,
    score: f64,
    lon: f64,
    lat: f64,
}

/// The members inside the search, in the order Redis finds them; with `limit`, it stops at that many.
fn find(z: &ZSet, s: &Search, limit: usize) -> Vec<Found> {
    let cells = s.cells();
    let mut out = Vec::new();
    let mut last: Option<usize> = None;
    for (i, h) in cells.iter().enumerate() {
        if h.bits == 0 && h.step == 0 {
            continue;
        }
        if let Some(l) = last {
            if cells[l] == *h {
                continue;
            }
        }
        if limit > 0 && out.len() >= limit {
            break;
        }
        let min = align52(*h) as f64;
        let max = align52(Hash {
            bits: h.bits + 1,
            step: h.step,
        }) as f64;
        let r = &z.by_score;
        for (sc, m) in r.slice(r.count_while(|s, _| s.0 < min), r.count_while(|s, _| s.0 < max)) {
            if let Some((lon, lat)) = point(sc.0) {
                if let Some(d) = s.within(lon, lat) {
                    out.push(Found {
                        member: m.clone(),
                        dist: d,
                        score: sc.0,
                        lon,
                        lat,
                    });
                }
            }
            if limit > 0 && out.len() >= limit {
                break;
            }
        }
        last = Some(i);
    }
    out
}

/// A double as `%.17Lf` with trailing zeros cut (`addReplyHumanLongDouble`).
fn human(x: f64) -> String {
    let mut s = format!("{x:.17}");
    if s.contains('.') {
        while s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
    }
    if s == "-0" {
        s = "0".into();
    }
    s
}

/// A distance with 4 decimals (`fixedpoint_d2string`).
fn dist_text(d: f64) -> Reply {
    if d == 0.0 {
        return Reply::Bulk(b"0.0000".to_vec());
    }
    let v = (d * 10000.0).round_ties_even() as i64;
    let (neg, a) = (v < 0, v.unsigned_abs());
    Reply::Bulk(format!("{}{}.{:04}", if neg { "-" } else { "" }, a / 10000, a % 10000).into_bytes())
}

fn lonlat(a: &[Bytes]) -> Result<(f64, f64), Reply> {
    let lon = float(&a[0])?;
    let lat = float(&a[1])?;
    if !(LON_MIN..=LON_MAX).contains(&lon) || !(LAT_MIN..=LAT_MAX).contains(&lat) {
        return Err(Reply::err(format!(
            "ERR invalid longitude,latitude pair {lon:.6},{lat:.6}"
        )));
    }
    Ok((lon, lat))
}

fn unit(u: &[u8]) -> Result<f64, Reply> {
    match String::from_utf8_lossy(u).to_ascii_lowercase().as_str() {
        "m" => Ok(1.0),
        "km" => Ok(1000.0),
        "ft" => Ok(0.3048),
        "mi" => Ok(1609.34),
        _ => Err(Reply::err("ERR unsupported unit provided. please use M, KM, FT, MI")),
    }
}

fn num(b: &[u8], what: &str) -> Result<f64, Reply> {
    parse_f64(b).ok_or_else(|| Reply::err(format!("ERR need numeric {what}")))
}

pub fn geoadd(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let mut at = 2;
    let (mut nx, mut xx) = (false, false);
    while at < a.len() {
        match String::from_utf8_lossy(&a[at]).to_ascii_lowercase().as_str() {
            "nx" => nx = true,
            "xx" => xx = true,
            "ch" => {}
            _ => break,
        }
        at += 1;
    }
    if !(a.len() - at).is_multiple_of(3) || (xx && nx) {
        return syntax();
    }
    let mut argv: Vec<Bytes> = vec![b"zadd".to_vec()];
    argv.extend(a[1..at].iter().cloned());
    for t in a[at..].chunks(3) {
        let (lon, lat) = match lonlat(t) {
            Ok(x) => x,
            Err(e) => return e,
        };
        let h = encode_wgs(lon, lat, STEP_MAX).unwrap_or_default();
        argv.push(align52(h).to_string().into_bytes());
        argv.push(t[2].clone());
    }
    super::zset::zadd(c, &argv)
}

pub fn geohash(c: &mut Ctx, a: &[Bytes]) -> Reply {
    const ALPHA: &[u8] = b"0123456789bcdefghjkmnpqrstuvwxyz";
    let z = match c.zset_of(&a[1]) {
        Ok(z) => z,
        Err(e) => return e,
    };
    Reply::Array(
        a[2..]
            .iter()
            .map(|m| {
                let Some((lon, lat)) = z.and_then(|z| z.score(m)).and_then(point) else {
                    return Reply::Nil;
                };
                let h = encode((-180.0, 180.0), (-90.0, 90.0), lon, lat, 26).unwrap_or_default();
                let s: Vec<u8> = (0..11)
                    .map(|i| {
                        let idx = if i == 10 {
                            0
                        } else {
                            (h.bits >> (52 - (i + 1) * 5)) & 0x1f
                        };
                        ALPHA[idx as usize]
                    })
                    .collect();
                Reply::Bulk(s)
            })
            .collect(),
    )
}

pub fn geopos(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let z = match c.zset_of(&a[1]) {
        Ok(z) => z,
        Err(e) => return e,
    };
    Reply::Array(
        a[2..]
            .iter()
            .map(|m| match z.and_then(|z| z.score(m)).and_then(point) {
                Some((lon, lat)) => Reply::Array(vec![Reply::DoubleText(human(lon)), Reply::DoubleText(human(lat))]),
                None => Reply::NilArray,
            })
            .collect(),
    )
}

pub fn geodist(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let conv = match a.len() {
        4 => 1.0,
        5 => match unit(&a[4]) {
            Ok(u) => u,
            Err(e) => return e,
        },
        _ => return syntax(),
    };
    let z = match c.zset_of(&a[1]) {
        Ok(Some(z)) => z,
        Ok(None) => return Reply::Nil,
        Err(e) => return e,
    };
    let (Some(p1), Some(p2)) = (z.score(&a[2]).and_then(point), z.score(&a[3]).and_then(point)) else {
        return Reply::Nil;
    };
    dist_text(distance(p1.0, p1.1, p2.0, p2.1) / conv)
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Radius,
    ByMember,
    Search,
    SearchStore,
}

pub fn georadius(c: &mut Ctx, a: &[Bytes]) -> Reply {
    generic(c, a, Kind::Radius, false)
}
pub fn georadius_ro(c: &mut Ctx, a: &[Bytes]) -> Reply {
    generic(c, a, Kind::Radius, true)
}
pub fn georadiusbymember(c: &mut Ctx, a: &[Bytes]) -> Reply {
    generic(c, a, Kind::ByMember, false)
}
pub fn georadiusbymember_ro(c: &mut Ctx, a: &[Bytes]) -> Reply {
    generic(c, a, Kind::ByMember, true)
}
pub fn geosearch(c: &mut Ctx, a: &[Bytes]) -> Reply {
    generic(c, a, Kind::Search, true)
}
pub fn geosearchstore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    generic(c, a, Kind::SearchStore, false)
}

fn generic(c: &mut Ctx, a: &[Bytes], kind: Kind, nostore: bool) -> Reply {
    let src = if kind == Kind::SearchStore { &a[2] } else { &a[1] };
    let held = c.shared(src);
    let z = match held.as_deref() {
        None => None,
        Some(Value::ZSet(z)) => Some(z),
        Some(_) => return wrongtype(),
    };
    let member_point = |m: &[u8]| z.as_ref().and_then(|z| z.score(m)).and_then(point);
    let mut center: Option<(f64, f64)> = None;
    let mut shape: Option<Shape> = None;
    let mut conv = 1.0;
    let base;
    match kind {
        Kind::Radius => {
            base = 6;
            match lonlat(&a[2..4]) {
                Ok(p) => center = Some(p),
                Err(e) => return e,
            }
            match radius(&a[4..6]) {
                Ok((r, u)) => (shape, conv) = (Some(Shape::Radius(r)), u),
                Err(e) => return e,
            }
        }
        Kind::ByMember => {
            base = 5;
            if z.is_some() {
                match member_point(&a[2]) {
                    Some(p) => center = Some(p),
                    None => return Reply::err("ERR could not decode requested zset member"),
                }
                match radius(&a[3..5]) {
                    Ok((r, u)) => (shape, conv) = (Some(Shape::Radius(r)), u),
                    Err(e) => return e,
                }
            }
        }
        Kind::Search => base = 2,
        Kind::SearchStore => base = 3,
    }
    let search = matches!(kind, Kind::Search | Kind::SearchStore);
    let mut store: Option<Bytes> = (kind == Kind::SearchStore).then(|| a[1].clone());
    let (mut withdist, mut withhash, mut withcoord, mut any) = (false, false, false, false);
    let (mut frommember, mut fromloc, mut byradius, mut bybox) = (false, false, false, false);
    let mut storedist = false;
    let mut sort: i8 = 0;
    let mut count: i64 = 0;
    let mut i = base;
    while i < a.len() {
        let rem = a.len() - i - 1;
        let o = String::from_utf8_lossy(&a[i]).to_ascii_lowercase();
        match o.as_str() {
            "withdist" => withdist = true,
            "withhash" => withhash = true,
            "withcoord" => withcoord = true,
            "any" => any = true,
            "asc" => sort = 1,
            "desc" => sort = -1,
            "count" if rem >= 1 => {
                match crate::num::parse_i64(&a[i + 1]) {
                    Some(n) if n > 0 => count = n,
                    Some(_) => return Reply::err("ERR COUNT must be > 0"),
                    None => return super::not_int(),
                }
                i += 1;
            }
            "store" | "storedist" if rem >= 1 && !nostore && !search => {
                store = Some(a[i + 1].clone());
                storedist = o == "storedist";
                i += 1;
            }
            "storedist" if kind == Kind::SearchStore => storedist = true,
            "frommember" if rem >= 1 && search && !fromloc => {
                if z.is_some() {
                    match member_point(&a[i + 1]) {
                        Some(p) => center = Some(p),
                        None => return Reply::err("ERR could not decode requested zset member"),
                    }
                }
                frommember = true;
                i += 1;
            }
            "fromlonlat" if rem >= 2 && search && !frommember => {
                match lonlat(&a[i + 1..i + 3]) {
                    Ok(p) => center = Some(p),
                    Err(e) => return e,
                }
                fromloc = true;
                i += 2;
            }
            "byradius" if rem >= 2 && search && !bybox => {
                match radius(&a[i + 1..i + 3]) {
                    Ok((r, u)) => (shape, conv) = (Some(Shape::Radius(r)), u),
                    Err(e) => return e,
                }
                byradius = true;
                i += 2;
            }
            "bybox" if rem >= 3 && search && !byradius => {
                let (w, h) = match (num(&a[i + 1], "width"), num(&a[i + 2], "height")) {
                    (Ok(w), Ok(h)) => (w, h),
                    (Err(e), _) | (_, Err(e)) => return e,
                };
                if w < 0.0 || h < 0.0 {
                    return Reply::err("ERR height or width cannot be negative");
                }
                match unit(&a[i + 3]) {
                    Ok(u) => (shape, conv) = (Some(Shape::Box(w, h)), u),
                    Err(e) => return e,
                }
                bybox = true;
                i += 3;
            }
            _ => return syntax(),
        }
        i += 1;
    }
    if store.is_some() && (withdist || withhash || withcoord) {
        return Reply::err(format!(
            "ERR {} is not compatible with WITHDIST, WITHHASH and WITHCOORD options",
            if kind == Kind::SearchStore {
                "GEOSEARCHSTORE"
            } else {
                "STORE option in GEORADIUS"
            }
        ));
    }
    if search && !(frommember || fromloc) {
        return Reply::err(format!(
            "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for {}",
            String::from_utf8_lossy(&a[0])
        ));
    }
    if search && !(byradius || bybox) {
        return Reply::err(format!(
            "ERR exactly one of BYRADIUS and BYBOX can be specified for {}",
            String::from_utf8_lossy(&a[0])
        ));
    }
    if any && count == 0 {
        return Reply::err("ERR the ANY argument requires COUNT argument");
    }
    let Some(z) = z else {
        if let Some(dst) = store {
            if c.del(&dst) {
                c.notify(note::GENERIC, "del", &dst);
            }
            return Reply::Int(0);
        }
        return Reply::Array(vec![]);
    };
    if count != 0 && sort == 0 && !any {
        sort = 1;
    }
    let (Some((lon, lat)), Some(shape)) = (center, shape) else {
        return syntax();
    };
    let s = Search { lon, lat, shape, conv };
    let mut found = find(z, &s, if any { count as usize } else { 0 });
    if found.is_empty() && store.is_none() {
        return Reply::Array(vec![]);
    }
    if sort == 1 {
        found.sort_by(|x, y| x.dist.partial_cmp(&y.dist).unwrap_or(std::cmp::Ordering::Equal));
    } else if sort == -1 {
        found.sort_by(|x, y| y.dist.partial_cmp(&x.dist).unwrap_or(std::cmp::Ordering::Equal));
    }
    let n = if count == 0 {
        found.len()
    } else {
        found.len().min(count as usize)
    };
    found.truncate(n);
    if let Some(dst) = store {
        let items: Vec<(Bytes, f64)> = found
            .into_iter()
            .map(|f| {
                let sc = if storedist { f.dist / conv } else { f.score };
                (f.member, sc)
            })
            .collect();
        let ev = if search { "geosearchstore" } else { "georadiusstore" };
        return super::zmulti::store(c, &dst, items, ev);
    }
    let opts = withdist as usize + withcoord as usize + withhash as usize;
    let mut room = super::Room::new();
    super::array(
        found
            .into_iter()
            .map(|f| {
                if opts == 0 {
                    return Reply::Bulk(f.member);
                }
                let mut v = vec![Reply::Bulk(f.member)];
                if withdist {
                    v.push(dist_text(f.dist / conv));
                }
                if withhash {
                    v.push(Reply::Int(f.score as i64));
                }
                if withcoord {
                    v.push(Reply::Array(vec![
                        Reply::DoubleText(human(f.lon)),
                        Reply::DoubleText(human(f.lat)),
                    ]));
                }
                Reply::Array(v)
            })
            .map(|r| room.fit(r)),
    )
}

fn radius(a: &[Bytes]) -> Result<(f64, f64), Reply> {
    let r = num(&a[0], "radius")?;
    if r < 0.0 {
        return Err(Reply::err("ERR radius cannot be negative"));
    }
    Ok((r, unit(&a[1])?))
}
