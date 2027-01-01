//! A reader of MaxMind DB files (`.mmdb`): what a database says of the network an IP address is in.
//!
//! Written after the public description of the format (maxmind.github.io/MaxMind-DB). A file comes from outside and may be
//! damaged or made to do harm: every place is checked before it is read, and the values of one record have a limit in
//! number, bytes and depth, since pointers let a small file stand for a huge value.
//!
//! The file is read in pages as they are needed, not mapped: a mapped file that somebody cuts short ends the process.
use rdb_common::sync::{Arc, RwLock};
use serde_json::{Map, Number, Value as J};
use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt;

const MARKER: &[u8] = b"\xAB\xCD\xEFMaxMind.com";
/// The metadata is in the last bytes of the file.
const METADATA: u64 = 128 << 10;
/// Zero bytes between the search tree and the data.
const GAP: u64 = 16;

const PAGE: u64 = 8 << 10;
/// Pages kept of one file: the upper levels of its tree are in every search.
const PAGES: usize = 2 << 10;

/// Limits of one record: values in it, bytes of its texts, maps and lists in one another.
const VALUES: usize = 20_000;
const BYTES: usize = 1 << 20;
const DEPTH: usize = 32;

type Page = Arc<Vec<u8>>;

pub struct Reader {
    file: File,
    len: u64,
    pages: RwLock<HashMap<u64, Page>>,
    nodes: u64,
    /// bytes of a node, which is two records
    node: u64,
    v6: bool,
    /// where the data begins, and its length
    data: u64,
    data_len: u64,
    /// where the addresses of IPv4 begin in a tree of IPv6
    v4: u64,
    /// such as `GeoLite2-City`
    pub kind: String,
    /// when the database was made, in seconds since 1970
    pub built: u64,
}

fn bad<T>(what: &str) -> Result<T, String> {
    Err(format!("the MaxMind DB file is damaged: {what}"))
}

/// A part of the file whose values are read, and what may still be read.
struct Section<'a> {
    of: &'a Reader,
    start: u64,
    len: u64,
    values: usize,
    bytes: usize,
    /// the page of the last read
    last: Option<(u64, Page)>,
}

impl Reader {
    pub fn open(file: File) -> Result<Reader, String> {
        let len = file.metadata().map_err(|e| e.to_string())?.len();
        let mut r = Reader {
            file,
            len,
            pages: Default::default(),
            nodes: 0,
            node: 0,
            v6: false,
            data: 0,
            data_len: 0,
            v4: 0,
            kind: String::new(),
            built: 0,
        };
        let from = len.saturating_sub(METADATA);
        let mut tail = vec![0; (len - from) as usize];
        r.file.read_exact_at(&mut tail, from).map_err(|e| e.to_string())?;
        let Some(at) = memchr::memmem::rfind(&tail, MARKER) else {
            return Err("could not find a MaxMind DB metadata marker in this file".into());
        };
        let start = from + (at + MARKER.len()) as u64;
        let mut section = r.section(start, len - start);
        let (meta, _) = section.value(0, 0)?;
        let number = |k: &str| meta.get(k).and_then(J::as_u64);
        let (Some(nodes), Some(bits), Some(version)) =
            (number("node_count"), number("record_size"), number("ip_version"))
        else {
            return bad("its metadata is not complete");
        };
        if number("binary_format_major_version") != Some(2) {
            return bad("its format is of another version");
        }
        if !matches!(bits, 24 | 28 | 32) || !matches!(version, 4 | 6) || nodes > u32::MAX as u64 {
            return bad("its metadata makes no sense");
        }
        let kind = meta.get("database_type").and_then(J::as_str).unwrap_or("").to_string();
        let built = number("build_epoch").unwrap_or(0);
        let node = bits / 4;
        let data = nodes * node + GAP;
        let end = from + at as u64;
        if data > end {
            return bad("the search tree is longer than the file");
        }
        (r.nodes, r.node, r.v6, r.kind, r.built) = (nodes, node, version == 6, kind, built);
        (r.data, r.data_len) = (data, end - data);
        if r.v6 {
            let mut last = None;
            for _ in 0..96 {
                if r.v4 >= nodes {
                    break;
                }
                r.v4 = r.child(r.v4, false, &mut last)?;
            }
        }
        Ok(r)
    }

    fn page(&self, n: u64) -> Result<Page, String> {
        if let Some(p) = self.pages.read().ok().and_then(|p| p.get(&n).cloned()) {
            return Ok(p);
        }
        let at = n * PAGE;
        let mut bytes = vec![0; PAGE.min(self.len.saturating_sub(at)) as usize];
        let read = self.file.read_exact_at(&mut bytes, at);
        read.map_err(|e| format!("the MaxMind DB file cannot be read: {e}"))?;
        let page = Arc::new(bytes);
        if let Ok(mut all) = self.pages.write() {
            if all.len() >= PAGES {
                // (those in use come back at once)
                all.clear();
            }
            all.insert(n, page.clone());
        }
        Ok(page)
    }

    /// Forgets the pages; how many bytes they were.
    pub fn shrink(&self) -> usize {
        match self.pages.try_write() {
            Ok(mut p) => std::mem::take(&mut *p).len() * PAGE as usize,
            Err(_) => 0,
        }
    }

    /// Fills `out` from byte `at` of the file on, which the caller knows to be there.
    fn read(&self, mut at: u64, mut out: &mut [u8], last: &mut Option<(u64, Page)>) -> Result<(), String> {
        while !out.is_empty() {
            let n = at / PAGE;
            let page = match last {
                Some((there, p)) if *there == n => p.clone(),
                _ => {
                    let p = self.page(n)?;
                    *last = Some((n, p.clone()));
                    p
                }
            };
            let Some(from) = page.get((at % PAGE) as usize..).filter(|p| !p.is_empty()) else {
                return bad("it ends too early");
            };
            let part = from.len().min(out.len());
            let (now, rest) = out.split_at_mut(part);
            now.copy_from_slice(&from[..part]);
            out = rest;
            at += part as u64;
        }
        Ok(())
    }

    /// The record of a node for the next bit of an address.
    fn child(&self, node: u64, one: bool, last: &mut Option<(u64, Page)>) -> Result<u64, String> {
        let mut b = [0u8; 8];
        let b = &mut b[..self.node as usize];
        self.read(node * self.node, b, last)?;
        let number = |b: &[u8]| b.iter().fold(0u64, |n, x| n << 8 | *x as u64);
        Ok(match (self.node, one) {
            // (the byte in the middle has the upper bits of both)
            (7, false) => (b[3] as u64 >> 4) << 24 | number(&b[..3]),
            (7, true) => (b[3] as u64 & 15) << 24 | number(&b[4..]),
            (n, false) => number(&b[..n as usize / 2]),
            (n, true) => number(&b[n as usize / 2..]),
        })
    }

    fn section(&self, start: u64, len: u64) -> Section<'_> {
        Section {
            of: self,
            start,
            len,
            values: VALUES,
            bytes: BYTES,
            last: None,
        }
    }

    /// The record for an address (its 4 or 16 bytes) and the bits of the network it is for.
    pub fn find(&self, address: &[u8]) -> Result<Option<(J, u32)>, String> {
        // (the bits of an IPv6 address would lead to the network of another one)
        if !self.v6 && address.len() == 16 {
            return Ok(None);
        }
        let mut last = None;
        let mut at = if self.v6 && address.len() == 4 { self.v4 } else { 0 };
        let mut bits = 0;
        for i in 0..address.len() * 8 {
            if at >= self.nodes {
                break;
            }
            let one = address[i / 8] >> (7 - i % 8) & 1 == 1;
            at = self.child(at, one, &mut last)?;
            bits += 1;
        }
        if at <= self.nodes {
            return Ok(None);
        }
        let Some(offset) = (at - self.nodes).checked_sub(GAP).filter(|o| *o < self.data_len) else {
            return bad("the search tree points out of the data");
        };
        let mut section = self.section(self.data, self.data_len);
        Ok(Some((section.value(offset, 0)?.0, bits)))
    }
}

impl Section<'_> {
    fn read(&mut self, at: u64, out: &mut [u8]) -> Result<(), String> {
        match at.checked_add(out.len() as u64) {
            Some(end) if end <= self.len => self.of.read(self.start + at, out, &mut self.last),
            _ => bad("a value goes past the end"),
        }
    }

    /// The number in the next `n` bytes, at most eight.
    fn number(&mut self, at: u64, n: u64) -> Result<u64, String> {
        let mut b = [0u8; 8];
        self.read(at, &mut b[8 - n as usize..])?;
        Ok(u64::from_be_bytes(b))
    }

    fn text(&mut self, at: u64, len: u64) -> Result<String, String> {
        if len > self.bytes as u64 {
            return bad("a record is too large");
        }
        self.bytes -= len as usize;
        crate::memgov::made(len as usize + 128, "<ingest>");
        let mut b = vec![0; len as usize];
        self.read(at, &mut b)?;
        String::from_utf8(b).or_else(|_| bad("a text is no UTF-8"))
    }

    /// The value at `at`, and where the next one begins.
    fn value(&mut self, at: u64, depth: usize) -> Result<(J, u64), String> {
        if depth > DEPTH {
            return bad("its values are nested too deep");
        }
        if self.values == 0 {
            return bad("a record has too many values");
        }
        self.values -= 1;
        let control = self.number(at, 1)?;
        let mut at = at + 1;
        let mut kind = control >> 5;
        if kind == 1 {
            let n = (control >> 3) & 3;
            let low = self.number(at, n + 1)?;
            let to = match n {
                0 => (control & 7) << 8 | low,
                1 => ((control & 7) << 16 | low) + 2048,
                2 => ((control & 7) << 24 | low) + 526_336,
                _ => low,
            };
            return Ok((self.value(to, depth + 1)?.0, at + n + 1));
        }
        if kind == 0 {
            kind = self.number(at, 1)? + 7;
            at += 1;
        }
        let mut len = control & 31;
        if len > 28 {
            let n = len - 28;
            len = self.number(at, n)? + [29, 285, 65_821][n as usize - 1];
            at += n;
        }
        let end = at.checked_add(len).filter(|e| *e <= self.len);
        let sized = |right: bool| {
            if right {
                Ok(())
            } else {
                bad("a number has a wrong size")
            }
        };
        let number = |x: f64| Number::from_f64(x).map_or(J::Null, J::Number);
        let v = match kind {
            2 => J::String(self.text(at, len)?),
            3 => {
                sized(len == 8)?;
                number(f64::from_bits(self.number(at, 8)?))
            }
            5 => {
                sized(len <= 2)?;
                J::from(self.number(at, len)?)
            }
            6 => {
                sized(len <= 4)?;
                J::from(self.number(at, len)?)
            }
            8 => {
                sized(len <= 4)?;
                J::from(self.number(at, len)? as u32 as i32)
            }
            9 => {
                sized(len <= 8)?;
                J::from(self.number(at, len)?)
            }
            15 => {
                sized(len == 4)?;
                number(f32::from_bits(self.number(at, 4)? as u32) as f64)
            }
            // (the length is the value)
            14 => {
                sized(len <= 1)?;
                return Ok((J::Bool(len == 1), at));
            }
            // (bytes, and numbers of 128 bits: no database that is read here has a use for them)
            4 | 10 => J::Null,
            7 => {
                let mut o = Map::new();
                for _ in 0..len {
                    let (k, next) = self.value(at, depth + 1)?;
                    let J::String(k) = k else {
                        return bad("the key of a map is no text");
                    };
                    let (v, next) = self.value(next, depth + 1)?;
                    at = next;
                    o.insert(k, v);
                }
                return Ok((J::Object(o), at));
            }
            11 => {
                let mut a = Vec::new();
                for _ in 0..len {
                    let (v, next) = self.value(at, depth + 1)?;
                    at = next;
                    a.push(v);
                }
                return Ok((J::Array(a), at));
            }
            _ => return bad("a value is of an unknown type"),
        };
        match end {
            Some(end) => Ok((v, end)),
            None => bad("a value goes past the end"),
        }
    }
}

/// Makes small databases for the tests.
#[cfg(test)]
pub mod make {
    use super::*;

    pub fn value(v: &J, out: &mut Vec<u8>) {
        fn head(kind: u8, len: usize, out: &mut Vec<u8>) {
            let (low, more) = match len {
                0..=28 => (len as u8, vec![]),
                29..=284 => (29, vec![(len - 29) as u8]),
                _ => (30, ((len - 285) as u16).to_be_bytes().to_vec()),
            };
            if kind > 7 {
                out.extend([low, kind - 7]);
            } else {
                out.push(kind << 5 | low);
            }
            out.extend(more);
        }
        match v {
            J::Null => head(4, 0, out),
            J::Bool(b) => head(14, *b as usize, out),
            J::Number(n) if n.is_f64() => {
                head(3, 8, out);
                out.extend(n.as_f64().unwrap().to_be_bytes());
            }
            J::Number(n) => {
                head(9, 8, out);
                out.extend(n.as_u64().unwrap().to_be_bytes());
            }
            J::String(s) => {
                head(2, s.len(), out);
                out.extend(s.bytes());
            }
            J::Array(a) => {
                head(11, a.len(), out);
                a.iter().for_each(|x| value(x, out));
            }
            J::Object(o) => {
                head(7, o.len(), out);
                for (k, x) in o {
                    value(&J::String(k.clone()), out);
                    value(x, out);
                }
            }
        }
    }

    /// A database with records of 24, 28 or 32 bits: networks (address, bits) and what is said of each.
    pub fn database(kind: &str, v6: bool, bits: u64, nets: &[(&str, u32, J)]) -> Vec<u8> {
        #[derive(Clone, Copy, PartialEq)]
        enum To {
            Nothing,
            Node(usize),
            Data(usize),
        }
        let mut tree = vec![[To::Nothing; 2]];
        let mut data = Vec::new();
        for (address, len, v) in nets {
            let offset = data.len();
            value(v, &mut data);
            let bytes = match address.parse().unwrap() {
                std::net::IpAddr::V4(a) if v6 => a.to_ipv6_compatible().octets().to_vec(),
                std::net::IpAddr::V4(a) => a.octets().to_vec(),
                std::net::IpAddr::V6(a) => a.octets().to_vec(),
            };
            let mut at = 0;
            for i in 0..*len as usize {
                let bit = (bytes[i / 8] >> (7 - i % 8) & 1) as usize;
                if i + 1 == *len as usize {
                    tree[at][bit] = To::Data(offset);
                } else if let To::Node(n) = tree[at][bit] {
                    at = n;
                } else {
                    tree.push([To::Nothing; 2]);
                    tree[at][bit] = To::Node(tree.len() - 1);
                    at = tree.len() - 1;
                }
            }
        }
        let nodes = tree.len();
        let mut out = Vec::new();
        for n in &tree {
            let [a, b] = n.map(|to| match to {
                To::Nothing => nodes as u32,
                To::Node(n) => n as u32,
                To::Data(o) => (nodes + 16 + o) as u32,
            });
            let (a, b) = (a.to_be_bytes(), b.to_be_bytes());
            match bits {
                24 => out.extend([&a[1..], &b[1..]].concat()),
                28 => out.extend([&a[1..], &[a[0] << 4 | b[0]], &b[1..]].concat()),
                _ => out.extend([a, b].concat()),
            }
        }
        out.extend([0; 16]);
        out.extend(data);
        out.extend(MARKER);
        let meta = serde_json::json!({
            "node_count": nodes, "record_size": bits, "ip_version": if v6 { 6 } else { 4 }, "database_type": kind,
            "binary_format_major_version": 2, "binary_format_minor_version": 0, "build_epoch": 1_700_000_000u64,
            "languages": ["en"], "description": {"en": "a test"},
        });
        value(&meta, &mut out);
        out
    }

    /// A reader of the bytes, over a file that has no name any more.
    pub fn reader(bytes: &[u8]) -> Result<Reader, String> {
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("ryntar-mmdb-{}-{n}", std::process::id()));
        std::fs::write(&path, bytes).unwrap();
        let file = File::open(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        Reader::open(file)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn nets() -> Vec<(&'static str, u32, J)> {
        vec![
            (
                "1.2.0.0",
                16 + 96,
                json!({"a": "x".repeat(300), "f": 1.5, "t": true, "l": [1, {"b": null}]}),
            ),
            ("1.3.0.0", 24 + 96, json!("three")),
            ("2001:db8::", 32, json!({"six": 6})),
        ]
    }

    #[test]
    fn finds_networks() {
        for bits in [24, 28, 32] {
            let r = make::reader(&make::database("T-City", true, bits, &nets())).unwrap();
            assert_eq!((r.kind.as_str(), r.built), ("T-City", 1_700_000_000));
            assert_eq!(r.find(&[1, 2, 200, 9]).unwrap(), Some((nets()[0].2.clone(), 16)));
            assert_eq!(r.find(&[1, 3, 0, 255]).unwrap(), Some((json!("three"), 24)));
            assert_eq!(r.find(&[1, 3, 1, 0]).unwrap(), None);
            let mut six = [0; 16];
            six[..4].copy_from_slice(&[0x20, 1, 0xd, 0xb8]);
            assert_eq!(r.find(&six).unwrap(), Some((json!({"six": 6}), 32)));
            six[3] = 0;
            assert_eq!(r.find(&six).unwrap(), None);
            // (after its pages are gone, too)
            assert!(r.shrink() > 0);
            assert!(r.find(&[1, 3, 0, 255]).unwrap().is_some());
        }
        let four = make::database("T", false, 24, &[("9.0.0.0", 8, json!("nine"))]);
        assert_eq!(
            make::reader(&four).unwrap().find(&[9, 1, 1, 1]).unwrap(),
            Some((json!("nine"), 8))
        );
        // (an address of 128 bits is in no network of 32)
        let four = make::database("T", false, 24, &[("32.0.0.0", 8, json!("other"))]);
        let mut six = [0; 16];
        six[..4].copy_from_slice(&[0x20, 1, 0xd, 0xb8]);
        assert_eq!(make::reader(&four).unwrap().find(&six).unwrap(), None);
    }

    #[test]
    fn a_damaged_file_is_an_error() {
        let good = make::database("T-City", true, 24, &nets());
        for n in 0..good.len() {
            assert!(make::reader(&good[..n]).is_err() || n + 200 > good.len());
        }
        let mut seed = 7u64;
        for _ in 0..3_000 {
            let mut b = good.clone();
            for _ in 0..3 {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let at = (seed >> 33) as usize % b.len();
                b[at] = (seed >> 20) as u8;
            }
            if let Ok(r) = make::reader(&b) {
                for ip in [[1, 2, 3, 4], [1, 3, 0, 1], [0, 0, 0, 0], [255; 4]] {
                    let _ = r.find(&ip);
                }
                let _ = r.find(&[0x20; 16]);
            }
        }
    }

    #[test]
    fn a_small_file_does_not_stand_for_a_huge_value() {
        // lists of 28 pointers to the list before, and a pointer to itself
        let mut data: Vec<u8> = vec![2 << 5 | 1, b'x'];
        let mut before = 0u16;
        for _ in 0..12 {
            let here = data.len() as u16;
            data.extend([28, 4]);
            for _ in 0..28 {
                data.extend([1 << 5 | (before >> 8) as u8, before as u8]);
            }
            before = here;
        }
        let circle = data.len() as u16;
        data.extend([1 << 5 | (circle >> 8) as u8, circle as u8]);
        for to in [before, circle] {
            let mut b = make::database("T", false, 24, &[("9.0.0.0", 8, json!("nine"))]);
            let marker = memchr::memmem::rfind(&b, MARKER).unwrap();
            let start = marker - 5;
            b.splice(start..marker, data.iter().copied());
            // (the one record there is)
            let node = 7 * 6 + 3;
            let nodes = start as u32 / 6 - 2;
            let old = &b[..start - 16];
            let at = old
                .chunks(3)
                .position(|c| u32::from_be_bytes([0, c[0], c[1], c[2]]) > nodes);
            let at = at.map_or(node, |i| i * 3);
            let count = (start - 16) as u32 / 6;
            b[at..at + 3].copy_from_slice(&(count + 16 + to as u32).to_be_bytes()[1..]);
            let found = make::reader(&b).unwrap().find(&[9, 1, 1, 1]);
            assert!(found.is_err(), "{found:?}");
        }
    }
}
