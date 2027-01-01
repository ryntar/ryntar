//! The tables of `_cat`: columns by name, short name or pattern (`h`), rows in an order (`s`), sizes in a unit
//! (`bytes`), as text or JSON.

use serde_json::{Map, Value as J};
use std::collections::HashMap;
use std::sync::LazyLock;

use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::util;

/// A cell: what is shown, and the size it stands for.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cell {
    text: String,
    size: Option<u64>,
    /// milliseconds, of a cell that shows a time
    took: Option<u64>,
    /// `null` in JSON
    unknown: bool,
}

impl From<Option<Cell>> for Cell {
    /// (what is not known is nothing)
    fn from(of: Option<Cell>) -> Cell {
        of.unwrap_or_else(|| Cell {
            unknown: true,
            ..Cell::from("")
        })
    }
}

impl From<String> for Cell {
    fn from(text: String) -> Cell {
        Cell {
            text,
            size: None,
            took: None,
            unknown: false,
        }
    }
}

impl From<&str> for Cell {
    fn from(text: &str) -> Cell {
        text.to_string().into()
    }
}

/// A number of bytes: shown in the unit asked for, sorted by the number.
pub fn size(bytes: u64) -> Cell {
    Cell {
        text: shown_bytes(bytes),
        size: Some(bytes),
        took: None,
        unknown: false,
    }
}

/// A time shown as `text`, sorted by its milliseconds.
pub fn took(ms: u64, text: String) -> Cell {
    Cell {
        took: Some(ms),
        ..Cell::from(text)
    }
}

/// `ByteSizeValue.toString`: one digit after the point, cut and not rounded, and none when it is 0.
pub fn shown_bytes(bytes: u64) -> String {
    let units = [(50, "pb"), (40, "tb"), (30, "gb"), (20, "mb"), (10, "kb")];
    let Some((shift, unit)) = units.into_iter().find(|(s, _)| bytes >> s > 0) else {
        return format!("{bytes}b");
    };
    let tenths = (u128::from(bytes) * 10) >> shift;
    match tenths % 10 {
        0 => format!("{}{unit}", tenths / 10),
        d => format!("{}.{d}{unit}", tenths / 10),
    }
}

/// The short names of a column of a table (as `help` of Elasticsearch lists them).
fn aliases(table: &str, col: &str) -> &'static str {
    type Names = HashMap<(&'static str, &'static str), &'static str>;
    static ALL: LazyLock<Names> = LazyLock::new(|| {
        let lines = include_str!("../data/cat/aliases.tsv").lines().rev();
        let parts = lines.filter_map(|l| {
            let (table, rest) = l.split_once('\t')?;
            let (col, names) = rest.split_once('\t')?;
            Some(((table, col), names))
        });
        parts.collect()
    });
    ALL.get(&(table, col)).copied().unwrap_or("")
}

/// Whether a column has names, which are compared as texts also where they look like numbers.
fn is_name(col: &str) -> bool {
    matches!(
        col,
        "index"
            | "alias"
            | "id"
            | "name"
            | "node"
            | "node_id"
            | "node_name"
            | "snapshot"
            | "repository"
            | "dest_index"
            | "source_index"
            | "ip"
            | "host"
            | "attr"
            | "value"
            | "component"
            | "filter"
            | "segment"
            | "pipeline"
            | "index_patterns"
            | "description"
            | "reason"
    )
}

/// A table; the columns from `right` on are aligned to the right.
pub fn table<C: Into<Cell>>(req: &Request, cols: &[&str], right: usize, rows: Vec<Vec<C>>) -> EsResult<Response> {
    table_of(req, cols, cols.len(), right, rows)
}

/// A [`table`] that shows only the first `usual` columns when none are asked for.
pub fn table_of<C: Into<Cell>>(
    req: &Request,
    cols: &[&str],
    usual: usize,
    right: usize,
    rows: Vec<Vec<C>>,
) -> EsResult<Response> {
    let segments = req.segments();
    let name = segments.get(1).map_or("", String::as_str);
    let of = |col: &str, asked: &str| col == asked || aliases(name, col).split(',').any(|a| a == asked);
    if req.flag("help") {
        let width = |l: &mut dyn Iterator<Item = usize>| l.max().unwrap_or(0);
        let short: Vec<&str> = cols.iter().map(|c| aliases(name, c)).collect();
        let (a, b) = (
            width(&mut cols.iter().map(|c| c.len())),
            width(&mut short.iter().map(|c| c.len())),
        );
        let lines = cols.iter().zip(&short);
        let text: String = lines.map(|(c, s)| format!("{c:<a$} | {s:<b$} | {c}\n")).collect();
        return Ok(Response::text(200, text));
    }
    let mut rows: Vec<Vec<Cell>> = rows
        .into_iter()
        .map(|r| r.into_iter().map(Into::into).collect())
        .collect();
    let order = req.param("s").unwrap_or("").split(',').filter(|k| !k.is_empty());
    // (a column decides once: the same one further on changes nothing)
    let mut order_by: Vec<(usize, bool, bool)> = Vec::new();
    for k in order {
        {
            let (col, desc) = match (k.strip_suffix(":desc"), k.strip_suffix(":asc")) {
                (Some(c), _) => (c, true),
                (_, Some(c)) => (c, false),
                _ => (k, false),
            };
            let i = cols.iter().position(|c| of(c, col));
            let i = i.ok_or_else(|| EsError::illegal(format!("Unable to sort by unknown sort key `{k}`")))?;
            if order_by.iter().all(|o| o.0 != i) {
                order_by.push((i, desc, is_name(cols[i])));
            }
        }
    }
    rows.sort_by(|a, b| {
        util::paced(1);
        let mut by = order_by.iter().map(|(i, desc, names)| {
            let o = compare(&a[*i], &b[*i], *names);
            if *desc {
                o.reverse()
            } else {
                o
            }
        });
        by.find(|o| o.is_ne()).unwrap_or(std::cmp::Ordering::Equal)
    });
    // the columns to show, each under the name it was asked by; once
    let mut shown: Vec<(usize, &str)> = Vec::new();
    match req.param("h") {
        None => shown.extend(cols.iter().copied().enumerate().take(usual)),
        Some(h) => {
            for asked in h.split(',') {
                for (i, col) in cols.iter().enumerate() {
                    let one = match asked.contains('*') {
                        true if crate::util::named(asked, col) => (i, *col),
                        false if of(col, asked) => (i, asked),
                        _ => continue,
                    };
                    if !shown.contains(&one) {
                        shown.push(one);
                    }
                }
            }
        }
    }
    let unit = match req.param("bytes") {
        Some("b") => Some(0),
        Some("kb") => Some(10),
        Some("mb") => Some(20),
        Some("gb") => Some(30),
        Some("tb") => Some(40),
        Some("pb") => Some(50),
        _ => None,
    };
    if let Some(shift) = unit {
        for c in rows.iter_mut().flatten() {
            if let Some(n) = c.size {
                c.text = (n >> shift).to_string();
            }
        }
    }
    if crate::http::wants_json(req) {
        let row = |r: &Vec<Cell>| -> Map<String, J> {
            let cells = shown.iter().map(|(i, name)| {
                crate::memgov::made(64 + name.len() + r[*i].text.len(), "_cat");
                let of = match r[*i].unknown {
                    true => J::Null,
                    false => J::String(r[*i].text.clone()),
                };
                (name.to_string(), of)
            });
            cells.collect()
        };
        return crate::api::ok(J::Array(rows.iter().map(|r| J::Object(row(r))).collect()));
    }
    let verbose = req.flag("v");
    let widths: Vec<usize> = shown
        .iter()
        .map(|(i, name)| {
            let cells = rows.iter().map(|r| r[*i].text.chars().count()).max().unwrap_or(0);
            cells.max(if verbose { name.chars().count() } else { 0 })
        })
        .collect();
    let mut out = String::new();
    let mut line = |cells: &mut dyn Iterator<Item = &str>| {
        use std::fmt::Write;
        let from = out.len();
        for (n, (cell, w)) in cells.zip(&widths).enumerate() {
            if n > 0 {
                out.push(' ');
            }
            let _ = match shown[n].0 < right {
                true => write!(out, "{cell:<w$}"),
                false => write!(out, "{cell:>w$}"),
            };
        }
        out.truncate(from + out[from..].trim_end().len());
        out.push('\n');
        crate::memgov::made(out.len() - from, "_cat");
    };
    if verbose {
        line(&mut shown.iter().map(|s| s.1));
    }
    for r in &rows {
        line(&mut shown.iter().map(|s| r[s.0].text.as_str()));
    }
    Ok(Response::text(200, out))
}

/// Sizes by their bytes, numbers by value, other texts by their characters; a cell with nothing comes first.
fn compare(a: &Cell, b: &Cell, names: bool) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let number = |c: &Cell| c.size.map(|n| n as f64).or_else(|| c.text.parse::<f64>().ok());
    match (a.text.is_empty(), b.text.is_empty()) {
        (false, false) => {}
        (x, y) => return y.cmp(&x),
    }
    if let (Some(x), Some(y)) = (a.size.or(a.took), b.size.or(b.took)) {
        return x.cmp(&y);
    }
    if names {
        return a.text.cmp(&b.text);
    }
    match (number(a), number(b)) {
        (Some(x), Some(y)) => x.total_cmp(&y),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => a.text.cmp(&b.text),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ask(query: &[(&str, &str)]) -> Result<String, String> {
        let req = Request {
            method: "GET".into(),
            path: "/_cat/indices".into(),
            query: query.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            headers: vec![],
            body: vec![],
        };
        let row = |name: &str, docs: &str, bytes: u64| vec![Cell::from(name), docs.into(), size(bytes)];
        let rows = vec![
            row("a", "9", 9_724),
            row("b", "10", 11 << 30),
            row("c", "", 227),
            row("d", "1", 1_000),
        ];
        let r = table(&req, &["index", "docs.count", "store.size"], 3, rows).map_err(|e| e.reason)?;
        Ok(String::from_utf8(r.body).unwrap())
    }

    #[test]
    fn rows_are_sorted_by_what_cells_stand_for() {
        let by = |s: &str| ask(&[("h", "i"), ("s", s)]).unwrap().replace('\n', "");
        assert_eq!(by("store.size:desc"), "badc");
        assert_eq!(by("ss"), "cdab");
        assert_eq!(by("dc"), "cdab");
        assert_eq!(by("docs.count:asc,index"), "cdab");
        let e = ask(&[("s", "ss:down")]).unwrap_err();
        assert_eq!(e, "Unable to sort by unknown sort key `ss:down`");
    }

    #[test]
    fn columns_are_shown_once_and_by_the_name_asked_for() {
        let h = "index,index,i,docs.*,nope,ss";
        let t = ask(&[("h", h), ("v", "true")]).unwrap();
        assert_eq!(t.lines().next(), Some("index i docs.count ss"));
        assert_eq!(t.lines().nth(1), Some("a     a 9          9.4kb"));
        let many = "index,".repeat(3_000);
        assert_eq!(ask(&[("h", &many)]).unwrap(), "a\nb\nc\nd\n");
        assert_eq!(ask(&[("h", "ss"), ("bytes", "kb")]).unwrap(), "9\n11534336\n0\n0\n");
        let j = ask(&[("h", "i,ss"), ("format", "json")]).unwrap();
        assert!(j.starts_with(r#"[{"i":"a","ss":"9.4kb"}"#), "{j}");
        assert!(ask(&[("help", "true")]).unwrap().contains("store.size | ss,storeSize"));
    }

    /// Names are texts whatever they look like (the order of Elasticsearch 9.5.7), times are ordered by how long they are.
    #[test]
    fn names_and_times_have_an_order_of_their_own() {
        let sorted = |cells: Vec<Cell>, names: bool| -> Vec<String> {
            let mut cells = cells;
            cells.sort_by(|a, b| compare(a, b, names));
            cells.into_iter().map(|c| c.text).collect()
        };
        let all = ["9", "nan", "1e2", "abc", "100", "10"].map(Cell::from).to_vec();
        assert_eq!(sorted(all, true), ["10", "100", "1e2", "9", "abc", "nan"]);
        let times = [(10_000, "10s"), (9_000, "9s"), (60_000, "1m"), (5, "5ms")];
        let all = times.map(|(ms, t)| took(ms, t.into())).to_vec();
        assert_eq!(sorted(all, false), ["5ms", "9s", "10s", "1m"]);
        assert!(is_name("index") && !is_name("docs.count"));
    }

    /// A key that is named again costs nothing more.
    #[test]
    fn a_key_of_the_order_counts_once() {
        let many = "i,".repeat(8_000);
        let rows = (0..20_000).map(|n| vec![Cell::from((n % 7).to_string())]).collect();
        let req = Request {
            method: "GET".into(),
            path: "/_cat/indices".into(),
            query: vec![("s".into(), many), ("h".into(), "i".into())],
            headers: vec![],
            body: vec![],
        };
        let t = std::time::Instant::now();
        assert_eq!(table(&req, &["index"], 1, rows).unwrap().status, 200);
        assert!(t.elapsed().as_millis() < 1_500, "{:?}", t.elapsed());
    }

    #[test]
    fn sizes_are_cut_as_in_elasticsearch() {
        for (n, want) in [
            (0, "0b"),
            (1_023, "1023b"),
            (8_201, "8kb"),
            (9_724, "9.4kb"),
            (3 << 40, "3tb"),
        ] {
            assert_eq!(shown_bytes(n), want);
        }
    }
}
