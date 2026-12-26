//! The tables of `_cat`: columns by name, short name or pattern (`h`), rows in an order (`s`), sizes in a unit
//! (`bytes`), as text or JSON.

use serde_json::{Map, Value as J};

use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};

/// A cell: what is shown, and the size it stands for.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cell {
    text: String,
    size: Option<u64>,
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
        unknown: false,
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
    let all = include_str!("../data/cat/aliases.tsv").lines();
    all.filter_map(|l| l.split_once('\t'))
        .filter(|(t, _)| *t == table)
        .filter_map(|(_, l)| l.split_once('\t'))
        .find(|(c, _)| *c == col)
        .map_or("", |(_, a)| a)
}

/// A table; the columns from `right` on are aligned to the right.
pub fn table<C: Into<Cell>>(req: &Request, cols: &[&str], right: usize, rows: Vec<Vec<C>>) -> EsResult<Response> {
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
    let order: Vec<(usize, bool)> = order
        .map(|k| {
            let (col, desc) = match (k.strip_suffix(":desc"), k.strip_suffix(":asc")) {
                (Some(c), _) => (c, true),
                (_, Some(c)) => (c, false),
                _ => (k, false),
            };
            let i = cols.iter().position(|c| of(c, col));
            i.map(|i| (i, desc))
                .ok_or_else(|| EsError::illegal(format!("Unable to sort by unknown sort key `{k}`")))
        })
        .collect::<EsResult<_>>()?;
    rows.sort_by(|a, b| {
        let by = order.iter().map(|(i, desc)| {
            let o = compare(&a[*i], &b[*i]);
            if *desc {
                o.reverse()
            } else {
                o
            }
        });
        by.fold(std::cmp::Ordering::Equal, |all, o| all.then(o))
    });
    // the columns to show, each under the name it was asked by; once
    let mut shown: Vec<(usize, &str)> = Vec::new();
    match req.param("h") {
        None => shown.extend(cols.iter().copied().enumerate()),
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
fn compare(a: &Cell, b: &Cell) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let number = |c: &Cell| c.size.map(|n| n as f64).or_else(|| c.text.parse::<f64>().ok());
    match (a.text.is_empty(), b.text.is_empty()) {
        (false, false) => {}
        (x, y) => return y.cmp(&x),
    }
    if let (Some(x), Some(y)) = (a.size, b.size) {
        return x.cmp(&y);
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
