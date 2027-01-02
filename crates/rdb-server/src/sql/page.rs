//! The pages of a result: how they are written, and how the next one is found.
//!
//! A cursor holds all it takes to go on: the statement and a point in time with the place in it, or the name of the rows
//! that are left where the node had to sort them ([`crate::asyncs::keep_lines`]). So any node of a cluster goes on with
//! it. It is of use to the one it was given to alone ([`crate::scope::seal`]).

use std::io::{Read, Write};
use std::time::{Duration, Instant};

use base64::Engine;
use serde_json::{json, Map, Value as J};

use super::ask::{cursor_to_close, Ask, Client};
use super::{run, After, Column, Given, Next, Page};
use crate::api::{body_json, ok, Server};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};

// ---------------------------------------------------------------- forms

/// The form of an answer.
#[derive(Clone, Copy, PartialEq)]
enum Form {
    Json,
    Txt,
    Tsv,
    /// with the names of the columns or without them, and what stands between two values
    Csv(bool, char),
}

/// The form that a request asks for: by its parameter, else by what it accepts. None: it says nothing of it.
/// `strict`: a delimiter is for nothing but csv.
fn asked_form(req: &Request, strict: bool) -> EsResult<Option<Form>> {
    let form = match req.param("format") {
        Some("json") => Some(Form::Json),
        Some("txt") => Some(Form::Txt),
        Some("tsv") => Some(Form::Tsv),
        Some("csv") => Some(Form::Csv(true, ',')),
        Some(name @ ("yaml" | "cbor" | "smile")) => {
            return Err(EsError::unsupported(format!("_sql format [{name}]")));
        }
        Some(_) => return Err(no_form(req)),
        None => {
            let accept = req.header("accept").unwrap_or("").trim();
            let mut parts = accept.split(';').map(|p| p.trim().to_ascii_lowercase());
            match parts.next().unwrap_or_default().as_str() {
                "text/csv" => match parts.find_map(|p| p.strip_prefix("header=").map(String::from)) {
                    None => Some(Form::Csv(true, ',')),
                    Some(h) if h == "present" || h == "absent" => Some(Form::Csv(h == "present", ',')),
                    Some(_) => return Err(no_form(req)),
                },
                "text/tab-separated-values" => Some(Form::Tsv),
                "text/plain" => Some(Form::Txt),
                // (a browser has a list of them)
                k if k.starts_with("text/") && !k.contains(',') => return Err(no_form(req)),
                "" | "*/*" => None,
                _ => Some(Form::Json),
            }
        }
    };
    let Some(d) = req.param("delimiter") else {
        return Ok(form);
    };
    let Some(Form::Csv(head, _)) = form else {
        if !strict {
            return Ok(form);
        }
        let why = format!("request [{}] contains unrecognized parameter: [delimiter]", req.path);
        return Err(EsError::illegal(why));
    };
    let mut chars = d.chars();
    let why = match (chars.next(), chars.next()) {
        (None, _) => "invalid empty delimiter []".to_string(),
        (_, Some(_)) => format!("invalid multi-character delimiter [{}]", crate::util::shortened(d)),
        (Some(c @ ('"' | '\n' | '\r')), _) => format!("illegal reserved character specified as delimiter [{c}]"),
        (Some('\t'), _) => {
            "illegal delimiter [TAB] specified as delimiter for the [csv] format; choose the [tsv] format instead"
                .to_string()
        }
        (Some(c), _) => return Ok(Some(Form::Csv(head, c))),
    };
    Err(EsError::illegal(why))
}

fn no_form(req: &Request) -> EsError {
    EsError::illegal(format!(
        "Invalid request content type: Accept=[{}], Content-Type=[{}], format=[{}]",
        req.header("accept").unwrap_or("null"),
        req.header("content-type").unwrap_or("null"),
        req.param("format").unwrap_or("null")
    ))
}

fn cell_text(v: &J) -> String {
    match v {
        J::Null => "null".into(),
        J::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// A page as it is kept for whoever asks for it, in whatever form: an object of
/// `columns` (the first page only), `rows`, `cursor` (if there is another page), `columnar` and
/// `widths` (of the first page, if the first one was printed).
struct Shown<'a>(&'a J);

impl<'a> Shown<'a> {
    fn rows(&self) -> impl Iterator<Item = &'a [J]> + Clone {
        let rows = self.0["rows"].as_array().map_or(&[][..], Vec::as_slice);
        rows.iter().map(|r| r.as_array().map_or(&[][..], Vec::as_slice))
    }

    /// The names of the columns, if it has a head.
    fn names(&self) -> Option<Vec<&'a str>> {
        let c = self.0.get("columns")?.as_array()?;
        Some(c.iter().map(|c| c["name"].as_str().unwrap_or_default()).collect())
    }

    /// How wide the columns are printed.
    fn widths(&self) -> Option<Vec<usize>> {
        let Some(names) = self.names() else {
            let w = self.0.get("widths")?.as_array()?;
            return Some(w.iter().map(|w| w.as_u64().unwrap_or(0) as usize).collect());
        };
        let mut w: Vec<usize> = names.iter().map(|n| n.chars().count().max(15)).collect();
        for r in self.rows() {
            crate::util::paced(1 + r.len());
            for (w, v) in w.iter_mut().zip(r) {
                *w = (*w).max(cell_text(v).chars().count());
            }
        }
        Some(w)
    }

    fn txt(&self) -> EsResult<String> {
        let rows = self.rows();
        let Some(widths) = self.widths() else {
            if rows.clone().next().is_none() {
                return Ok(String::new());
            }
            return Err(EsError::new(
                500,
                "sql_illegal_argument_exception",
                "Cannot format non-empty response without a valid formatter.",
            ));
        };
        // (every row is as wide as the longest value of each column)
        let width = widths
            .iter()
            .map(|w| w.saturating_add(1))
            .fold(0, usize::saturating_add);
        crate::memgov::take(width.saturating_mul(rows.clone().count() + 2).saturating_mul(2), "sql");
        let mut out = String::new();
        if let Some(names) = self.names() {
            let head: Vec<String> = names
                .iter()
                .zip(&widths)
                .map(|(name, w)| {
                    let n = name.chars().count();
                    let left = (w - n) / 2;
                    format!("{}{name}{}", " ".repeat(left), " ".repeat(w - n - left))
                })
                .collect();
            out.push_str(&head.join("|"));
            out.push('\n');
            out.push_str(&widths.iter().map(|w| "-".repeat(*w)).collect::<Vec<_>>().join("+"));
            out.push('\n');
        }
        for r in rows {
            let cells: Vec<String> = r
                .iter()
                .zip(&widths)
                .map(|(v, w)| {
                    let mut t = cell_text(v);
                    let mut n = t.chars().count();
                    // (the widths are those of the first page)
                    if n > *w {
                        t = t.chars().take(w.saturating_sub(1)).chain(['~']).collect();
                        n = *w;
                    }
                    format!("{t}{}", " ".repeat(w - n))
                })
                .collect();
            out.push_str(&cells.join("|"));
            out.push('\n');
        }
        Ok(out)
    }

    fn separated(&self, form: Form) -> String {
        let (by, end) = match form {
            Form::Csv(_, by) => (by, "\r\n"),
            _ => ('\t', "\n"),
        };
        let esc = |s: String| {
            if form == Form::Tsv {
                s.replace('\t', "\\t").replace('\n', "\\n")
            } else if s.contains([by, '"', '\r', '\n']) {
                format!("\"{}\"", s.replace('"', "\"\""))
            } else {
                s
            }
        };
        let mut out = String::new();
        let mut line = |cells: Vec<String>| {
            crate::memgov::made(4 * cells.iter().map(|c| c.len() + 32).sum::<usize>(), "<sql>");
            for (i, c) in cells.into_iter().enumerate() {
                if i > 0 {
                    out.push(by);
                }
                out.push_str(&c);
            }
            out.push_str(end);
        };
        if let Some(names) = self.names().filter(|_| !matches!(form, Form::Csv(false, _))) {
            line(names.iter().map(|n| esc(n.to_string())).collect());
        }
        for r in self.rows() {
            crate::util::in_time();
            line(
                r.iter()
                    .map(|v| esc(if v.is_null() { String::new() } else { cell_text(v) }))
                    .collect(),
            );
        }
        out
    }

    /// The rows, or the values of each column.
    fn values(&self) -> J {
        let rows = self.rows();
        let count = rows.clone().count();
        let width = self
            .names()
            .map_or_else(|| rows.clone().next().map_or(0, <[J]>::len), |n| n.len());
        let mut all: Vec<J> = Vec::with_capacity(width);
        for c in 0..width {
            crate::memgov::made((count + 1) * std::mem::size_of::<J>(), "<sql>");
            crate::util::paced(count);
            let of = rows.clone().filter_map(|r| r.get(c).cloned());
            all.push(J::Array(of.collect()));
        }
        J::Array(all)
    }
}

/// The answer with a page. `of`: of a request that may not be done yet, its id and whether it runs.
fn answer(page: J, form: Form, of: Option<(&str, bool)>) -> EsResult<Response> {
    let shown = Shown(&page);
    let cursor = page["cursor"].as_str();
    let kind = match form {
        Form::Txt => "text/plain",
        Form::Tsv => "text/tab-separated-values; charset=utf-8",
        Form::Csv(true, _) => "text/csv; charset=utf-8; header=present",
        Form::Csv(false, _) => "text/csv; charset=utf-8; header=absent",
        Form::Json => {
            let mut all = Map::new();
            if let Some((id, runs)) = of {
                all.insert("id".into(), id.into());
                all.insert("is_partial".into(), runs.into());
                all.insert("is_running".into(), runs.into());
            }
            let values = (page["columnar"] == true).then(|| shown.values());
            let J::Object(mut page) = page else {
                return Ok(Response::json(200, vec![]));
            };
            if let Some(c) = page.remove("columns") {
                all.insert("columns".into(), c);
            }
            match values {
                Some(v) => all.insert("values".into(), v),
                None => all.insert("rows".into(), page.remove("rows").unwrap_or_else(|| json!([]))),
            };
            if let Some(c) = page.remove("cursor") {
                all.insert("cursor".into(), c);
            }
            return Ok(Response::json(200, crate::util::to_json_bytes(&J::Object(all))));
        }
    };
    let text = match (of, form) {
        (Some((_, true)), _) => String::new(),
        (_, Form::Txt) => shown.txt()?,
        _ => shown.separated(form),
    };
    let mut r = Response::text(200, text);
    r.content_type = kind;
    if let Some((id, runs)) = of {
        r.headers.push(("Async-ID".into(), id.into()));
        r.headers.push(("Async-partial".into(), runs.to_string()));
        r.headers.push(("Async-running".into(), runs.to_string()));
    }
    if let Some(c) = cursor {
        r.headers.push(("Cursor".into(), c.into()));
    }
    Ok(r)
}

// ---------------------------------------------------------------- cursors

/// What a cursor says.
enum Cursor {
    Search {
        ask: Box<Ask>,
        after: After,
        widths: J,
    },
    /// rows that were sorted already
    Rows {
        id: String,
        at: usize,
        /// the indices they are from
        names: Vec<String>,
        fetch: usize,
        widths: J,
    },
}

pub(super) fn no_context(id: &str) -> EsError {
    let id = crate::util::shortened(id);
    EsError::new(
        404,
        "search_context_missing_exception",
        format!("No search context found for id [{id}]"),
    )
}

/// More than a statement and a filter of a request can take.
const LONGEST_CURSOR: u64 = 64 << 20;

fn written(v: &J) -> EsResult<String> {
    let text = crate::util::to_json_bytes(v);
    let failed = |e| EsError::new(500, "exception", format!("cannot write a cursor: {e}"));
    let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    z.write_all(&text).map_err(failed)?;
    let text = base64::engine::general_purpose::STANDARD.encode(z.finish().map_err(failed)?);
    Ok(crate::scope::seal(text))
}

fn read(cursor: &str) -> EsResult<Cursor> {
    let text = cursor.split('.').next().unwrap_or_default();
    let packed = base64::engine::general_purpose::STANDARD.decode(text).map_err(|_| {
        let odd = |c: &char| !c.is_ascii_alphanumeric() && !matches!(c, '+' | '/' | '=');
        EsError::illegal(match text.chars().find(odd) {
            Some(c) => format!("Illegal base64 character {:x}", c as u32),
            None => "Input byte array has wrong 4-byte ending unit".into(),
        })
    })?;
    // (the first byte of such a stream says so)
    if packed.first().is_none_or(|b| b & 15 != 8) {
        return Err(EsError::illegal("Input stream is not compressed with DEFLATE!"));
    }
    // (made up, or given to somebody else)
    if crate::scope::owner().is_some() && (!cursor.contains('.') || crate::scope::unseal(cursor).is_none()) {
        return Err(no_context(cursor));
    }
    let failed = || {
        EsError::new(
            500,
            "sql_illegal_argument_exception",
            "Unexpected failure reading cursor",
        )
    };
    let mut text = Vec::new();
    let mut z = flate2::read::ZlibDecoder::new(&packed[..]).take(LONGEST_CURSOR);
    let mut piece = vec![0; 64 << 10];
    loop {
        let n = z.read(&mut piece).map_err(|_| failed())?;
        if n == 0 {
            break;
        }
        crate::memgov::made(2 * n, "<sql>");
        text.extend_from_slice(&piece[..n]);
    }
    let v: J = crate::jsonin::from_slice(&text).map_err(|_| failed())?;
    let word = |v: &J| v.as_str().map(String::from).ok_or_else(failed);
    let number = |v: &J| v.as_u64().map(|n| n as usize).ok_or_else(failed);
    let words = |v: &J| -> Vec<String> {
        let all = v.as_array().into_iter().flatten();
        all.filter_map(|n| n.as_str().map(String::from)).collect()
    };
    let (fetch, widths) = (number(&v["fetch"])?.max(1), v["widths"].clone());
    Ok(match v.get("rows") {
        Some(id) => Cursor::Rows {
            id: word(id)?,
            at: number(&v["at"])?,
            names: words(&v["names"]),
            fetch,
            widths,
        },
        None => Cursor::Search {
            ask: Box::new(Ask::of(
                word(&v["query"])?,
                fetch,
                v["lenient"] == true,
                v.get("filter").cloned(),
                String::new(),
            )),
            after: After {
                pit: word(&v["pit"])?,
                values: v["after"].clone(),
                left: v["left"].as_u64().map(|n| n as usize),
                star: words(&v["star"]),
            },
            widths,
        },
    })
}

/// Closes a point in time; whether it was there.
pub(super) fn close_pit(srv: &Server, id: &str) -> EsResult<bool> {
    match srv.dispatch("DELETE", "/_pit", vec![], &json!({ "id": id })) {
        Ok(v) => Ok(v["succeeded"] == true),
        Err(e) if e.status == 404 => Ok(false),
        Err(e) => Err(e),
    }
}

/// `POST _sql/close`.
pub(crate) fn close(srv: &Server, req: &Request) -> EsResult<Response> {
    let body = body_json(req)?;
    let cursor = cursor_to_close(&body)?;
    let closed = match cursor {
        "" => false,
        c => match read(c) {
            Ok(Cursor::Search { after, .. }) => close_pit(srv, &after.pit)?,
            Ok(Cursor::Rows { id, .. }) => crate::asyncs::drop_lines(srv, &id)?,
            Err(e) if e.status == 404 => false,
            Err(e) => return Err(e),
        },
    };
    ok(json!({ "succeeded": closed }))
}

// ---------------------------------------------------------------- requests

/// Runs the statement of a request, or goes on with the one of its cursor: a page as [`Shown`] has it.
fn paged(srv: &Server, ask: &Ask, form: Form) -> EsResult<J> {
    let Some(cursor) = &ask.cursor else {
        let Given::Page(page) = run(srv, ask, None)? else {
            return Err(EsError::new(500, "exception", "a statement gave no page"));
        };
        return shown(srv, ask, page, None, form);
    };
    match read(cursor)? {
        Cursor::Search {
            ask: mut first,
            after,
            widths,
        } => {
            first.keep_page = ask.keep_page.clone();
            first.columnar = ask.columnar;
            let pit = after.pit.clone();
            let given = run(srv, &first, Some(after)).map_err(|e| match gone(&e) {
                true => no_context(&pit),
                false => e,
            })?;
            let Given::Page(page) = given else {
                return Err(EsError::new(500, "exception", "a statement gave no page"));
            };
            shown(srv, &first, page, Some(widths), form)
        }
        Cursor::Rows {
            id,
            at,
            names,
            fetch,
            widths,
        } => {
            crate::scope::still_read(srv, names.iter().map(String::as_str))?;
            let keep = crate::util::parse_keep_alive(&ask.keep_page)?;
            let missing = |e: EsError| if e.status == 404 { no_context(&id) } else { e };
            let (lines, next) = crate::asyncs::lines(srv, &id, (at, fetch), keep).map_err(missing)?;
            let mut rows = Vec::new();
            for l in lines.lines() {
                rows.push(crate::util::read_back::<J>(l.as_bytes(), "a row that was kept")?);
            }
            let mut out = json!({ "rows": rows, "columnar": ask.columnar, "widths": widths });
            match next {
                Some(next) => {
                    let c = json!({"rows": id, "at": next, "names": names, "fetch": fetch, "widths": widths});
                    out["cursor"] = written(&c)?.into();
                }
                // (nobody can ask for them again)
                None => {
                    crate::asyncs::drop_lines(srv, &id)?;
                }
            }
            Ok(out)
        }
    }
}

/// Whether a point in time was not there, on whatever node.
fn gone(e: &EsError) -> bool {
    fn says(v: &J) -> bool {
        match v {
            J::Object(o) => o
                .iter()
                .any(|(k, v)| k == "type" && v == "search_context_missing_exception" || says(v)),
            J::Array(a) => a.iter().any(says),
            _ => false,
        }
    }
    e.typ == "search_context_missing_exception" || e.extra.iter().any(|(_, v)| says(v))
}

/// How wide a driver shows a column.
fn display_size(typ: &str) -> u32 {
    match typ {
        "long" | "unsigned_long" => 20,
        "integer" => 11,
        "short" => 6,
        "byte" => 5,
        "double" | "half_float" | "scaled_float" => 25,
        "float" => 15,
        "boolean" => 1,
        "datetime" => 34,
        "ip" => 45,
        "geo_point" => 58,
        "null" => 0,
        "text" | "version" | "geo_shape" => 2_147_483_647,
        _ => 32_766,
    }
}

/// `widths`: those of the first page, if this is another one.
fn shown(srv: &Server, ask: &Ask, page: Page, widths: Option<J>, form: Form) -> EsResult<J> {
    let Page {
        columns,
        rows,
        next,
        names,
    } = page;
    let mut out = json!({});
    if widths.is_none() {
        // (an object of two names and two texts)
        crate::memgov::made(columns.iter().map(|c| c.name.len() + 512).sum(), "<sql>");
        let of = |c: &Column| {
            let mut v = json!({"name": c.name, "type": c.typ});
            if ask.client == Client::Driver {
                v["display_size"] = display_size(c.typ).into();
            }
            v
        };
        out["columns"] = columns.iter().map(of).collect();
    }
    out["rows"] = J::Array(rows.into_iter().map(J::Array).collect());
    out["columnar"] = ask.columnar.into();
    let widths = match widths {
        Some(w) => w,
        None if form == Form::Txt && next.is_some() => json!(Shown(&out).widths()),
        None => J::Null,
    };
    if !widths.is_null() {
        out["widths"] = widths.clone();
    }
    match next {
        None => {}
        Some(Next::Search(a)) => {
            let mut c = json!({
                "query": ask.query, "fetch": ask.fetch, "lenient": ask.lenient, "pit": a.pit, "after": a.values,
                "left": a.left, "star": a.star, "widths": widths,
            });
            if let Some(f) = &ask.filter {
                c["filter"] = f.clone();
            }
            out["cursor"] = written(&c)?.into();
        }
        Some(Next::Rows(rest)) => {
            let mut lines = Vec::new();
            for r in &rest {
                let before = lines.len();
                serde_json::to_writer(&mut lines, r).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                lines.push(b'\n');
                crate::memgov::made(2 * (lines.len() - before), "<sql>");
            }
            let lines = String::from_utf8(lines).unwrap_or_default();
            let keep = crate::util::parse_keep_alive(&ask.keep_page)?;
            let id = crate::asyncs::keep_lines(srv, lines, keep)?;
            let c = json!({"rows": id, "at": 0, "names": names, "fetch": ask.fetch, "widths": widths});
            out["cursor"] = written(&c)?.into();
        }
    }
    Ok(out)
}

/// A request, read and checked.
fn asked(req: &Request) -> EsResult<(Ask, Form)> {
    let form = asked_form(req, true)?.unwrap_or(Form::Json);
    let ask = Ask::parse(&body_json(req)?, false)?;
    if ask.columnar && form != Form::Json {
        return Err(EsError::illegal(
            "Invalid use of [columnar] argument: cannot be used in combination with txt, csv or tsv formats",
        ));
    }
    Ok((ask, form))
}

/// Runs `f` for as long as the request may take.
fn within<T>(time: Option<Duration>, f: impl FnOnce() -> EsResult<T>) -> EsResult<T> {
    let Some((time, end)) = time.and_then(|t| Some((t, Instant::now().checked_add(t)?))) else {
        return f();
    };
    // (its searches end by then, too: with what they have, which is not all)
    let done = crate::util::finished_by(end, || crate::search::until(end, f)).filter(|_| Instant::now() < end);
    done.unwrap_or_else(|| {
        let reason = format!("the query took longer than [request_timeout] [{}ms]", time.as_millis());
        Err(EsError::new(429, "timeout_exception", reason))
    })
}

/// (the default is that of Elasticsearch)
const REQUEST_TIMEOUT: Duration = Duration::from_secs(90);

/// `POST/GET _sql`.
pub(crate) fn handle(srv: &Server, req: &Request) -> EsResult<Response> {
    let start = Instant::now();
    let (ask, form) = asked(req)?;
    let mut r = match ask.wait {
        Some(wait) => in_form(
            crate::asyncs::sql(srv, req, wait, ask.keep, ask.keep_done)?,
            form,
            ask.columnar,
        )?,
        None => {
            let time = ask.request_timeout.unwrap_or(REQUEST_TIMEOUT);
            answer(within(Some(time), || paged(srv, &ask, form))?, form, None)?
        }
    };
    if r.status < 300 {
        let took = start.elapsed().as_nanos().to_string();
        r.headers.push(("Took-nanos".into(), took));
    }
    Ok(r)
}

/// The page of a request that [`crate::asyncs`] runs. (It takes as long as it takes, if it does not say how long it may.)
pub(crate) fn page_of(srv: &Server, req: &Request) -> EsResult<Response> {
    crate::api::guarded_reading(|| {
        let (ask, form) = asked(req)?;
        let page = within(ask.request_timeout, || paged(srv, &ask, form))?;
        Ok(Response::json(200, crate::util::to_json_bytes(&page)))
    })
}

/// What [`crate::asyncs`] has of a page in the form that is wanted. `columnar`: whether nothing is to have that shape.
fn in_form(r: Response, form: Form, columnar: bool) -> EsResult<Response> {
    if r.status >= 300 {
        return Ok(r);
    }
    let mut v = r.tree()?;
    let (id, runs) = (v["id"].take(), v["running"] == true);
    let page = match runs {
        true => json!({"rows": [], "columnar": columnar}),
        false => v["page"].take(),
    };
    answer(page, form, Some((id.as_str().unwrap_or_default(), runs)))
}

/// `GET _sql/async/<id>`.
pub(crate) fn async_page(srv: &Server, req: &Request, id: &str) -> EsResult<Response> {
    let form = match asked_form(req, false)? {
        Some(f) => f,
        // (there is no body whose form could be meant)
        None if req.header("content-type").is_some_and(|t| t.contains("json")) => Form::Json,
        None => return Err(no_form(req)),
    };
    let r = crate::asyncs::act(srv, req, crate::asyncs::Kind::Sql, crate::asyncs::Op::Get, id)?;
    in_form(r, form, false)
}

/// `POST/GET _sql/translate`.
pub(crate) fn translated(srv: &Server, req: &Request) -> EsResult<Response> {
    let ask = Ask::parse(&body_json(req)?, true)?;
    let time = ask.request_timeout.unwrap_or(REQUEST_TIMEOUT);
    match within(Some(time), || run(srv, &ask, None))? {
        Given::Search(s) => Ok(Response::json(200, crate::util::to_json_bytes(&s))),
        Given::Page(_) => Err(EsError::new(500, "exception", "a statement gave no search")),
    }
}
