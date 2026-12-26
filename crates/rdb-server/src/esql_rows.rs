//! The rows of `FROM`, read where the shards are: a [`Reader`] on the node of a shard makes [`Page`]s of columns, and
//! the node that has the query puts the rows of all shards in the order of a `_doc` scroll (shard-local document, then
//! shard) through its steps.
//!
//! A field comes from its doc values if they are what `_source` says ([`plain_of`]); only a field that has none such is
//! read from the `_source` of the documents, on the node of the shard as well. Conditions of a query that the index
//! answers are its search; questions to the index that are no part of the search (`MATCH` within an `OR` with something
//! the index does not know, `SCORE`) are asked per segment and are one more column.
//!
//! Between nodes: opening the context of a shard (`_internal/ctx/open`) tells whether its node has such pages
//! ([`WIRE`]). A node of 1.3 has not, and the query scrolls over `_source` as it always did.

use super::{cmp_v, field_value, keyword_under, meta_value, seen_by_index, Exec, Ty, PAGE, V};
use crate::api::Server;
use crate::col::Col;
use crate::error::{EsError, EsResult};
use crate::exec::{self, Within};
use crate::index::{Index, SegState, ShardSnapshot};
use crate::mapping::Mapping;
use crate::query::{Named, Res, ShardCtx, Q};
use crate::search::{Cand, SearchReq, Target};
use rdb_common::sync::{Arc, Mutex};
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use serde_json::Value as J;
use std::collections::{HashMap, VecDeque};

/// The form of the pages between nodes. Goes up with every change of [`Asked`], [`Page`] or what is in them.
pub(crate) const WIRE: u64 = 1;

/// The name of the column with the answers of the index to the questions of a query, which nobody can write.
pub(super) const ANSWERS: &str = "\u{0}answers";

/// What a query wants of every shard.
#[derive(Serialize, Deserialize, Clone, Default)]
pub(crate) struct Asked {
    /// the columns; one that nothing looks at is [`Ty::Unsupported`]
    pub(super) fields: Vec<(String, Ty)>,
    /// which of them have the type of their index
    pub own: Vec<bool>,
    /// from which on they are what `METADATA` names
    pub metas: usize,
    /// the search that finds the rows
    pub search: J,
    /// whether the search gives a score
    pub scored: bool,
    /// searches whose answer for every row is a value, and whether that is its score
    pub questions: Vec<(J, bool)>,
}

/// Some rows of a shard.
#[derive(Serialize, Deserialize, Default)]
pub(crate) struct Page {
    /// their places in the shard
    docs: Vec<u64>,
    cols: Vec<Cells>,
    /// what they take, about
    bytes: usize,
    /// there are no more after them
    last: bool,
}

/// A column of a page.
#[derive(Serialize, Deserialize)]
enum Cells {
    Same(V),
    Whole(Vec<Option<i64>>),
    Double(Vec<Option<f64>>),
    Bool(Vec<Option<bool>>),
    /// texts by number, those of a page once; the number after the last one: none
    Text(Vec<String>, Vec<u32>),
    Any(Vec<V>),
}

impl Cells {
    fn take(&mut self, i: usize) -> V {
        match self {
            Cells::Same(v) => v.clone(),
            Cells::Whole(all) => all[i].map_or(V::Null, V::I),
            Cells::Double(all) => all[i].map_or(V::Null, V::D),
            Cells::Bool(all) => all[i].map_or(V::Null, V::B),
            Cells::Text(all, of) => all.get(of[i] as usize).map_or(V::Null, |s| V::S(s.clone())),
            Cells::Any(all) => std::mem::replace(&mut all[i], V::Null),
        }
    }

    fn heap(&self) -> usize {
        match self {
            Cells::Same(v) => v.heap(),
            Cells::Whole(all) => 16 * all.len(),
            Cells::Double(all) => 16 * all.len(),
            Cells::Bool(all) => all.len(),
            Cells::Text(all, of) => all.iter().map(|s| s.len() + 24).sum::<usize>() + 4 * of.len(),
            Cells::Any(all) => all.iter().map(V::heap).sum(),
        }
    }
}

// ---------------------------------------------------------------- doc values

/// A field whose value is that of its doc values.
#[derive(Clone)]
struct Plain {
    col: u32,
    how: How,
}

#[derive(Clone, Copy, PartialEq)]
enum How {
    Whole,
    Unsigned,
    Bool,
    Double,
    /// a keyword, or the key of an address or a version
    Key,
}

/// Where a column comes from.
enum From {
    Nothing,
    Same(V),
    Plain(Plain),
    /// a value of `_source`, if the index has one there ([`seen_by_index`])
    Written(Ty, Option<Box<Q>>),
    /// what a hit tells of its document
    Told,
    Score,
    Answers,
}

/// How the field `name` of the type `ty` is read from the columns of a shard (whose index may not have it).
fn plain_of(m: &Mapping, name: &str, ty: Ty, segs: &ShardSnapshot) -> From {
    let Some(mut f) = m.get(name) else {
        return From::Nothing;
    };
    let written = From::Written(
        ty,
        seen_by_index(m, name, ty).then(|| {
            Box::new(Q::Exists {
                field: name.to_string(),
                boost: 1.0,
            })
        }),
    );
    if ty == Ty::Text {
        // (as `field_value`: the keyword under a text, unless it left a value out)
        let Some((k, longest)) = keyword_under(m, f) else {
            return written;
        };
        let left_out = |st: &SegState| {
            let names = st.seg.ignored.values();
            longest < usize::MAX && names.into_iter().any(|l| l.iter().any(|n| **n == *k.path))
        };
        if segs.segs.iter().any(left_out) {
            return written;
        }
        f = k;
    }
    let kept = f
        .extra
        .get("doc_values")
        .is_none_or(|v| v == &J::Bool(true) || v == "true");
    if !kept || f.constant.is_some() || f.alias_of.is_some() || f.scaling.is_some() || f.token_count.is_some() {
        return written;
    }
    let how = match f.type_name() {
        "long" | "integer" | "short" | "byte" | "date" => How::Whole,
        "unsigned_long" => How::Unsigned,
        "boolean" => How::Bool,
        "double" | "float" | "half_float" => How::Double,
        "keyword" | "ip" | "version" => How::Key,
        _ => return written,
    };
    // (the columns keep milliseconds, and what is past them is in the text)
    if ty == Ty::DateNanos {
        return written;
    }
    From::Plain(Plain { col: f.col, how })
}

/// The doc values of a field in a segment, with one decoded block.
struct Column {
    col: Col,
    how: How,
    multi: Option<Arc<crate::multival::MultiCol>>,
    at: usize,
    ints: Vec<i64>,
    floats: Vec<f64>,
    codes: Vec<u32>,
    valid: Vec<u64>,
}

impl Column {
    fn open(st: &SegState, p: &Plain) -> EsResult<Option<Column>> {
        let col = Col::open(&st.seg, p.col)?;
        Ok(col.map(|col| Column {
            col,
            how: p.how,
            multi: st.seg.multi.get(&p.col).cloned(),
            at: usize::MAX,
            ints: Vec::new(),
            floats: Vec::new(),
            codes: Vec::new(),
            valid: Vec::new(),
        }))
    }

    /// The place of a row in the block, which is decoded; `None`: the row has no value.
    #[inline]
    fn place(&mut self, r: u32) -> EsResult<Option<usize>> {
        let br = self.col.block_rows();
        let b = r as usize / br;
        if b != self.at {
            match self.how {
                How::Double => self.col.decode_f64(b, &mut self.floats, &mut self.valid)?,
                How::Key => self.col.decode_codes(b, &mut self.codes, &mut self.valid)?,
                _ => self.col.decode_i64(b, &mut self.ints, &mut self.valid)?,
            }
            self.at = b;
        }
        let i = r as usize - b * br;
        Ok((self.valid[i / 64] >> (i % 64) & 1 != 0).then_some(i))
    }

    /// The values of a row that may have several.
    fn value(&mut self, r: u32) -> EsResult<V> {
        use crate::multival::MvVals;
        let Some(i) = self.place(r)? else {
            return Ok(V::Null);
        };
        let how = self.how;
        let whole = |v: i64| match how {
            How::Bool => V::B(v != 0),
            How::Unsigned => V::U(v as u64),
            _ => V::I(v),
        };
        let first = match how {
            How::Double => V::D(self.floats[i]),
            How::Key => V::S(self.col.dict().get_str(self.codes[i])?),
            _ => whole(self.ints[i]),
        };
        let Some(m) = &self.multi else { return Ok(first) };
        let more = m.range(r);
        if more.is_empty() {
            return Ok(first);
        }
        let mut all = vec![first];
        match m.vals() {
            MvVals::K(c) => {
                for c in c.slice(more) {
                    all.push(V::S(self.col.dict().get_str(c)?));
                }
            }
            MvVals::I(v) => all.extend(v.slice(more).map(whole)),
            MvVals::F(v) => all.extend(v.slice(more).map(V::D)),
        }
        // (keywords are a set, numbers are not)
        all.sort_by(cmp_v);
        if how == How::Key {
            all.dedup_by(|a, b| cmp_v(a, b).is_eq());
        }
        Ok(V::many(all))
    }

    fn cells(&mut self, rows: &[u32]) -> EsResult<Cells> {
        let several = self
            .multi
            .as_ref()
            .is_some_and(|m| rows.iter().any(|r| !m.range(*r).is_empty()));
        if several || self.how == How::Unsigned {
            return Ok(Cells::Any(
                rows.iter().map(|r| self.value(*r)).collect::<EsResult<_>>()?,
            ));
        }
        Ok(match self.how {
            How::Double => {
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push(self.place(*r)?.map(|i| self.floats[i]));
                }
                Cells::Double(out)
            }
            How::Bool => {
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push(self.place(*r)?.map(|i| self.ints[i] != 0));
                }
                Cells::Bool(out)
            }
            How::Key => {
                let mut out = Vec::with_capacity(rows.len());
                let (mut texts, mut had) = (Vec::new(), HashMap::new());
                for r in rows {
                    let Some(i) = self.place(*r)? else {
                        out.push(u32::MAX);
                        continue;
                    };
                    let code = self.codes[i];
                    out.push(match had.get(&code) {
                        Some(n) => *n,
                        None => {
                            texts.push(self.col.dict().get_str(code)?);
                            let n = texts.len() as u32 - 1;
                            had.insert(code, n);
                            n
                        }
                    });
                }
                Cells::Text(texts, out)
            }
            _ => {
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push(self.place(*r)?.map(|i| self.ints[i]));
                }
                Cells::Whole(out)
            }
        })
    }
}

// ---------------------------------------------------------------- a shard

/// One search of a shard, with what its names stand for.
struct Search {
    req: SearchReq,
    names: Arc<Named>,
    scored: bool,
}

/// The rows of one shard from a place on.
pub(crate) struct Reader {
    of: Target,
    mapping: Arc<Mapping>,
    asked: Asked,
    /// what finds the rows, then the questions
    searches: Vec<Search>,
    cols: Vec<From>,
    /// the first row of every segment in the numbers of the shard
    bases: Vec<u64>,
    /// the place after the last row that was given away
    after: u64,
    seg: usize,
    /// rows of the segment that were not looked for yet begin here
    next: u32,
    /// how many were looked for the last time
    window: u32,
    /// all that were found in the segment, where they are looked for at once
    found: Option<RoaringBitmap>,
    /// those of them that are next
    rows: VecDeque<u32>,
    /// of the segment, by row
    scores: Option<Vec<f32>>,
    answers: Vec<Res>,
    /// of the rows that were found last, by column: where the index has a value ([`From::Written`])
    held: Vec<Option<RoaringBitmap>>,
    columns: Vec<Option<Column>>,
}

/// The rows of a segment that are looked at first: a `LIMIT` is often met at once.
const FIRST: u32 = 8192;

/// The rows of a segment that are looked at together, at most.
const LARGEST: u32 = 1 << 20;

/// See [`Reader::whole`].
type Whole = (Option<RoaringBitmap>, Option<Vec<f32>>, Vec<Res>);

/// What a page may take, about.
const MOST_BYTES: usize = 8 << 20;

/// The most rows of a page.
const MOST_ROWS: usize = 32 << 10;

impl Reader {
    pub(super) fn new(index: Arc<Index>, shard: u32, snap: Arc<ShardSnapshot>, asked: Asked) -> EsResult<Reader> {
        let mapping = index.mapping();
        let mut searches = Vec::with_capacity(1 + asked.questions.len());
        for (body, scored) in
            std::iter::once((&asked.search, asked.scored)).chain(asked.questions.iter().map(|q| (&q.0, q.1)))
        {
            let req = SearchReq::parse(body, &[])?;
            let names = req.names.of(&index, &mapping);
            searches.push(Search { req, names, scored });
        }
        let mut cols = Vec::with_capacity(asked.fields.len());
        for (i, (name, ty)) in asked.fields.iter().enumerate() {
            cols.push(match name.as_str() {
                _ if *ty == Ty::Unsupported && !asked.own[i] => From::Nothing,
                ANSWERS => From::Answers,
                "_score" if i >= asked.metas => match asked.scored {
                    true => From::Score,
                    false => From::Same(V::D(0.0)),
                },
                "_index" if i >= asked.metas => From::Same(V::S(index.name.clone())),
                _ if i >= asked.metas => From::Told,
                // (of several types a value has that of its index)
                _ if asked.own[i] => match mapping.get(name).map(|f| Ty::of_mapping(f.type_name())) {
                    Some(ty) if ty != Ty::Unsupported => plain_of(&mapping, name, ty, &snap),
                    _ => From::Nothing,
                },
                _ => plain_of(&mapping, name, *ty, &snap),
            });
        }
        let mut base = 0u64;
        let bases = snap.segs.iter().map(|st| {
            base += st.seg.rows as u64;
            base - st.seg.rows as u64
        });
        let bases = bases.collect();
        let r = Reader {
            of: Target { index, shard, snap },
            mapping,
            asked,
            searches,
            cols,
            bases,
            after: 0,
            seg: 0,
            next: 0,
            window: 0,
            found: None,
            rows: VecDeque::new(),
            scores: None,
            answers: Vec::new(),
            held: Vec::new(),
            columns: Vec::new(),
        };
        for s in &r.searches {
            r.context(s).build_check(&s.req.query)?;
        }
        Ok(r)
    }

    /// The reader of what another node asks.
    pub(crate) fn asked(index: Arc<Index>, shard: u32, snap: Arc<ShardSnapshot>, asked: &J) -> EsResult<Reader> {
        let asked = Asked::deserialize(asked).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
        Reader::new(index, shard, snap, asked)
    }

    fn context<'a>(&'a self, s: &'a Search) -> ShardCtx<'a> {
        let mut ctx = ShardCtx::new(&self.of.index, &self.of.snap, &self.mapping, s.scored).with_names(&s.names);
        ctx.shard = self.of.shard;
        ctx.term_lists = s.req.term_lists.clone();
        ctx
    }

    /// Goes to the rows from `after` on, if it is not there.
    fn seek(&mut self, after: u64) {
        if self.after == after {
            return;
        }
        self.after = after;
        self.seg = self.bases.partition_point(|b| *b <= after).saturating_sub(1);
        self.begin();
        self.next = (after - self.bases.get(self.seg).copied().unwrap_or(0)) as u32;
    }

    /// Nothing of a segment is known yet.
    fn begin(&mut self) {
        (self.next, self.window) = (0, 0);
        self.rows.clear();
        self.found = None;
        self.scores = None;
        self.answers.clear();
        self.held.clear();
        self.columns.clear();
    }

    /// Looks for more rows until there are some; none: the shard has no more.
    fn find(&mut self) -> EsResult<()> {
        while self.rows.is_empty() && self.seg < self.of.snap.segs.len() {
            super::go_on()?;
            let snap = self.of.snap.clone();
            let st = &snap.segs[self.seg];
            let rows = st.seg.rows;
            if self.next >= rows {
                self.seg += 1;
                self.begin();
                continue;
            }
            // (a score, or a question, is worked out for all of a segment)
            if self.found.is_none() && (self.searches[0].scored || self.searches.len() > 1) {
                (self.found, self.scores, self.answers) = self.whole(st)?;
            }
            let from = self.next;
            self.window = self.window.saturating_mul(16).clamp(FIRST, LARGEST);
            let end = from.saturating_add(self.window).min(rows);
            let some = match &self.found {
                Some(all) => {
                    let mut some = all.clone();
                    some.remove_range(..from);
                    some.remove_range(end..);
                    some
                }
                None => {
                    let main = &self.searches[0];
                    let ctx = self.context(main);
                    let c = exec::compile(&ctx, &main.req.query, st, false)?;
                    exec::live_matches(&*c, st, Some(&Within::Rows(from..end)))?
                }
            };
            crate::memgov::try_made(4 * some.len() as usize, "esql")?;
            // (once for the rows of a window: such a question may cost a look at all of the segment)
            let held = |c: &From| match c {
                From::Written(_, Some(q)) if !some.is_empty() => self.among(q, &some).map(Some),
                _ => Ok(None),
            };
            self.held = self.cols.iter().map(held).collect::<EsResult<_>>()?;
            self.rows.extend(some.iter());
            self.next = end;
            if self.columns.is_empty() {
                let open = |c: &From| match c {
                    From::Plain(p) => Column::open(st, p),
                    _ => Ok(None),
                };
                self.columns = self.cols.iter().map(open).collect::<EsResult<_>>()?;
            }
        }
        Ok(())
    }

    /// The rows of a segment, their scores, and the answers to the questions about them.
    fn whole(&self, st: &SegState) -> EsResult<Whole> {
        let main = &self.searches[0];
        let ctx = self.context(main);
        let Res { mut docs, scores } = ctx.eval(&main.req.query, st, main.scored)?;
        if let Some(d) = &st.deletes {
            docs -= &**d;
        }
        let mut answers = Vec::with_capacity(self.searches.len() - 1);
        for q in &self.searches[1..] {
            let ctx = self.context(q);
            answers.push(crate::scorefn::among(st, &docs, || {
                ctx.eval(&q.req.query, st, q.scored)
            })?);
        }
        Ok((Some(docs), scores, answers))
    }

    /// The next rows from `after` on: `most` of them at most, all of one segment.
    pub(crate) fn page(&mut self, after: u64, most: usize) -> EsResult<Page> {
        self.seek(after);
        self.find()?;
        if self.rows.is_empty() {
            return Ok(Page {
                last: true,
                ..Page::default()
            });
        }
        let from_hits = self.cols.iter().any(|c| matches!(c, From::Written(..) | From::Told));
        let most = most.clamp(1, if from_hits { PAGE } else { MOST_ROWS });
        let n = most.min(self.rows.len());
        let rows: Vec<u32> = self.rows.drain(..n).collect();
        let hits = match from_hits {
            true => self.hits(&rows)?,
            false => vec![],
        };
        // (`_source` as it was written is its text)
        let written = |h: &J| match h["_source"]
            .as_str()
            .and_then(|s| s.strip_prefix(crate::util::raw_mark()))
        {
            Some(text) => crate::jsonin::from_str(text).unwrap_or(J::Null),
            None => h["_source"].clone(),
        };
        let sources: Vec<J> = match self.cols.iter().any(|c| matches!(c, From::Written(..))) {
            true => hits.iter().map(written).collect(),
            false => vec![],
        };
        let mut cols = Vec::with_capacity(self.cols.len());
        let mut bytes = 8 * n;
        for (i, c) in self.cols.iter().enumerate() {
            crate::util::paced(n);
            let cells = match c {
                From::Nothing => Cells::Same(V::Null),
                From::Same(v) => Cells::Same(v.clone()),
                From::Plain(_) => match &mut self.columns[i] {
                    Some(c) => c.cells(&rows)?,
                    None => Cells::Same(V::Null),
                },
                From::Told => Cells::Any(hits.iter().map(|h| meta_value(&self.asked.fields[i].0, h)).collect()),
                From::Written(ty, _) => {
                    let has = &self.held[i];
                    let reader = crate::present::Reader {
                        mapping: &self.mapping,
                        analyzers: &self.of.index.analyzers,
                        index: &self.of.index.name,
                    };
                    let name = &self.asked.fields[i].0;
                    let of = |(src, r): (&J, &u32)| match has {
                        Some(has) if !has.contains(*r) => Ok(V::Null),
                        _ => field_value(&reader, name, *ty, src),
                    };
                    Cells::Any(sources.iter().zip(&rows).map(of).collect::<EsResult<_>>()?)
                }
                From::Score => {
                    let score = |r: &u32| self.scores.as_ref().map_or(0.0, |s| s[*r as usize]);
                    Cells::Double(rows.iter().map(|r| Some(score(r) as f64)).collect())
                }
                From::Answers => {
                    let one = |r: u32| {
                        let each = self.answers.iter().zip(&self.searches[1..]).map(|(a, q)| {
                            let is = a.docs.contains(r);
                            match (q.scored, &a.scores) {
                                (false, _) => V::B(is),
                                (true, Some(s)) if is => V::D(s[r as usize] as f64),
                                _ => V::D(0.0),
                            }
                        });
                        V::M(each.collect())
                    };
                    Cells::Any(rows.iter().map(|r| one(*r)).collect())
                }
            };
            // (what is of several types carries its own)
            let cells = match (c, self.asked.own[i]) {
                (From::Plain(_) | From::Written(..), true) => {
                    let ty = self.mapping.get(&self.asked.fields[i].0);
                    let ty = ty.map_or(Ty::Unsupported, |f| Ty::of_mapping(f.type_name()));
                    let mut cells = cells;
                    let of = (0..n).map(|k| match cells.take(k) {
                        V::Null => V::Null,
                        v => V::Of(ty, Box::new(v)),
                    });
                    Cells::Any(of.collect())
                }
                _ => cells,
            };
            let size = cells.heap();
            crate::memgov::try_made(size, "esql")?;
            bytes += size;
            cols.push(cells);
        }
        let base = self.bases[self.seg];
        self.after = base + rows[n - 1] as u64 + 1;
        let last = self.rows.is_empty() && self.next >= self.of.snap.segs[self.seg].seg.rows;
        Ok(Page {
            docs: rows.iter().map(|r| base + *r as u64).collect(),
            cols,
            bytes,
            last: last && self.seg + 1 == self.of.snap.segs.len(),
        })
    }

    /// Which of these rows of the segment match.
    fn among(&self, q: &Q, rows: &RoaringBitmap) -> EsResult<RoaringBitmap> {
        let st = &self.of.snap.segs[self.seg];
        let c = exec::compile(&self.context(&self.searches[0]), q, st, false)?;
        exec::live_matches(&*c, st, Some(&Within::Set(rows)))
    }

    /// What a search tells of these rows of the segment.
    fn hits(&self, rows: &[u32]) -> EsResult<Vec<J>> {
        let cand = |r: &u32| Cand {
            keys: vec![],
            shard_idx: 0,
            seg: self.seg,
            row: *r,
            score: 0.0,
            doc: self.bases[self.seg] as i64 + *r as i64,
        };
        let page: Vec<Cand> = rows.iter().map(cand).collect();
        let req = &self.searches[0].req;
        crate::search::fetch(std::slice::from_ref(&self.of), &page, req, &[])
    }
}

// ---------------------------------------------------------------- all shards

/// The shards of a query.
pub(super) struct Rows<'a> {
    from: Shards<'a>,
    /// as in [`Asked`]
    metas: usize,
    pool: Arc<rayon::ThreadPool>,
}

enum Shards<'a> {
    Here(Vec<Mutex<Reader>>),
    There(crate::cluster::ShardPages<'a>),
}

/// The shards that `expr` (as the caller may read it) stands for; `None`: a node among them has no pages.
pub(super) fn open<'a>(srv: &'a Server, expr: &str, mut asked: Asked) -> EsResult<Option<Rows<'a>>> {
    let metas = asked.metas;
    let main = std::mem::take(&mut asked.search);
    asked.search = prepared(srv, expr, main)?;
    srv.cat().apply_alias_filters(expr, &mut asked.search);
    for q in &mut asked.questions {
        let body = std::mem::take(&mut q.0);
        q.0 = prepared(srv, expr, body)?;
    }
    let req = crate::http::Request {
        method: "POST".into(),
        path: "/_search".into(),
        query: vec![],
        headers: vec![],
        body: vec![],
    };
    let from = match srv.node.get() {
        Some(n) => match crate::cluster::shard_pages(n, expr, &req, &asked)? {
            Some(p) => Shards::There(p),
            None => return Ok(None),
        },
        None => {
            let targets = srv.routed_targets(expr, &req)?;
            let of = |t: Target| Reader::new(t.index, t.shard, t.snap, asked.clone()).map(Mutex::new);
            Shards::Here(targets.into_iter().map(of).collect::<EsResult<_>>()?)
        }
    };
    Ok(Some(Rows {
        from,
        metas,
        pool: srv.pool.clone(),
    }))
}

/// The body of a search as its shards get it.
fn prepared(srv: &Server, expr: &str, mut body: J) -> EsResult<J> {
    let within = crate::join::target_of(Some(expr), &J::Null);
    crate::join::with_inner(|| crate::rewrite::rewrite(srv, &mut body, Some(&within))).0?;
    // (what is wrong with it is told here)
    SearchReq::parse(&body, &[])?;
    Ok(body)
}

impl Rows<'_> {
    fn count(&self) -> usize {
        match &self.from {
            Shards::Here(all) => all.len(),
            Shards::There(all) => all.count(),
        }
    }

    /// The next pages of these shards: which, from where on, and how many rows at most.
    fn pages(&self, wanted: Vec<(usize, u64, usize)>) -> Vec<(usize, EsResult<Page>)> {
        use rayon::prelude::*;
        match &self.from {
            Shards::Here(all) => {
                let mode = exec::Mode::current();
                let one = |(i, after, most): (usize, u64, usize)| {
                    let page = || {
                        let mut r = all[i].lock().unwrap_or_else(|p| p.into_inner());
                        crate::memgov::guarded(|| crate::memgov::stoppable(|| r.page(after, most)))
                    };
                    (i, mode.run(page))
                };
                self.pool.install(|| wanted.into_par_iter().map(one).collect())
            }
            Shards::There(all) => {
                let at: Vec<usize> = wanted.iter().map(|w| w.0).collect();
                let pages = rdb_common::thread::side_by_side(wanted, |(i, after, most)| all.page(i, after, most));
                let lost = |_| Err(EsError::new(500, "exception", "a page of a shard panicked"));
                at.into_iter()
                    .zip(pages.into_iter().map(|p| p.unwrap_or_else(lost)))
                    .collect()
            }
        }
    }

    /// The rows in their order into `ex` until it has enough; how many there were, and how many values.
    pub(super) fn stream(&self, ex: &mut Exec) -> EsResult<(u64, u64)> {
        struct Part {
            pages: VecDeque<Page>,
            /// the next row of the first page
            at: usize,
            /// from where on the next page is
            after: u64,
            most: usize,
            over: bool,
        }
        impl Part {
            fn doc(&self) -> Option<u64> {
                self.pages.front().map(|p| p.docs[self.at])
            }
            /// Whether the rows it has are soon at an end.
            fn low(&self) -> bool {
                !self.over && self.pages.len() < 2 && self.pages.front().is_none_or(|p| 2 * self.at >= p.docs.len())
            }
        }
        let new = |_| Part {
            pages: VecDeque::new(),
            at: 0,
            after: 0,
            most: 256,
            over: false,
        };
        let mut parts: Vec<Part> = (0..self.count()).map(new).collect();
        let (mut documents, mut values) = (0u64, 0u64);
        // the first row of every shard
        let mut heads = std::collections::BinaryHeap::with_capacity(parts.len());
        let mut out: Vec<usize> = (0..parts.len()).collect();
        while !ex.done {
            while !out.is_empty() {
                super::go_on()?;
                let low = parts.iter().enumerate().filter(|(_, p)| p.low());
                let wanted = low.map(|(i, p)| (i, p.after, p.most)).collect();
                for (i, page) in self.pages(wanted) {
                    let (page, p) = (page?, &mut parts[i]);
                    p.over = page.last;
                    let Some(doc) = page.docs.last() else { continue };
                    p.after = doc + 1;
                    let each = page.bytes / page.docs.len() + 1;
                    p.most = (4 * p.most).min(MOST_ROWS).min(MOST_BYTES / each).max(1);
                    p.pages.push_back(page);
                }
                out.retain(|&i| match parts[i].doc() {
                    Some(doc) => {
                        heads.push(std::cmp::Reverse((doc, i)));
                        false
                    }
                    None => !parts[i].over,
                });
            }
            let Some(std::cmp::Reverse((_, i))) = heads.pop() else {
                break;
            };
            let p = &mut parts[i];
            let Some(page) = p.pages.front_mut() else { continue };
            let mut row = Vec::with_capacity(page.cols.len());
            for (k, c) in page.cols.iter_mut().enumerate() {
                let v = c.take(p.at);
                values += (k < self.metas && !v.is_null()) as u64;
                row.push(v);
            }
            p.at += 1;
            if p.at == page.docs.len() {
                p.pages.pop_front();
                p.at = 0;
            }
            match p.doc() {
                Some(doc) => heads.push(std::cmp::Reverse((doc, i))),
                None if p.over => {}
                None => out.push(i),
            }
            documents += 1;
            ex.push(row);
        }
        Ok((documents, values))
    }
}
