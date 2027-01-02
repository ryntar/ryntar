//! The `nested` field type: every object of a nested array is matched on its own.
//!
//! Storage. The nested objects of the rows of a segment live in tables next to it, one per nested path that
//! has objects: a table is a segment of its own (`{base}.{tag}seg`, `.{tag}src`, `.{tag}meta` — the columns
//! of the fields of that path, their text indices, and each object as the `_source` of its row) plus, in
//! the meta file of the segment, the row of the document of every object and, for a path inside another
//! nested path, the row of the enclosing object in its table. Objects are stored in the order of their
//! documents, so the objects of a document (or of an enclosing object) are one contiguous range of rows.
//! The rows of the segment itself hold no value of a nested field (unless `include_in_parent` /
//! `include_in_root` copy it there): everything that reads documents is unaware of nested objects, and an
//! index without nested fields has no table and pays nothing.
//!
//! Search. A `nested` query, aggregation or sort evaluates its inner part on the tables as on ordinary
//! segments — through a [`ShardCtx`] whose snapshot is the tables of the path — and joins the result to the
//! enclosing level with the row arrays. Term statistics of a nested field are those of the tables of the
//! shard, which is what Lucene computes over its nested documents.
use crate::error::{EsError, EsResult};
use crate::index::{ChildOf, Index, NestedDir, NestedDoc, NestedTable, PendingDoc, Seg, SegState, ShardSnapshot};
use crate::mapping::{Mapping, Settings};
use crate::query::{Res, ShardCtx, Q};
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;
use serde_json::{json, Map, Value as J};
use std::borrow::Cow;

// ------------------------------------------------------------------ settings and limits

fn limit_of(settings: &Settings, key: &str, default: u64) -> u64 {
    match settings.raw.get(key) {
        Some(J::Number(n)) => n.as_u64().unwrap_or(default),
        Some(J::String(s)) => s.parse().unwrap_or(default),
        _ => default,
    }
}

/// `index.max_inner_result_window`: `from + size` of inner hits and of `top_hits`.
pub fn inner_window(settings: &rdb_common::sync::RwLock<std::sync::Arc<Settings>>) -> u64 {
    settings
        .read()
        .map_or(100, |s| limit_of(&s, "index.max_inner_result_window", 100))
}

/// `index.max_terms_count`: values of one `terms` query.
pub fn most_terms(settings: &rdb_common::sync::RwLock<std::sync::Arc<Settings>>) -> u64 {
    settings
        .read()
        .map_or(65_536, |s| limit_of(&s, "index.max_terms_count", 65_536))
}

/// What the settings of the index let a search ask for: the documents a rescorer may score again, and the fields computed
/// by scripts or read from columns for every hit.
pub fn check_asked(ctx: &ShardCtx<'_>, req: &crate::search::SearchReq) -> EsResult<()> {
    let most = |key: &str, default: u64| {
        ctx.index
            .settings
            .read()
            .map_or(default, |s| limit_of(&s, key, default))
    };
    if let Some(window) = req.rescore.iter().map(|r| r.window).max() {
        let most = most("index.max_rescore_window", 10_000);
        if window as u64 > most {
            return Err(EsError::illegal(format!(
                "Rescore window [{window}] is too large. It must be less than [{most}]. This prevents allocating massive heaps for storing the results to be rescored. This limit can be set by changing the [index.max_rescore_window] index level setting."
            )));
        }
    }
    let columns = (req.docvalue_fields.iter().map(|f| &f.pattern)).collect::<std::collections::HashSet<_>>();
    for (n, what, default, key) in [
        (req.script_fields.len(), "script_fields", 32, "index.max_script_fields"),
        (
            columns.len(),
            "docvalue_fields",
            100,
            "index.max_docvalue_fields_search",
        ),
    ] {
        let most = if n == 0 { default } else { most(key, default) };
        if n as u64 > most {
            return Err(EsError::illegal(format!(
                "Trying to retrieve too many {what}. Must be less than or equal to: [{most}] but was [{n}]. This limit can be set by changing the [{key}] index level setting."
            )));
        }
    }
    Ok(())
}

/// `index.max_regex_length`: characters of a regular expression in a query.
pub fn regex_length(settings: &rdb_common::sync::RwLock<std::sync::Arc<Settings>>) -> u64 {
    settings
        .read()
        .map_or(1000, |s| limit_of(&s, "index.max_regex_length", 1000))
}

/// `index.mapping.nested_objects.limit`: nested objects one document may hold, over all its nested fields.
pub fn objects_limit(settings: &rdb_common::sync::RwLock<std::sync::Arc<Settings>>) -> u64 {
    match settings.read() {
        Ok(s) => limit_of(&s, "index.mapping.nested_objects.limit", 10_000),
        Err(_) => 10_000,
    }
}

/// The limits of the fields of a mapping.
pub fn check_fields_limit(mapping: &Mapping, settings: &Settings) -> EsResult<()> {
    let levels = depth_limit(settings);
    for path in mapping.fields.keys() {
        crate::mapping::check_levels(path, levels)?;
    }
    for path in &mapping.objects {
        if path.bytes().filter(|&b| b == b'.').count() + 2 > levels {
            crate::mapping::check_levels(&format!("{path}."), levels)?;
        }
    }
    if mapping.is_over(settings.total_fields_limit) {
        return Err(EsError::illegal(format!(
            "Limit of total fields [{}] has been exceeded",
            settings.total_fields_limit
        )));
    }
    if mapping.nested.is_empty() {
        return Ok(());
    }
    check_nested_limits(mapping, settings)
}

/// `index.mapping.nested_fields.limit` and `index.mapping.nested_parents.limit`: the nested paths of a mapping, and the
/// levels that hold some, the document among them.
pub fn check_nested_limits(mapping: &Mapping, settings: &Settings) -> EsResult<()> {
    let over = |what: &str, n: usize, or: u64| {
        let limit = limit_of(settings, &format!("index.mapping.nested_{what}.limit"), or);
        match n as u64 > limit {
            true => Err(EsError::illegal(format!(
                "Limit of nested {what} [{limit}] has been exceeded"
            ))),
            false => Ok(()),
        }
    };
    over("fields", mapping.nested.len(), 100)?;
    let parents: std::collections::HashSet<Option<&str>> = (mapping.nested.keys())
        .map(|p| mapping.nested_chain(p).last().copied())
        .collect();
    over("parents", parents.len(), 50)
}

/// `index.mapping.depth.limit`
pub fn depth_limit(settings: &Settings) -> usize {
    limit_of(settings, "index.mapping.depth.limit", 20) as usize
}

// ------------------------------------------------------------------ tables: build, merge

/// Rows of `rows` (which never decreases) equal to `parent`: the objects of one document or enclosing object.
#[inline]
pub fn children(rows: &[u32], parent: u32) -> std::ops::Range<usize> {
    let start = rows.partition_point(|r| *r < parent);
    let len = rows[start..].partition_point(|r| *r == parent);
    start..start + len
}

/// The tables of the nested objects of documents that become the rows of a segment, `order[row]` being the
/// document of a row.
pub(crate) fn build_tables(
    index: &Index,
    base: &str,
    seg_id: u64,
    docs: &[&PendingDoc],
    order: &[usize],
) -> EsResult<Vec<NestedTable>> {
    struct Acc<'d> {
        path: String,
        rows: Vec<&'d PendingDoc>,
        root: Vec<u32>,
        parent: Option<(u32, Vec<u32>)>,
    }
    fn walk<'d>(list: &'d [NestedDoc], root: u32, parent: Option<(u32, u32)>, tabs: &mut Vec<Acc<'d>>) {
        for nd in list {
            let ti = match tabs.iter().position(|t| *t.path == *nd.path) {
                Some(i) => i,
                None => {
                    tabs.push(Acc {
                        path: nd.path.to_string(),
                        rows: Vec::new(),
                        root: Vec::new(),
                        parent: parent.map(|(t, _)| (t, Vec::new())),
                    });
                    tabs.len() - 1
                }
            };
            let row = tabs[ti].rows.len() as u32;
            tabs[ti].rows.push(&nd.row);
            tabs[ti].root.push(root);
            if let (Some((_, p)), Some(acc)) = (parent, tabs[ti].parent.as_mut()) {
                acc.1.push(p);
            }
            walk(&nd.row.doc.nested, root, Some((ti as u32, row)), tabs);
        }
    }
    let mut tabs: Vec<Acc<'_>> = Vec::new();
    for (row, &i) in order.iter().enumerate() {
        walk(&docs[i].doc.nested, row as u32, None, &mut tabs);
    }
    let mut out = Vec::with_capacity(tabs.len());
    for (ti, t) in tabs.into_iter().enumerate() {
        let of = ChildOf {
            path: t.path.clone(),
            tag: format!("n{ti}"),
        };
        let tag = of.tag.clone();
        let identity: Vec<usize> = (0..t.rows.len()).collect();
        let seg = index.build_rows(base, Some(of), seg_id, &t.rows, &identity, Vec::new())?;
        out.push(NestedTable {
            dir: NestedDir {
                path: t.path,
                tag,
                root: t.root,
                parent: t.parent,
            },
            seg: Arc::new(seg),
        });
    }
    Ok(out)
}

/// The tables of a merged segment whose rows are `rows` — (input segment, row) — of `segs`: the objects of
/// the kept rows, renumbered.
pub(crate) fn merge_tables(
    index: &Index,
    base: &str,
    seg_id: u64,
    segs: &[SegState],
    rows: &[(u32, u32)],
    bare: Option<&crate::keptsource::Bare>,
) -> EsResult<Vec<NestedTable>> {
    // an enclosing path is a proper prefix of the paths inside it: shorter paths first
    let mut paths: Vec<&str> = Vec::new();
    for st in segs {
        for t in &st.seg.nested {
            if !paths.contains(&t.dir.path.as_str()) {
                paths.push(&t.dir.path);
            }
        }
    }
    paths.sort_by_key(|p| (p.len(), *p));
    // per path already written: (path, index of its table in the output, old row → new row per input)
    let mut done: Vec<(&str, u32, Vec<Vec<u32>>)> = Vec::new();
    let mut out: Vec<NestedTable> = Vec::new();
    for path in paths {
        let tables: Vec<Option<&NestedTable>> = segs
            .iter()
            .map(|st| st.seg.nested.iter().find(|t| t.dir.path == path))
            .collect();
        let mut inputs: Vec<SegState> = Vec::new();
        let input_of: Vec<u32> = tables
            .iter()
            .map(|t| match t {
                Some(t) => {
                    inputs.push(SegState {
                        seg: t.seg.clone(),
                        deletes: None,
                    });
                    inputs.len() as u32 - 1
                }
                None => u32::MAX,
            })
            .collect();
        let mut maps: Vec<Vec<u32>> = tables
            .iter()
            .map(|t| vec![u32::MAX; t.map_or(0, |t| t.seg.rows as usize)])
            .collect();
        let mut new_rows: Vec<(u32, u32)> = Vec::new();
        let mut root: Vec<u32> = Vec::new();
        let mut parent: Option<(u32, Vec<u32>)> = None;
        for (new_root, &(si, r)) in rows.iter().enumerate() {
            let Some(t) = tables[si as usize] else { continue };
            for c in children(&t.dir.root, r) {
                maps[si as usize][c] = new_rows.len() as u32;
                new_rows.push((input_of[si as usize], c as u32));
                root.push(new_root as u32);
                if let Some((pt, prow)) = &t.dir.parent {
                    let ppath = segs[si as usize].seg.nested[*pt as usize].dir.path.as_str();
                    let (_, pi, pmaps) = done.iter().find(|d| d.0 == ppath).ok_or_else(|| {
                        EsError::new(500, "corrupt_index_exception", format!("nested table [{ppath}]"))
                    })?;
                    parent
                        .get_or_insert_with(|| (*pi, Vec::new()))
                        .1
                        .push(pmaps[si as usize][prow[c] as usize]);
                }
            }
        }
        if new_rows.is_empty() {
            continue;
        }
        let of = ChildOf {
            path: path.to_string(),
            tag: format!("n{}", out.len()),
        };
        let tag = of.tag.clone();
        let seg = index.merge_rows(base, Some(of), seg_id, &inputs, &new_rows, Vec::new(), bare)?;
        done.push((path, out.len() as u32, maps));
        out.push(NestedTable {
            dir: NestedDir {
                path: path.to_string(),
                tag,
                root,
                parent,
            },
            seg: Arc::new(seg),
        });
    }
    Ok(out)
}

/// The lists made for all the objects of a table: how many objects each has.
#[cfg(test)]
pub static JOINED: rdb_common::sync::Mutex<Vec<usize>> = rdb_common::sync::Mutex::new(Vec::new());

/// For every row of table `ti` of a segment: the row of the object (or document) it is in at `scope` —
/// `None` for the document, otherwise an enclosing nested path.
pub(crate) fn join_rows<'s>(seg: &'s Seg, ti: usize, scope: Option<&str>) -> EsResult<Cow<'s, [u32]>> {
    let t = &seg.nested[ti];
    let Some(scope) = scope else {
        return Ok(Cow::Borrowed(&t.dir.root));
    };
    let outside = || {
        EsError::new(
            500,
            "exception",
            format!("nested path [{}] is not inside [{scope}]", t.dir.path),
        )
    };
    let (mut pt, first) = t.dir.parent.as_ref().ok_or_else(outside)?;
    let mut rows: Cow<'s, [u32]> = Cow::Borrowed(first);
    loop {
        let p = &seg.nested[pt as usize];
        if p.dir.path == scope {
            return Ok(rows);
        }
        let (next, up) = p.dir.parent.as_ref().ok_or_else(outside)?;
        #[cfg(test)]
        JOINED.lock().unwrap().push(rows.len());
        crate::util::paced(rows.len());
        rows = Cow::Owned(rows.iter().map(|r| up[*r as usize]).collect());
        pt = *next;
    }
}

/// Whether `path` is a nested path strictly inside `scope` (any nested path is inside the document).
pub(crate) fn inside(path: &str, scope: Option<&str>) -> bool {
    match scope {
        None => true,
        Some(s) => path.strip_prefix(s).is_some_and(|r| r.starts_with('.')),
    }
}

// ------------------------------------------------------------------ the level a context evaluates at

/// Set on a [`ShardCtx`] whose segments are the tables of a nested path.
pub struct Scope<'a> {
    pub path: String,
    /// the enclosing nested path this level was entered from (`None` — the document)
    pub up: Option<String>,
    /// the snapshot of the documents
    pub root: &'a ShardSnapshot,
    /// the segments of the documents of all shards, when term statistics are taken over them
    pub root_stats: Option<Arc<Vec<SegState>>>,
}

impl<'a> ShardCtx<'a> {
    /// The nested path this context evaluates at (`None` — documents).
    pub(crate) fn scope_path(&self) -> Option<&str> {
        self.scope.as_ref().map(|s| s.path.as_str())
    }

    /// The snapshot of the documents.
    pub(crate) fn root_snap(&self) -> &'a ShardSnapshot {
        match &self.scope {
            Some(s) => s.root,
            None => self.snap,
        }
    }

    /// The segment of the documents a segment of this context belongs to (itself, at the document level).
    pub(crate) fn root_seg(&self, st: &SegState) -> Option<&'a SegState> {
        self.root_snap().segs.iter().find(|s| s.seg.id == st.seg.id)
    }

    /// The context of the tables of `path` (`None` — no segment of the shard has such objects). Created once
    /// per request, so that the statistics it gathers serve every segment.
    pub(crate) fn child_ctx(&self, path: &str) -> Option<Arc<ShardCtx<'a>>> {
        if let Some((_, c)) = self.kids.lock().ok()?.iter().find(|(p, _)| p == path) {
            return Some(c.clone());
        }
        let root = self.root_snap();
        let snap: &'a ShardSnapshot = root.nested_snap(path)?;
        let root_stats = match &self.scope {
            Some(s) => s.root_stats.clone(),
            None => self.stat_segs.clone(),
        };
        let mut ctx = ShardCtx::new(self.index, snap, self.mapping, self.scores);
        ctx.knn = self.knn.shared();
        ctx.new_exec = self.new_exec;
        ctx.until = self.until;
        ctx.term_lists = self.term_lists.clone();
        ctx.agg_kept = self.agg_kept.clone();
        ctx = ctx.with_names(self.names()).with_runtime(&self.runtime);
        (ctx.dfs_stats, ctx.dfs_collect) = (self.dfs_stats.clone(), self.dfs_collect.clone());
        ctx.stat_segs = root_stats.as_ref().map(|all| {
            let tables = all.iter().flat_map(|st| {
                st.seg.nested.iter().filter(|t| t.dir.path == path).map(|t| SegState {
                    seg: t.seg.clone(),
                    deletes: None,
                })
            });
            Arc::new(tables.collect())
        });
        ctx.scope = Some(Scope {
            path: path.to_string(),
            up: self.scope_path().map(str::to_string),
            root,
            root_stats,
        });
        let ctx = Arc::new(ctx);
        if let Ok(mut kids) = self.kids.lock() {
            kids.push((path.to_string(), ctx.clone()));
        }
        Some(ctx)
    }

    /// The table of `path` for a segment of this context, with the context it is evaluated in and, per
    /// object, the row of this context's segment it belongs to. `None` — the segment has no such objects.
    pub(crate) fn table(&self, path: &str, st: &SegState) -> EsResult<Option<Table<'a>>> {
        self.table_of(path, st, None)
    }

    /// The context the objects of `path` of a segment are evaluated in, their table and its place among those of the
    /// segment.
    fn level(&self, path: &str, st: &SegState) -> Option<(Arc<ShardCtx<'a>>, SegState, usize)> {
        let root = self.root_seg(st)?;
        let ti = root.seg.nested.iter().position(|t| t.dir.path == path)?;
        let seg = root.seg.nested[ti].seg.clone();
        Some((self.child_ctx(path)?, SegState { seg, deletes: None }, ti))
    }

    /// The same while a page is fetched.
    fn table_of(&self, path: &str, st: &SegState, cache: Option<&InnerCache>) -> EsResult<Option<Table<'a>>> {
        let Some(root) = self.root_seg(st) else { return Ok(None) };
        let Some((ctx, objects, ti)) = self.level(path, st) else {
            return Ok(None);
        };
        // (a level further down than the next one: it is put together from those between)
        let key = || {
            let scope = self.scope_path().unwrap_or_default();
            (Arc::as_ptr(&root.seg) as usize, ti, scope.to_string())
        };
        let kept = cache.and_then(|c| c.joins.borrow().get(&key()).cloned());
        let join = match kept {
            Some(j) => Join::Kept(j),
            None => {
                let join = Join::from(join_rows(&root.seg, ti, self.scope_path())?);
                if let (Join::Kept(j), Some(c)) = (&join, cache) {
                    c.joins.borrow_mut().insert(key(), j.clone());
                }
                join
            }
        };
        Ok(Some(Table { ctx, st: objects, join }))
    }
}

/// See [`Table::join`].
pub enum Join<'a> {
    Own(&'a [u32]),
    Kept(Arc<[u32]>),
}

impl<'a> From<Cow<'a, [u32]>> for Join<'a> {
    fn from(j: Cow<'a, [u32]>) -> Join<'a> {
        match j {
            Cow::Borrowed(j) => Join::Own(j),
            Cow::Owned(j) => Join::Kept(j.into()),
        }
    }
}

impl std::ops::Deref for Join<'_> {
    type Target = [u32];
    fn deref(&self) -> &[u32] {
        match self {
            Join::Own(j) => j,
            Join::Kept(j) => j,
        }
    }
}

/// A table of nested objects seen from an enclosing level.
pub struct Table<'a> {
    pub ctx: Arc<ShardCtx<'a>>,
    pub st: SegState,
    /// row of the enclosing level per object; never decreases
    pub join: Join<'a>,
}

pub(crate) fn not_nested(path: &str) -> EsError {
    EsError::new(
        400,
        "query_shard_exception",
        format!("[nested] failed to find nested object under path [{path}]"),
    )
}

/// A nested path used inside another one it does not lie in. Lucene pairs such objects with whatever
/// enclosing object follows them in the index, which depends on the order of the fields in the source.
pub(crate) fn not_inside(what: &str, path: &str, scope: &str) -> EsError {
    EsError::illegal(format!(
        "not supported by this server: [{what}] with path [{path}] inside the nested path [{scope}] it is not a part of"
    ))
}

// ------------------------------------------------------------------ the `nested` query

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ScoreMode {
    Avg,
    Sum,
    Min,
    Max,
    None,
}

impl ScoreMode {
    fn lucene_name(self) -> &'static str {
        match self {
            ScoreMode::Avg => "Avg",
            ScoreMode::Sum => "Total",
            ScoreMode::Min => "Min",
            ScoreMode::Max => "Max",
            ScoreMode::None => "None",
        }
    }
}

#[derive(Debug)]
pub struct NestedQ {
    pub path: String,
    pub query: Q,
    pub mode: ScoreMode,
    pub ignore_unmapped: bool,
    pub boost: f32,
    pub inner_hits: Option<InnerHits>,
}

impl NestedQ {
    /// The name its `inner_hits` have in a hit.
    pub fn inner_name(&self) -> Option<&str> {
        let ih = self.inner_hits.as_ref()?;
        Some(if ih.name.is_empty() { &self.path } else { &ih.name })
    }
}

/// `inner_hits` of a nested query: the objects that matched, per hit.
#[derive(Debug)]
pub struct InnerHits {
    pub name: String,
    /// page, sort and fetch options, as a search request whose query is the inner query (and whose own
    /// `inner` are the `inner_hits` of the nested queries inside it)
    pub req: crate::search::SearchReq,
}

/// A value that is read as text, one in a list too.
fn one_text(v: &J) -> String {
    match v {
        J::Array(a) => a.last().map_or(String::new(), one_text),
        v => crate::query::json_text(v),
    }
}

/// How the scores of several objects or children become one.
pub(crate) fn score_mode(v: Option<&J>) -> EsResult<Option<ScoreMode>> {
    let Some(v) = v.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let name = one_text(v);
    Ok(Some(match name.as_str() {
        "avg" => ScoreMode::Avg,
        "sum" => ScoreMode::Sum,
        "min" => ScoreMode::Min,
        "max" => ScoreMode::Max,
        "none" => ScoreMode::None,
        _ => {
            return Err(EsError::illegal(format!(
                "No score mode for child query [{name}] found"
            )))
        }
    }))
}

/// Parses the body of a `nested` query.
pub fn parse_query(body: &J) -> EsResult<Q> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("[nested] query malformed, no start_object after query name"))?;
    for k in o.keys() {
        if !matches!(
            k.as_str(),
            "path" | "query" | "score_mode" | "ignore_unmapped" | "boost" | "_name" | "inner_hits"
        ) {
            return Err(EsError::parsing(format!("[nested] query does not support [{k}]")));
        }
    }
    let given = |k: &str| o.get(k).filter(|v| !v.is_null());
    if let Some(k) = (o.iter()).find_map(|(k, v)| (v.is_object() && matches!(&**k, "path" | "score_mode")).then_some(k))
    {
        return Err(EsError::parsing(format!("[nested] query does not support [{k}]")).at_value(k));
    }
    let path = given("path").map(one_text);
    let path = path.ok_or_else(|| EsError::illegal("[nested] requires 'path' field"))?;
    let query = given("query").ok_or_else(|| EsError::illegal("[nested] requires 'query' field"))?;
    if !query.is_object() {
        return Err(EsError::parsing("[nested] query does not support [query]").at_value("query"));
    }
    let query = crate::query::parse_inner(query)?;
    let mode = score_mode(o.get("score_mode"))?.unwrap_or(ScoreMode::Avg);
    let inner_hits = match o.get("inner_hits") {
        None => None,
        Some(def) => Some(parse_inner_hits(def, &path, &query)?),
    };
    Ok(Q::Nested(Arc::new(NestedQ {
        path,
        query,
        mode,
        ignore_unmapped: crate::query::bool_option("nested", body, "ignore_unmapped")?.unwrap_or(false),
        boost: crate::query::boost_of("nested", body)?,
        inner_hits,
    })))
}

fn parse_inner_hits(def: &J, path: &str, query: &Q) -> EsResult<InnerHits> {
    let o = def
        .as_object()
        .ok_or_else(|| EsError::x_content("[inner_hits] must be an object"))?;
    let mut body = Map::new();
    for (k, v) in o {
        match k.as_str() {
            "name" | "ignore_unmapped" => {}
            "from"
            | "size"
            | "sort"
            | "_source"
            | "highlight"
            | "explain"
            | "version"
            | "seq_no_primary_term"
            | "track_scores"
            | "fields"
            | "docvalue_fields"
            | "script_fields"
            | "stored_fields" => {
                body.insert(k.clone(), v.clone());
            }
            "collapse" => {
                return Err(EsError::illegal(
                    "not supported by this server: [collapse] in the [inner_hits] of a nested query",
                ))
            }
            _ => return Err(EsError::x_content(format!("[inner_hits] unknown field [{k}]"))),
        }
    }
    body.entry("size").or_insert(json!(3));
    let mut req = crate::search::SearchReq::parse(&J::Object(body), &[]).map_err(|e| {
        // what the highlighter refuses is an error in a field of the `inner_hits`
        match e.at_under("highlight", "inner_hits") {
            Ok(e) => EsError::wrapped(e, "[inner_hits] failed to parse field [highlight]"),
            Err(e) => e,
        }
    })?;
    if req.seq_no {
        // (the reference fails every shard with this, as a server error)
        return Err(EsError::shard_failure(
            EsError::new(
                500,
                "unsupported_operation_exception",
                "nested documents are not assigned sequence numbers",
            ),
            "",
        ));
    }
    req.query = scored_whole(query);
    req.inner.clear();
    collect_inner(query, &mut req.inner);
    Ok(InnerHits {
        name: o.get("name").and_then(|n| n.as_str()).unwrap_or(path).to_string(),
        req,
    })
}

/// The `inner_hits` of a clause of the `knn` section, as a nested query without a path: the path (and the name,
/// when none is given) are those of the field in the mapping of each index.
pub fn knn_inner(def: &J, knn: &crate::vectors::KnnQ) -> EsResult<Arc<NestedQ>> {
    let query = Q::Knn(Arc::new(knn.clone()));
    let inner = parse_inner_hits(def, "", &query)
        .map_err(|e| EsError::wrapped(e, "[knn] failed to parse field [inner_hits]"))?;
    Ok(Arc::new(NestedQ {
        path: String::new(),
        query,
        mode: ScoreMode::Max,
        ignore_unmapped: true,
        boost: 1.0,
        inner_hits: Some(inner),
    }))
}

/// The path of a nested query and the name of its `inner_hits` (see [`knn_inner`]).
fn path_and_name<'q>(n: &'q NestedQ, ih: &'q InnerHits, mapping: &'q Mapping) -> (&'q str, &'q str) {
    let path = match &n.query {
        Q::Knn(k) if n.path.is_empty() => mapping.get(&k.field).and_then(|f| f.nested.as_deref()).unwrap_or(""),
        _ => &n.path,
    };
    (path, if ih.name.is_empty() { path } else { &ih.name })
}

/// The query whose matches are the `inner_hits` of `q`: a search for the nearest objects matches only the best
/// one of each document, its `inner_hits` are all of them, scored.
fn scored_whole(q: &Q) -> Q {
    fn has_knn(q: &Q) -> bool {
        matches!(q, Q::Knn(_)) || q.children().into_iter().any(has_knn)
    }
    if !has_knn(q) {
        return q.clone();
    }
    let mut q = q.clone();
    let whole = |q: &mut Q| *q = scored_whole(q);
    match &mut q {
        Q::Knn(k) => Arc::make_mut(k).exact = true,
        Q::Nested(n) => {
            *n = Arc::new(NestedQ {
                path: n.path.clone(),
                query: scored_whole(&n.query),
                mode: n.mode,
                ignore_unmapped: n.ignore_unmapped,
                boost: n.boost,
                inner_hits: None,
            })
        }
        q => q.children_mut().into_iter().for_each(whole),
    }
    q
}

/// The nested queries with `inner_hits` of a query, down to (not into) the first nested query on every
/// branch: a nested query without `inner_hits` hides those inside it, as in Elasticsearch.
/// Returns whether the query has a nested query at all.
pub fn collect_inner(q: &Q, out: &mut Vec<Arc<NestedQ>>) -> bool {
    match q {
        Q::Nested(n) => {
            if n.inner_hits.is_some() {
                out.push(n.clone());
            }
            true
        }
        // (nothing a `must_not` clause matches is in a hit)
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            ..
        } => {
            let mut any = false;
            for c in must.iter().chain(filter).chain(should) {
                any |= collect_inner(c, out);
            }
            any | must_not.iter().any(has_nested)
        }
        other => {
            let mut any = false;
            for c in other.children() {
                any |= collect_inner(c, out);
            }
            any
        }
    }
}

fn has_nested(q: &Q) -> bool {
    matches!(q, Q::Nested(_)) || q.children().into_iter().any(has_nested)
}

/// What a shard checks of the nested queries of a request before it looks at its segments (it may have
/// none): the paths, and the `inner_hits` definitions.
#[cold]
#[inline(never)]
pub fn check_request(req: &crate::search::SearchReq, mapping: &Mapping, window: u64) -> EsResult<()> {
    fn paths(q: &Q, mapping: &Mapping, scope: Option<&str>) -> EsResult<()> {
        let Q::Nested(n) = q else {
            return q.children().into_iter().try_for_each(|c| paths(c, mapping, scope));
        };
        if !mapping.nested.contains_key(&n.path) {
            return if n.ignore_unmapped {
                Ok(())
            } else {
                Err(not_nested(&n.path))
            };
        }
        if let Some(s) = scope {
            if !inside(&n.path, scope) {
                return Err(not_inside("nested", &n.path, s));
            }
        }
        paths(&n.query, mapping, Some(&n.path))
    }
    paths(&req.query, mapping, None)?;
    if let Some(pf) = &req.post_filter {
        paths(pf, mapping, None)?;
    }
    check_inner(&req.inner, mapping, window)
}

/// The sorts of the `inner_hits` of a nested query and of those inside it ([`crate::search::check_sorts`]).
pub fn check_inner_sorts(ctx: &ShardCtx<'_>, n: &NestedQ) -> EsResult<()> {
    let Some(ih) = &n.inner_hits else { return Ok(()) };
    // (a nested object that is not there has no hits to sort)
    if ctx.mapping.nested.contains_key(path_and_name(n, ih, ctx.mapping).0) {
        crate::search::check_sorts(ctx, &ih.req.sort)?;
    }
    check_asked(ctx, &ih.req)?;
    ih.req.inner.iter().try_for_each(|n| check_inner_sorts(ctx, n))
}

/// Checks the `inner_hits` of a request on a shard: names are unique at a level, windows are bounded.
fn check_inner(list: &[Arc<NestedQ>], mapping: &Mapping, most: u64) -> EsResult<()> {
    let mut seen: Vec<&str> = Vec::new();
    for n in list {
        let Some(ih) = &n.inner_hits else { continue };
        let (_, name) = path_and_name(n, ih, mapping);
        if seen.contains(&name) {
            return Err(EsError::illegal(format!(
                "[inner_hits] already contains an entry for key [{name}]"
            )));
        }
        seen.push(name);
        let window = ih.req.from.saturating_add(ih.req.size);
        if window as u64 > most {
            return Err(EsError::illegal(format!(
                "Inner result window is too large, the inner hit definition's [{}]'s from + size must be less than or equal to: [{most}] but was [{window}]. This limit can be set by changing the [index.max_inner_result_window] index level setting.",
                if ih.name.is_empty() || ih.name == n.path { "null" } else { &ih.name }
            )));
        }
        check_inner(&ih.req.inner, mapping, most)?;
    }
    Ok(())
}

impl<'a> ShardCtx<'a> {
    /// Evaluates a `nested` query on a segment of this context: the inner query on the objects of the
    /// path, then one row per enclosing object (or document) that has a matching object, scored from the
    /// scores of its objects.
    #[cold]
    #[inline(never)]
    pub(crate) fn eval_nested(&self, n: &NestedQ, st: &SegState, need: bool) -> EsResult<Res> {
        let rows = st.seg.rows as usize;
        let mut out = Res {
            docs: RoaringBitmap::new(),
            scores: need.then(|| vec![0f32; rows]),
        };
        if !self.mapping.nested.contains_key(&n.path) {
            if n.ignore_unmapped {
                return Ok(out);
            }
            return Err(not_nested(&n.path));
        }
        if let Some(scope) = self.scope_path() {
            if !inside(&n.path, Some(scope)) {
                return Err(not_inside("nested", &n.path, scope));
            }
        }
        let Some(t) = self.table(&n.path, st)? else {
            return Ok(out);
        };
        let scored = need && n.mode != ScoreMode::None;
        let res = match n.query.has_script() {
            // (a script runs on the objects of the documents that count, not on those of others or of deleted ones)
            true => {
                let mut all = RoaringBitmap::new();
                all.insert_range(0..st.seg.rows);
                if let Some(gone) = &st.deletes {
                    all -= &**gone;
                }
                let all = crate::scorefn::only_among(st, all);
                let objs = t.join.iter().enumerate().filter(|(_, row)| all.contains(**row));
                let objs = RoaringBitmap::from_sorted_iter(objs.map(|(i, _)| i as u32)).unwrap_or_default();
                crate::scorefn::among(&t.st, &objs, || t.ctx.eval(&n.query, &t.st, scored))?
            }
            false => t.ctx.eval(&n.query, &t.st, scored)?,
        };
        let child_scores = res.scores.as_deref().filter(|_| scored);
        // objects arrive in row order, those of one parent together
        let mut it = res.docs.iter().peekable();
        while let Some(c) = it.next() {
            let parent = t.join[c as usize];
            let first = child_scores.map_or(0.0, |s| s[c as usize]);
            // the score is accumulated in double precision and rounded once, as Lucene's block join does
            let mut acc = first as f64;
            let mut count = 1u32;
            while let Some(&next) = it.peek() {
                if t.join[next as usize] != parent {
                    break;
                }
                it.next();
                count += 1;
                let s = child_scores.map_or(0.0, |s| s[next as usize]);
                match n.mode {
                    ScoreMode::Avg | ScoreMode::Sum => acc += s as f64,
                    ScoreMode::Min => acc = acc.min(s as f64),
                    ScoreMode::Max => acc = acc.max(s as f64),
                    ScoreMode::None => {}
                }
            }
            if n.mode == ScoreMode::Avg {
                acc /= count as f64;
            }
            out.docs.insert(parent);
            if let Some(scores) = out.scores.as_mut() {
                scores[parent as usize] = if n.mode == ScoreMode::None {
                    0.0
                } else {
                    acc as f32 * n.boost
                };
            }
        }
        Ok(out)
    }

    /// A query on `_id` at a nested level: an object has the `_id` of its document.
    #[cold]
    #[inline(never)]
    pub(crate) fn nested_ids(&self, q: &Q, st: &SegState) -> EsResult<RoaringBitmap> {
        let mut docs = RoaringBitmap::new();
        let Some(root) = self.root_seg(st) else { return Ok(docs) };
        let Some(ti) = root.seg.nested.iter().position(|t| Arc::ptr_eq(&t.seg, &st.seg)) else {
            return Ok(docs);
        };
        let root_ctx = ShardCtx::new(self.index, self.root_snap(), self.mapping, false)
            .with_names(self.names())
            .with_runtime(&self.runtime);
        let matched = root_ctx.eval(q, root, false)?.docs;
        for (row, r) in root.seg.nested[ti].dir.root.iter().enumerate() {
            if matched.contains(*r) {
                docs.insert(row as u32);
            }
        }
        Ok(docs)
    }
}

/// `_explanation` of a nested query for a row it matches, in the words of Lucene's block join. The object
/// numbers are rows of the table of the path (Lucene prints document numbers of its own).
pub(crate) fn explain(
    ctx: &ShardCtx<'_>,
    done: &mut crate::hitfields::Evaluated,
    n: &NestedQ,
    st: &SegState,
    row: u32,
    value: f32,
) -> EsResult<J> {
    let done = done.nested.entry(n as *const NestedQ as usize).or_default();
    let mut best: Option<(f32, u32)> = None;
    let (mut count, mut range) = (0u32, (0usize, 0usize));
    let mut detail = Vec::new();
    if let Some(t) = ctx.table(&n.path, st)? {
        let mine = children(&t.join, row);
        range = (mine.start, mine.end.saturating_sub(1));
        let res = done.eval(&t.ctx, &n.query, &t.st)?;
        for c in mine {
            if res.docs.contains(c as u32) {
                count += 1;
                let s = res.scores.as_ref().map_or(0.0, |s| s[c]);
                if best.is_none_or(|(b, _)| if n.mode == ScoreMode::Min { s < b } else { s > b }) {
                    best = Some((s, c as u32));
                }
            }
        }
        if let Some((_, c)) = best {
            detail.push(crate::hitfields::Explainer::new(&t.ctx, done).explain(&n.query, &t.st, c)?);
        }
    }
    Ok(json!({
        "value": crate::search::score_json(value),
        "description": format!(
            "Score based on {count} child docs in range from {} to {}, using score mode {}",
            range.0,
            range.1,
            n.mode.lucene_name()
        ),
        "details": detail,
    }))
}

// ------------------------------------------------------------------ inner hits

/// What is found while fetching a page for all objects of a table, by (what it is about, table): once per segment, however
/// many hits of the segment are on the page. What runs a script is not here: it sees the objects of one hit.
#[derive(Default)]
pub struct InnerCache {
    /// by the nested query
    queries: PerTable<Arc<Inner>>,
    /// where the keys of a sort come from, by the request of the `inner_hits`
    pub(crate) sorts: PerTable<std::rc::Rc<Vec<crate::search::KeySrc>>>,
    /// the parts of an explained query, by the request
    pub(crate) explained: PerTable<crate::hitfields::Evaluated>,
    /// when the highlights of the page have to be done, those of its inner hits too
    pub(crate) end: std::cell::Cell<Option<std::time::Instant>>,
    /// the objects a named query matches, by the query
    pub(crate) named: PerTable<RoaringBitmap>,
    /// the object (or document) each one is in, by the segment of the documents, the table and the nested path of who asks
    joins: std::cell::RefCell<std::collections::HashMap<(usize, usize, String), Arc<[u32]>>>,
}

type PerTable<T> = std::cell::RefCell<std::collections::HashMap<(usize, usize), T>>;

/// An inner query of `inner_hits` on a table: evaluated once by the legacy evaluator, or compiled once to a
/// clause with a constant score that gives the matching objects of one hit at a time (clause executor).
pub enum Inner {
    Res(Res),
    Clause(Box<dyn crate::exec::Clause>),
}

/// The level hits are fetched at when they are nested objects.
pub(crate) struct HitLevel<'c, 'a> {
    /// the nested path
    pub path: &'c str,
    /// the context of its tables
    pub ctx: &'c ShardCtx<'a>,
}

impl HitLevel<'_, '_> {
    /// `_id` and `_nested` of an object: the `_id` of its document, and its position — the nested field and
    /// the index of the object in it, level by level from the document down.
    pub(crate) fn identity(&self, st: &SegState, row: u32, h: &mut Map<String, J>) -> EsResult<()> {
        let (id, nested) = identity(self.ctx, st, row)?;
        h.insert("_id".into(), J::String(id));
        h.insert("_nested".into(), nested);
        Ok(())
    }

    /// (version, seq_no) of the document of an object.
    pub(crate) fn version(&self, st: &SegState, row: u32) -> (u64, u64) {
        let Some(root) = self.ctx.root_seg(st) else {
            return (1, 0);
        };
        let Some(t) = root.seg.nested.iter().find(|t| Arc::ptr_eq(&t.seg, &st.seg)) else {
            return (1, 0);
        };
        let doc = t.dir.root.get(row as usize).copied().unwrap_or(0);
        root.seg.idt.ver(doc)
    }

    /// The object put back at its path: `{"a": {"c": object}}` for the path `a.c`.
    pub(crate) fn wrap(&self, object: J) -> J {
        let mut v = object;
        for name in self.path.rsplit('.') {
            let mut m = Map::new();
            m.insert(name.to_string(), v);
            v = J::Object(m);
        }
        v
    }

    /// The reverse of [`HitLevel::wrap`], after `_source` filtering: what is left of the object (an empty
    /// object when nothing is).
    pub(crate) fn unwrap(&self, wrapped: Option<J>) -> J {
        let mut v = wrapped.unwrap_or(J::Null);
        for name in self.path.split('.') {
            v = match v {
                J::Object(mut m) => m.remove(name).unwrap_or(J::Null),
                _ => J::Null,
            };
        }
        match v {
            J::Null => json!({}),
            other => other,
        }
    }
}

/// `_id` of the document of a nested object, and its `_nested` position.
pub(crate) fn identity(ctx: &ShardCtx<'_>, st: &SegState, row: u32) -> EsResult<(String, J)> {
    let lost = || EsError::new(500, "exception", "nested object without its segment");
    let root = ctx.root_seg(st).ok_or_else(lost)?;
    let tables = &root.seg.nested;
    let mut ti = tables
        .iter()
        .position(|t| Arc::ptr_eq(&t.seg, &st.seg))
        .ok_or_else(lost)?;
    let mut row = row;
    let id = root.seg.idt.id(tables[ti].dir.root[row as usize]).to_string();
    // from the object up to the document
    let mut nested = J::Null;
    loop {
        let t = &tables[ti];
        let (siblings, name, up) = match &t.dir.parent {
            None => (&t.dir.root, t.dir.path.as_str(), None),
            Some((pt, prow)) => {
                let parent = &tables[*pt as usize].dir.path;
                (
                    prow,
                    &t.dir.path[parent.len() + 1..],
                    Some((*pt as usize, prow[row as usize])),
                )
            }
        };
        let offset = row as usize - children(siblings, siblings[row as usize]).start;
        let mut m = Map::new();
        m.insert("field".into(), json!(name));
        m.insert("offset".into(), json!(offset));
        if !nested.is_null() {
            m.insert("_nested".into(), nested);
        }
        nested = J::Object(m);
        match up {
            Some((pt, prow)) => {
                ti = pt;
                row = prow;
            }
            None => break,
        }
    }
    Ok((id, nested))
}

/// [`crate::scorefn::among`] at any level: of nested objects also the documents they are in count, so that a script on
/// objects further down sees none of other documents.
pub(crate) fn among<T>(ctx: &ShardCtx<'_>, st: &SegState, rows: &RoaringBitmap, f: impl FnOnce() -> T) -> T {
    let root = ctx.scope_path().and_then(|_| ctx.root_seg(st));
    let table = root.and_then(|r| Some((r, r.seg.nested.iter().find(|t| Arc::ptr_eq(&t.seg, &st.seg))?)));
    let Some((root, t)) = table else {
        return crate::scorefn::among(st, rows, f);
    };
    let docs: RoaringBitmap = rows
        .iter()
        .filter_map(|o| t.dir.root.get(o as usize).copied())
        .collect();
    crate::scorefn::among(root, &docs, || crate::scorefn::among(st, rows, f))
}

/// `inner_hits` of a hit — row `row` of a segment of `ctx`: for every nested query with a definition, the
/// objects of the hit that match its inner query.
#[cold]
#[inline(never)]
pub(crate) fn inner_hits(
    ctx: &ShardCtx<'_>,
    shard: u32,
    st: &SegState,
    row: u32,
    list: &[Arc<NestedQ>],
    cache: &InnerCache,
) -> EsResult<Map<String, J>> {
    let mut out = Map::new();
    for n in list {
        let Some(ih) = &n.inner_hits else { continue };
        let (path, name) = path_and_name(n, ih, ctx.mapping);
        if !ctx.mapping.nested.contains_key(path) {
            continue;
        }
        let empty = json!({"hits": {"total": {"value": 0, "relation": "eq"}, "max_score": null, "hits": []}});
        let Some(t) = ctx.table_of(path, st, Some(cache))? else {
            out.insert(name.to_string(), empty);
            continue;
        };
        let key = (Arc::as_ptr(n) as usize, Arc::as_ptr(&t.st.seg) as usize);
        // (a script runs on the objects of this hit: the others may be of documents that are not to be seen)
        let scripted = ih.req.query.has_script();
        let cached = cache.queries.borrow().get(&key).filter(|_| !scripted).cloned();
        let inner = match cached {
            Some(r) => r,
            None => {
                // (kept until the page is fetched, for every clause)
                crate::memgov::check_room(t.st.seg.rows as usize * 5, "<inner_hits>")?;
                // a constant-score inner query on the clause executor: only the objects of the hits are read
                let mut r = None;
                if t.ctx.new_exec && !scripted && crate::exec::scope_const(&t.ctx, &ih.req.query) {
                    let c = crate::exec::compile(&t.ctx, &ih.req.query, &t.st, true)?;
                    if c.const_score().is_some() {
                        #[cfg(test)]
                        crate::exec::topk::cov::bump(&crate::exec::topk::cov::INNER_CLAUSES);
                        r = Some(Inner::Clause(c));
                    }
                }
                let r = match r {
                    Some(r) => r,
                    None if scripted => {
                        let one = RoaringBitmap::from_iter([row]);
                        let found = || t.ctx.eval(&ih.req.query, &t.st, true);
                        Inner::Res(among(ctx, st, &one, found)?)
                    }
                    None => Inner::Res(t.ctx.eval(&ih.req.query, &t.st, true)?),
                };
                let r = Arc::new(r);
                if !scripted {
                    cache.queries.borrow_mut().insert(key, r.clone());
                }
                r
            }
        };
        let mine = children(&t.join, row);
        let mine = mine.start as u32..mine.end as u32;
        let page = match &*inner {
            Inner::Res(res) => {
                let mut rows = RoaringBitmap::new();
                rows.insert_range(mine);
                rows &= &res.docs;
                let scores = res.scores.as_deref();
                crate::search::nested_page(
                    &t,
                    shard,
                    &rows,
                    &|r| scores.map_or(f32::NAN, |s| s[r as usize]),
                    &ih.req,
                    cache,
                )?
            }
            Inner::Clause(c) => {
                let rows = c.bitmap(Some(&crate::exec::Within::Rows(mine)))?;
                // (the legacy evaluation has no scores when the context computes none)
                let v = if t.ctx.scores {
                    c.const_score().unwrap_or(f32::NAN)
                } else {
                    f32::NAN
                };
                crate::search::nested_page(&t, shard, &rows, &|_| v, &ih.req, cache)?
            }
        };
        out.insert(name.to_string(), page);
    }
    Ok(out)
}

// ------------------------------------------------------------------ sorting by a nested field

/// The `nested` context of a sort: the path of the objects whose values count, level by level, each with
/// an optional filter on the objects of the level.
#[derive(Debug)]
pub struct NestedSort {
    pub field: String,
    pub levels: Vec<(String, Option<Q>)>,
    /// only the first objects that have a value count
    pub max_children: Option<usize>,
    /// `max_children` was given below the first level (refused when the sort is prepared, as the
    /// reference refuses it on the shard)
    pub max_children_below: bool,
}

pub(crate) fn parse_sort(field: &str, v: &J) -> EsResult<NestedSort> {
    let bad = || EsError::x_content("[field_sort] failed to parse field [nested]");
    let mut levels = Vec::new();
    let (mut max_children, mut max_children_below) = (None, false);
    let mut cur = Some(v);
    while let Some(level) = cur {
        let o = level.as_object().ok_or_else(bad)?;
        if o.keys()
            .any(|k| !matches!(k.as_str(), "path" | "filter" | "max_children" | "nested"))
        {
            return Err(bad());
        }
        let path = o.get("path").and_then(|p| p.as_str()).ok_or_else(bad)?;
        let filter = o.get("filter").map(crate::query::parse).transpose()?;
        if let Some(m) = o.get("max_children") {
            max_children_below |= !levels.is_empty();
            if levels.is_empty() && o.contains_key("nested") {
                return Err(EsError::illegal(
                    "not supported by this server: [max_children] of a nested sort that has further levels",
                ));
            }
            max_children = Some(m.as_u64().ok_or_else(bad)? as usize);
        }
        levels.push((path.to_string(), filter));
        cur = o.get("nested");
    }
    Ok(NestedSort {
        field: field.to_string(),
        levels,
        max_children,
        max_children_below,
    })
}

/// Whether a sort by a field of nested objects must say which objects count: at the document level, unless
/// every nested object the field is in copies its fields to the document (`include_in_root`).
#[cold]
#[inline(never)]
pub(crate) fn sort_needs_context(ctx: &ShardCtx<'_>, f: &crate::mapping::FieldDef) -> bool {
    ctx.scope.is_none()
        && ctx
            .mapping
            .nested_chain(&f.path)
            .iter()
            .any(|p| !ctx.mapping.nested[*p].include_in_root)
}

/// The sort key of every row of a segment for a sort by a field of nested objects, a key of the kind of
/// these keys, and the key of a row none of whose selected objects has a value.
#[cold]
#[inline(never)]
pub(crate) fn sort_keys(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    spec: &crate::search::SortSpec,
    ns: &NestedSort,
) -> EsResult<(Vec<crate::search::SK>, crate::search::SK, crate::search::SK)> {
    let nk = sort_prepare(ctx, st, spec, ns)?;
    if nk.unmapped {
        return Ok((Vec::new(), nk.like, nk.missing));
    }
    let mut keys = vec![nk.missing.clone(); st.seg.rows as usize];
    if let Some(o) = &nk.objs {
        let n = o.t.st.seg.rows as usize;
        let mut c = 0usize;
        while c < n {
            let parent = o.t.join[c];
            let end = c + o.t.join[c..].partition_point(|p| *p == parent);
            if let Some(k) = nk.key_of(o, c, end) {
                keys[parent as usize] = k;
            }
            c = end;
        }
    }
    Ok((keys, nk.like, nk.missing))
}

/// A sort by a field of nested objects prepared for one segment: what the key of a row is computed from.
pub(crate) struct NestedKeys<'a> {
    /// a key of the kind of the keys
    pub like: crate::search::SK,
    /// the key of a row none of whose selected objects has a value
    pub missing: crate::search::SK,
    /// the field is not mapped (every row is missing, the legacy keys are empty)
    pub unmapped: bool,
    /// the keys are of single precision
    pub single: bool,
    mode: crate::search::SortMode,
    max_children: usize,
    /// `None`: no row has a selected object with a value
    pub objs: Option<SortObjs<'a>>,
}

/// The objects of the last level of a nested sort in one segment.
pub(crate) struct SortObjs<'a> {
    /// the table, its join to the rows of the segment
    pub t: Table<'a>,
    /// the objects that pass the filters of all levels (`None`: all)
    allowed: Option<RoaringBitmap>,
    dv: Arc<crate::index::Dv>,
    multi: Option<Arc<crate::index::MultiCol>>,
}

/// Prepares a nested sort on a segment, with the errors the sort reports.
pub(crate) fn sort_prepare<'a>(
    ctx: &ShardCtx<'a>,
    st: &SegState,
    spec: &crate::search::SortSpec,
    ns: &NestedSort,
) -> EsResult<NestedKeys<'a>> {
    use crate::mapping::FType;
    use crate::search::{missing_float, SortMode, SK};
    if ns.max_children_below {
        return Err(EsError::new(
            400,
            "query_shard_exception",
            "max_children is only supported on top level of nested sort",
        ));
    }
    let mut scope = ctx.scope_path().map(str::to_string);
    for (path, _) in &ns.levels {
        if !ctx.mapping.nested.contains_key(path) {
            return Err(not_nested(path));
        }
        if !inside(path, scope.as_deref()) {
            return Err(not_inside("nested sort", path, scope.as_deref().unwrap_or_default()));
        }
        scope = Some(path.clone());
    }
    let last = ns.levels.last().map(|l| l.0.as_str()).unwrap_or_default();
    let Some(f) = ctx.mapping.get(&ns.field) else {
        let m = crate::search::unmapped_key(spec)?;
        return Ok(NestedKeys {
            like: m.clone(),
            missing: m,
            unmapped: true,
            single: false,
            mode: SortMode::Min,
            max_children: 0,
            objs: None,
        });
    };
    let mode = match spec.mode {
        Some(SortMode::Median) => return Err(EsError::illegal("Unsupported sort mode: MEDIAN")),
        Some(m) => m,
        None if spec.desc => SortMode::Max,
        None => SortMode::Min,
    };
    let unsupported = |what: &str| {
        EsError::illegal(format!(
            "not supported by this server: a nested sort on field [{}] of type [{what}]",
            ns.field
        ))
    };
    let (like, missing) = match &f.ty {
        t if t.is_text() => return Err(crate::fielddata::disabled(f, ctx)),
        FType::Range(_) => return Err(crate::ranges::no_sort(&ns.field)),
        FType::DenseVector(_) => return Err(crate::vectors::no_sort(&ns.field)),
        FType::GeoPoint | FType::GeoShape => return Err(unsupported(f.ty.name())),
        FType::Ip | FType::Version if spec.missing_value.is_some() => {
            return Err(EsError::unsupported(format!(
                "a custom [missing] value of a sort on field [{}] of type [{}]; use [_first] or [_last]",
                ns.field,
                f.ty.name()
            )))
        }
        FType::Keyword { .. } | FType::Ip | FType::Version => {
            if matches!(mode, SortMode::Sum | SortMode::Avg) {
                return Err(EsError::illegal(format!(
                    "sort mode [{}] is not supported for field [{}] of type [{}]: use [min] or [max]",
                    format!("{mode:?}").to_lowercase(),
                    ns.field,
                    f.ty.name()
                )));
            }
            let m = spec
                .missing_value
                .as_ref()
                .map(|v| Arc::from(v.as_str().map(String::from).unwrap_or_else(|| v.to_string())));
            (SK::S(None), SK::S(m))
        }
        t if t.is_float() => (SK::F(0.0), missing_float(spec, t)?),
        _ => (SK::I(0), crate::search::missing_int(spec, f)?),
    };
    let mut nk = NestedKeys {
        like,
        missing,
        unmapped: false,
        single: crate::sortform::is_single(spec, &f.ty),
        mode,
        max_children: ns.max_children.unwrap_or(usize::MAX),
        objs: None,
    };
    if !f.in_scope(Some(last)) {
        return Ok(nk);
    }
    // the objects of the last level that pass the filters of all levels
    let mut allowed: Option<RoaringBitmap> = None;
    let mut level: Option<Table<'_>> = None;
    for (path, filter) in &ns.levels {
        let next = match &level {
            None => ctx.table(path, st)?,
            Some(up) => up.ctx.table(path, &up.st)?,
        };
        let Some(next) = next else {
            return Ok(nk);
        };
        let mut pass = match filter {
            Some(q) => Some(next.ctx.eval(q, &next.st, false)?.docs),
            None => None,
        };
        if let Some(up) = &allowed {
            // an object counts only if the object it is in does
            let own = pass.take();
            let mut kept = RoaringBitmap::new();
            for (c, p) in next.join.iter().enumerate() {
                if up.contains(*p) && own.as_ref().is_none_or(|o| o.contains(c as u32)) {
                    kept.insert(c as u32);
                }
            }
            pass = Some(kept);
        }
        allowed = pass;
        level = Some(next);
    }
    let Some(t) = ctx.table(last, st)? else {
        return Ok(nk);
    };
    let dv = t.st.seg.dv(f.col)?;
    let multi = t.st.seg.multi.get(&f.col).cloned();
    nk.objs = Some(SortObjs { t, allowed, dv, multi });
    Ok(nk)
}

impl NestedKeys<'_> {
    /// The key of the row whose objects are the rows `c..end` of the table (`None`: the missing key).
    pub(crate) fn key_of(&self, o: &SortObjs<'_>, c: usize, end: usize) -> Option<crate::search::SK> {
        use crate::index::{Dv, MvVals};
        use crate::search::{SortMode, SK};
        let (like, mode, max_children) = (&self.like, self.mode, self.max_children);
        let (allowed, dv, multi) = (&o.allowed, &*o.dv, o.multi.as_deref());
        // the common case: the smallest or largest of single integer values of all objects
        if let (SK::I(_), Dv::I { vals, valid }, None, None, SortMode::Min | SortMode::Max) =
            (like, dv, allowed, multi, mode)
        {
            if max_children == usize::MAX {
                let (mut lo, mut hi, mut any) = (i64::MAX, i64::MIN, false);
                for row in c..end {
                    if valid.as_ref().is_none_or(|v| v.get(row)) {
                        let x = vals[row];
                        lo = lo.min(x);
                        hi = hi.max(x);
                        any = true;
                    }
                }
                return any.then_some(SK::I(if mode == SortMode::Max { hi } else { lo }));
            }
        }
        // over the values of the selected objects of this parent
        let (mut count, mut values) = (0usize, 0usize);
        let (mut sum, mut lo, mut hi) = (0f64, f64::INFINITY, f64::NEG_INFINITY);
        let (mut isum, mut ilo, mut ihi) = (0i64, i64::MAX, i64::MIN);
        let (mut slo, mut shi): (Option<Arc<str>>, Option<Arc<str>>) = (None, None);
        for row in c..end {
            if allowed.as_ref().is_some_and(|a| !a.contains(row as u32)) || !dv.has(row) {
                continue;
            }
            if count == max_children {
                break;
            }
            count += 1;
            let more = multi.map(|m| m.range(row as u32)).unwrap_or(0..0);
            match (like, dv) {
                (SK::S(_), Dv::K { dict, codes, .. }) => {
                    // codes follow the order of the values
                    let first = codes[row];
                    let last = match multi.map(|m| m.vals()) {
                        Some(MvVals::K(v)) if !more.is_empty() => v.get(more.end - 1),
                        _ => first,
                    };
                    let (a, b) = (&dict[first as usize], &dict[last as usize]);
                    if slo.as_ref().is_none_or(|x| a.as_bytes() < x.as_bytes()) {
                        slo = Some(a.clone());
                    }
                    if shi.as_ref().is_none_or(|x| b.as_bytes() > x.as_bytes()) {
                        shi = Some(b.clone());
                    }
                }
                (SK::I(_), _) => {
                    let first = dv.i64(row).unwrap_or(0);
                    let (last, rest_sum, rest_len) = match multi.map(|m| m.vals()) {
                        Some(MvVals::I(v)) => (
                            more.clone().last().map(|i| v.get(i)),
                            v.slice(more.clone()).fold(0i64, |a, x| a.wrapping_add(x)),
                            more.len(),
                        ),
                        _ => (None, 0, 0),
                    };
                    ilo = ilo.min(first);
                    ihi = ihi.max(last.unwrap_or(first));
                    isum = isum.wrapping_add(first).wrapping_add(rest_sum);
                    values += 1 + rest_len;
                }
                _ => {
                    let first = dv.f64(row).unwrap_or(0.0);
                    let (last, rest_sum, rest_len) = match multi.map(|m| m.vals()) {
                        Some(MvVals::F(v)) => (
                            more.clone().last().map(|i| v.get(i)),
                            v.slice(more.clone()).sum::<f64>(),
                            more.len(),
                        ),
                        _ => (None, std::iter::empty::<f64>().sum::<f64>(), 0),
                    };
                    lo = rdb_common::float::lower(lo, first);
                    hi = rdb_common::float::higher(hi, last.unwrap_or(first));
                    sum += first + rest_sum;
                    values += 1 + rest_len;
                }
            }
        }
        if count == 0 {
            return None;
        }
        Some(match like {
            SK::S(_) => SK::S(if mode == SortMode::Max { shi } else { slo }),
            SK::I(_) => SK::I(match mode {
                SortMode::Max => ihi,
                SortMode::Sum => isum,
                SortMode::Avg if values <= 1 => isum,
                // (rounded half up, as the reference rounds the average of integers)
                SortMode::Avg => crate::present::java_round(isum as f64 / values.max(1) as f64) as i64,
                _ => ilo,
            }),
            _ => {
                let x = match mode {
                    SortMode::Max => hi,
                    SortMode::Sum => sum,
                    SortMode::Avg => sum / values.max(1) as f64,
                    _ => lo,
                };
                SK::F(if self.single { x as f32 as f64 } else { x })
            }
        })
    }
}

// ------------------------------------------------------------------ `fields` of nested objects

/// A requested field and its format.
type Asked<'a> = (&'a crate::mapping::FieldDef, Option<&'a str>);

/// `fields` values of nested fields, grouped as Elasticsearch returns them: under the outermost nested path
/// one object per nested object that has a value, its fields by their path inside it, the nested paths
/// inside it grouped the same way. `fields` — the requested fields that lie in a nested object, with the
/// function that presents the `_source` values of each.
pub(crate) fn group_fields(
    mapping: &Mapping,
    src: &J,
    fields: &[(&crate::mapping::FieldDef, Option<&str>)],
    present: &dyn Fn(&crate::mapping::FieldDef, Vec<&J>, Option<&str>) -> Vec<J>,
    out: &mut Map<String, J>,
) {
    /// A nested path with the requested fields right in it and the nested paths inside it that have some.
    struct Level<'a> {
        path: &'a str,
        fields: Vec<Asked<'a>>,
        inner: Vec<Level<'a>>,
    }
    fn of<'l, 'a>(all: &'l mut Vec<Level<'a>>, path: &'a str) -> &'l mut Level<'a> {
        let i = all.iter().position(|l| l.path == path).unwrap_or(all.len());
        if i == all.len() {
            all.push(Level {
                path,
                fields: Vec::new(),
                inner: Vec::new(),
            });
        }
        &mut all[i]
    }
    fn level(
        mapping: &Mapping,
        holder: &J,
        at: &Level<'_>,
        present: &dyn Fn(&crate::mapping::FieldDef, Vec<&J>, Option<&str>) -> Vec<J>,
    ) -> Vec<J> {
        let path = at.path;
        let mut objects: Vec<&J> = Vec::new();
        match holder {
            J::Array(a) => objects.extend(a.iter().filter(|x| x.is_object())),
            J::Object(_) => objects.push(holder),
            _ => {}
        }
        let mut out = Vec::new();
        for o in objects {
            crate::util::paced(1 + at.fields.len());
            let mut m = Map::new();
            for (f, format) in &at.fields {
                let source = if f.source_path.is_empty() {
                    &f.path
                } else {
                    &f.source_path
                };
                let Some(rel) = source.strip_prefix(path).and_then(|r| r.strip_prefix('.')) else {
                    continue;
                };
                if let crate::mapping::FType::DenseVector(spec) = &f.ty {
                    if let Some(v) = crate::vectors::object_value(spec, o, rel, mapping.vectors_in_source) {
                        m.insert(f.path[path.len() + 1..].to_string(), v);
                    }
                    continue;
                }
                let mut raw = Vec::new();
                match &f.null_value {
                    // (a point or a shape is one value even when it is written as an array)
                    _ if matches!(f.ty, crate::mapping::FType::GeoPoint | crate::mapping::FType::GeoShape) => {
                        crate::hitfields::source_holders(o, rel, &mut raw)
                    }
                    Some(null) => crate::hitfields::source_values_or(o, rel, null, &mut raw),
                    None => crate::hitfields::source_values(o, rel, &mut raw),
                }
                let vals: Vec<J> = match raw.is_empty() {
                    true => vec![],
                    false => present(f, raw, *format),
                };
                if !vals.is_empty() {
                    m.insert(f.path[path.len() + 1..].to_string(), J::Array(vals));
                }
            }
            for sub in &at.inner {
                let rel = &sub.path[path.len() + 1..];
                let mut holders = Vec::new();
                holders_at(o, rel, &mut holders);
                let mut objects = Vec::new();
                for h in holders {
                    objects.extend(level(mapping, h, sub, present));
                }
                if !objects.is_empty() {
                    m.insert(rel.to_string(), J::Array(objects));
                }
            }
            if !m.is_empty() {
                out.push(J::Object(m));
            }
        }
        out
    }
    /// The values at a path of plain objects (arrays of them are crossed), not descended into.
    fn holders_at<'v>(v: &'v J, path: &str, out: &mut Vec<&'v J>) {
        match v {
            J::Array(a) => a.iter().for_each(|x| holders_at(x, path, out)),
            J::Object(o) => {
                if let Some(x) = o.get(path) {
                    out.push(x);
                }
                for i in crate::util::dots(path, o) {
                    if let Some(x) = o.get(&path[..i]) {
                        holders_at(x, &path[i + 1..], out);
                    }
                }
            }
            _ => {}
        }
    }
    let mut tops: Vec<Level> = Vec::new();
    for &(f, format) in fields {
        let chain = mapping.nested_chain(&f.path);
        let Some((first, rest)) = chain.split_first() else {
            continue;
        };
        let last = rest.iter().fold(of(&mut tops, first), |l, p| of(&mut l.inner, p));
        if f.nested.as_deref() == Some(last.path) {
            last.fields.push((f, format));
        }
    }
    for top in &tops {
        let mut holders = Vec::new();
        holders_at(src, top.path, &mut holders);
        let mut objects = Vec::new();
        for h in holders {
            objects.extend(level(mapping, h, top, present));
        }
        if !objects.is_empty() {
            out.insert(top.path.to_string(), J::Array(objects));
        }
    }
}

// ------------------------------------------------------------------ term statistics across levels

/// The segments term statistics of a field are taken over when its values are held at several levels
/// (`include_in_parent`, `include_in_root`): Lucene has one field for all of them, so documents and nested
/// objects count together.
#[cold]
#[inline(never)]
pub(crate) fn stat_segments(ctx: &ShardCtx<'_>, f: &crate::mapping::FieldDef) -> Vec<SegState> {
    let roots: Vec<SegState> = match &ctx.scope {
        Some(s) => match &s.root_stats {
            Some(all) => all.to_vec(),
            None => s.root.segs.clone(),
        },
        None => match &ctx.stat_segs {
            Some(all) => all.to_vec(),
            None => ctx.snap.segs.clone(),
        },
    };
    let mut out = Vec::new();
    for level in f.nested.iter().chain(f.also.iter()) {
        if level.is_empty() {
            out.extend(roots.iter().cloned());
            continue;
        }
        for st in &roots {
            out.extend(st.seg.nested.iter().filter(|t| t.dir.path == *level).map(|t| SegState {
                seg: t.seg.clone(),
                deletes: None,
            }));
        }
    }
    out
}

// ------------------------------------------------------------------ aggregations

/// The level the sub-aggregations of a `nested` or `reverse_nested` aggregation are collected at, for one
/// segment.
pub(crate) struct AggLevel<'a> {
    pub ctx: Arc<ShardCtx<'a>>,
    pub st: SegState,
    /// `nested`: per object of the path, the row it belongs to at the level of the aggregation (never
    /// decreases). `reverse_nested`: per object of the level of the aggregation, its row at the target.
    pub join: Join<'a>,
}

/// Whether a `nested` aggregation may go to the objects of `path`; `false`: the path is not nested.
fn leads_down(ctx: &ShardCtx<'_>, path: &str) -> EsResult<bool> {
    if !ctx.mapping.nested.contains_key(path) {
        return Ok(false);
    }
    if let Some(scope) = ctx.scope_path() {
        if !inside(path, Some(scope)) {
            return Err(not_inside("nested aggregation", path, scope));
        }
    }
    Ok(true)
}

/// [`agg_down`] and [`agg_up`] for who needs no more than the level: it is asked for again for every hit or bucket,
/// and the rows its objects belong to are a list for all of them.
pub(crate) fn agg_level<'a>(
    ctx: &ShardCtx<'a>,
    st: &SegState,
    hop: &crate::aggs::Kind,
    name: &str,
) -> EsResult<Option<(Arc<ShardCtx<'a>>, SegState)>> {
    Ok(match hop {
        crate::aggs::Kind::Nested { path } if leads_down(ctx, path)? => ctx.level(path, st).map(|l| (l.0, l.1)),
        crate::aggs::Kind::ReverseNested { path } => {
            let up = leads_up(ctx, st, path.as_deref(), name)?;
            Some((up.0, up.1))
        }
        _ => None,
    })
}

/// `nested` aggregation: the objects of `path` (`None` — the path is not nested, or the segment has none).
pub(crate) fn agg_down<'a>(ctx: &ShardCtx<'a>, st: &SegState, path: &str) -> EsResult<Option<AggLevel<'a>>> {
    if !leads_down(ctx, path)? {
        return Ok(None);
    }
    Ok(ctx.table(path, st)?.map(|t| AggLevel {
        ctx: t.ctx,
        st: t.st,
        join: t.join,
    }))
}

/// `reverse_nested` aggregation: from the objects of the level of `ctx` back to their documents, or to the
/// objects of the enclosing nested `path` they are in.
pub(crate) fn agg_up<'a>(ctx: &ShardCtx<'a>, st: &SegState, path: Option<&str>, name: &str) -> EsResult<AggLevel<'a>> {
    let (ctx, st, root, ti) = leads_up(ctx, st, path, name)?;
    Ok(AggLevel {
        ctx,
        st,
        join: join_rows(&root.seg, ti, path)?.into(),
    })
}

/// The context and the table [`agg_up`] leads to, the segment of the documents and the place of the table it comes from.
fn leads_up<'a>(
    ctx: &ShardCtx<'a>,
    st: &SegState,
    path: Option<&str>,
    name: &str,
) -> EsResult<(Arc<ShardCtx<'a>>, SegState, &'a SegState, usize)> {
    let Some(scope) = ctx.scope_path() else {
        return Err(EsError::illegal(format!(
            "Reverse nested aggregation [{name}] can only be used inside a [nested] aggregation"
        )));
    };
    if let Some(p) = path {
        if !ctx.mapping.nested.contains_key(p) || !inside(scope, Some(p)) {
            return Err(EsError::illegal(format!(
                "Reverse nested path [{p}] is not a parent of the current nested scope [{scope}]"
            )));
        }
    }
    let lost = || EsError::new(500, "exception", "nested object without its segment");
    let root = ctx.root_seg(st).ok_or_else(lost)?;
    let ti = root
        .seg
        .nested
        .iter()
        .position(|t| Arc::ptr_eq(&t.seg, &st.seg))
        .ok_or_else(lost)?;
    // (one for the request, as `child_ctx`: it is asked for again for every bucket that is collected on its own)
    let kept = ctx.up.lock().ok().and_then(|c| c.clone());
    let root_ctx = match kept {
        Some(c) => c,
        None => {
            let mut c = ShardCtx::new(ctx.index, ctx.root_snap(), ctx.mapping, ctx.scores)
                .with_names(ctx.names())
                .with_runtime(&ctx.runtime);
            c.new_exec = ctx.new_exec;
            c.knn = ctx.knn.shared();
            c.until = ctx.until;
            c.agg_kept = ctx.agg_kept.clone();
            (c.dfs_stats, c.dfs_collect) = (ctx.dfs_stats.clone(), ctx.dfs_collect.clone());
            c.stat_segs = ctx.scope.as_ref().and_then(|s| s.root_stats.clone());
            let c = Arc::new(c);
            if let Ok(mut up) = ctx.up.lock() {
                *up = Some(c.clone());
            }
            c
        }
    };
    let (up_ctx, up_st) = match path {
        None => (root_ctx, root.clone()),
        Some(p) => {
            let t = root_ctx.level(p, root).ok_or_else(lost)?;
            (t.0, t.1)
        }
    };
    Ok((up_ctx, up_st, root, ti))
}

/// A `top_hits` hit that is a nested object: `_id` of its document, its `_nested` position, and its
/// `_source` — the object, filtered by patterns that are full paths.
#[cold]
#[inline(never)]
pub(crate) fn top_hit(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    row: u32,
    raw: &[u8],
    source: &crate::search::SourceFilter,
    exclude_vectors: Option<bool>,
) -> EsResult<(String, J, J)> {
    let (id, nested) = identity(ctx, st, row)?;
    let source = source.of_tree()?;
    let object: J = crate::util::read_back(raw, "the source of a document")?;
    let level = HitLevel {
        path: ctx.scope_path().unwrap_or_default(),
        ctx,
    };
    if ctx.index.has_vectors.load(std::sync::atomic::Ordering::Relaxed) {
        let whole = level.wrap(object.clone()).to_string();
        if let Some(v) = crate::vectors::hit_source(ctx.index, whole.as_bytes(), source, exclude_vectors)? {
            return Ok((id, nested, level.unwrap(Some(v))));
        }
    }
    let src = match source {
        crate::search::SourceFilter::All => object,
        crate::search::SourceFilter::None => J::Null,
        filter => level.unwrap(crate::search::filter_source(&level.wrap(object), filter)),
    };
    Ok((id, nested, src))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdb_format::storage::{LocalFs, Storage};
    use rdb_format::BlockCache;

    fn index(dir: &std::path::Path) -> Index {
        let storage: Arc<dyn Storage> = Arc::new(LocalFs::new(dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(16 << 20, budget);
        let mapping = Mapping::from_json(&json!({"properties": {
            "t": {"type": "keyword"},
            "a": {"type": "nested", "properties": {
                "k": {"type": "keyword"},
                "c": {"type": "nested", "properties": {"z": {"type": "keyword"}}}}},
            "p": {"type": "nested", "include_in_parent": true, "properties": {"k": {"type": "keyword"}}}}}))
        .expect("mapping");
        let settings = Settings::parse(&J::Null, "nested-test".into(), 0).expect("settings");
        Index::new("n", settings, mapping, storage, cache).expect("index")
    }

    fn put(index: &Index, id: &str, doc: J) {
        let parsed = index.parse_doc(&doc).expect("parse");
        let source: Arc<[u8]> = Arc::from(doc.to_string().into_bytes());
        index
            .index_doc(id.to_string(), source, parsed, false, None)
            .expect("index");
    }

    /// (path, document rows, rows in the enclosing table, keyword column of the table) of every table.
    fn tables(seg: &Seg, cols: &[(&str, u32)]) -> Vec<(String, Vec<u32>, Option<Vec<u32>>, Vec<String>)> {
        seg.nested
            .iter()
            .map(|t| {
                let col = cols.iter().find(|c| c.0 == t.dir.path).map(|c| c.1).unwrap_or(0);
                let dv = t.seg.dv(col).expect("column");
                let values = (0..t.seg.rows as usize)
                    .map(|r| dv.str(r).unwrap_or("-").to_string())
                    .collect();
                (
                    t.dir.path.clone(),
                    t.dir.root.clone(),
                    t.dir.parent.as_ref().map(|p| p.1.clone()),
                    values,
                )
            })
            .collect()
    }

    /// The one-lock parse of documents with nested objects equals the key-by-key parse (and leaves to it
    /// what it does not take).
    #[test]
    fn known_parse_equals_the_slow_parse() {
        let dir = std::env::temp_dir().join(format!("ryntar-known-nested-{}", std::process::id()));
        let index = index(&dir);
        let mapping = Mapping::from_json(&json!({"properties": {
            "t": {"type": "keyword"},
            "n": {"type": "integer"},
            "o": {"properties": {"q": {"type": "nested", "properties": {"k": {"type": "keyword"}, "d": {"type": "date"}}}}},
            "a": {"type": "nested", "properties": {
                "k": {"type": "keyword"},
                "s": {"type": "text"},
                "c": {"type": "nested", "properties": {"z": {"type": "keyword"}, "i": {"type": "long"}}}}},
            "p": {"type": "nested", "include_in_parent": true, "properties": {"k": {"type": "keyword"}}}}}))
        .expect("mapping");
        *index.mapping.write().expect("mapping") = mapping;
        let docs = [
            json!({"t": "x", "a": [{"k": "b", "c": [{"z": "1"}, {"z": "0", "i": 5}]}, {"k": ["a", "c", "a"]}], "n": 3}),
            json!({"a": {"k": "solo", "s": "some words"}, "t": ["q", "p"]}),
            json!({"a": [null, {"c": null}, {"c": {"z": "y"}}], "o": {"q": [{"k": "v", "d": "2020-01-02"}, {"k": "w"}]}}),
            json!({"o": {"q": {"k": "u"}}, "a": [], "t": null}),
            json!({"a": [{"k": "b", "c": [{"z": "1"}]}], "p": [{"k": "p"}]}),
            json!({"a": [{"k": "b", "zz": 1}]}),
            json!({"a": [1]}),
            json!({"t": "only"}),
        ];
        let mut fast = 0;
        for d in &docs {
            let root = d.as_object().expect("object");
            // (first: the slow parse may map a new field)
            let known = index.parse_known(root).expect("known");
            let slow = format!("{:?}", index.parse_slow(root));
            if let Some(k) = known {
                fast += 1;
                assert_eq!(format!("{:?}", Ok::<_, EsError>(k)), slow, "{d}");
            }
        }
        assert_eq!(fast, 5);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn children_are_the_rows_of_one_parent() {
        let rows = [0, 0, 2, 2, 2, 5];
        assert_eq!(children(&rows, 0), 0..2);
        assert_eq!(children(&rows, 1), 2..2);
        assert_eq!(children(&rows, 2), 2..5);
        assert_eq!(children(&rows, 5), 5..6);
        assert_eq!(children(&rows, 9), 6..6);
        assert_eq!(children(&[], 0), 0..0);
    }

    #[test]
    fn scopes_follow_include_flags() {
        let m = Mapping::from_json(&json!({"properties": {
            "x": {"type": "keyword"},
            "a": {"type": "nested", "include_in_parent": true, "properties": {
                "k": {"type": "keyword"},
                "b": {"type": "nested", "include_in_parent": true, "properties": {
                    "k": {"type": "keyword"},
                    "c": {"type": "nested", "properties": {"k": {"type": "keyword"}}},
                    "d": {"type": "nested", "include_in_root": true, "properties": {"k": {"type": "keyword"}}}}}}}}}))
        .expect("mapping");
        let scope = |path: &str| {
            let f = m.get(path).expect("field");
            (f.nested.clone().unwrap_or_default(), f.also.clone())
        };
        assert_eq!(scope("x"), (String::new(), vec![]));
        assert_eq!(scope("a.k"), ("a".to_string(), vec![String::new()]));
        // held by `a` through `b`, and by the document through `a`
        assert_eq!(
            scope("a.b.k"),
            ("a.b".to_string(), vec![String::new(), "a".to_string()])
        );
        assert_eq!(scope("a.b.c.k"), ("a.b.c".to_string(), vec![]));
        assert_eq!(scope("a.b.d.k"), ("a.b.d".to_string(), vec![String::new()]));
        assert!(m.get("a.b.k").expect("field").in_scope(Some("a")));
        assert!(!m.get("a.b.c.k").expect("field").in_scope(None));
        assert!(!m.get("x").expect("field").in_scope(Some("a")));
        assert_eq!(m.nested_chain("a.b.c.k"), vec!["a", "a.b", "a.b.c"]);
    }

    #[test]
    fn tables_survive_flush_merge_and_reopen() {
        let dir = std::env::temp_dir().join(format!("rdb-nested-{}", crate::util::new_id()));
        let idx = index(&dir);
        let (ak, cz, pk) = {
            let m = idx.mapping();
            (
                m.get("a.k").unwrap().col,
                m.get("a.c.z").unwrap().col,
                m.get("p.k").unwrap().col,
            )
        };
        let cols = [("a", ak), ("a.c", cz), ("p", pk)];
        put(
            &idx,
            "1",
            json!({"t": "one", "a": [{"k": "a0", "c": [{"z": "z0"}, {"z": "z1"}]}, {"k": "a1", "c": {"z": "z2"}}]}),
        );
        put(&idx, "2", json!({"t": "two", "p": [{"k": "p0"}, {"k": "p1"}]}));
        put(
            &idx,
            "3",
            json!({"t": "three", "a": [null, {"k": "a2"}, {"k": "a3", "c": [{"z": "z3"}]}], "p": {"k": "p2"}}),
        );
        idx.refresh().expect("refresh");
        put(&idx, "4", json!({"t": "four", "a": {"k": "a4", "c": [{"z": "z4"}]}}));
        idx.refresh().expect("refresh");
        let segs = idx.shard_segments(0);
        assert_eq!(segs.len(), 2);
        let first = tables(&segs[0].0, &cols);
        assert_eq!(
            first,
            vec![
                (
                    "a".to_string(),
                    vec![0, 0, 2, 2],
                    None,
                    vec!["a0".into(), "a1".into(), "a2".into(), "a3".into()]
                ),
                (
                    "a.c".to_string(),
                    vec![0, 0, 0, 2],
                    Some(vec![0, 0, 1, 3]),
                    vec!["z0".into(), "z1".into(), "z2".into(), "z3".into()]
                ),
                (
                    "p".to_string(),
                    vec![1, 1, 2],
                    None,
                    vec!["p0".into(), "p1".into(), "p2".into()]
                ),
            ]
        );
        // the documents hold no value of a nested field, except what `include_in_parent` copies there
        let root = &segs[0].0;
        assert!((0..3).all(|r| !root.dv(ak).unwrap().has(r)));
        assert_eq!(root.dv(pk).unwrap().str(1), Some("p0"));
        assert_eq!(
            root.file_suffixes().unwrap(),
            [
                "seg", "src", "meta", "ids", "mv4", "vx1", "vx4", "n0seg", "n0src", "n0meta", "n0vx2", "n1seg",
                "n1src", "n1meta", "n1vx3", "n2seg", "n2src", "n2meta", "n2vx4"
            ]
        );
        // the source of an object is the object
        assert_eq!(&*root.nested[1].seg.source(2).unwrap(), br#"{"z":"z2"}"#);
        drop(segs);

        // document 1 goes away: the merge drops its objects and renumbers the rest
        idx.delete_doc_cas("1", None, None).expect("delete");
        idx.refresh().expect("refresh");
        idx.force_merge(1).expect("merge");
        let segs = idx.shard_segments(0);
        assert_eq!(segs.len(), 1);
        let merged = tables(&segs[0].0, &cols);
        assert_eq!(
            merged,
            vec![
                (
                    "a".to_string(),
                    vec![1, 1, 2],
                    None,
                    vec!["a2".into(), "a3".into(), "a4".into()]
                ),
                (
                    "p".to_string(),
                    vec![0, 0, 1],
                    None,
                    vec!["p0".into(), "p1".into(), "p2".into()]
                ),
                (
                    "a.c".to_string(),
                    vec![1, 2],
                    Some(vec![1, 2]),
                    vec!["z3".into(), "z4".into()]
                ),
            ]
        );
        assert_eq!(&*join_rows(&segs[0].0, 2, None).unwrap(), &[1, 2]);
        assert_eq!(&*join_rows(&segs[0].0, 2, Some("a")).unwrap(), &[1, 2]);
        assert!(join_rows(&segs[0].0, 1, Some("a")).is_err());

        // opened again from its files, the segment has the same tables
        let again = idx.open_segment(segs[0].0.id, &segs[0].0.base).expect("open");
        assert_eq!(tables(&again, &cols), merged);
        assert_eq!(&*again.nested[0].seg.source(0).unwrap(), br#"{"k":"a2"}"#);
        drop(again);
        drop(segs);
        drop(idx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn nested_objects_are_limited_per_document() {
        let dir = std::env::temp_dir().join(format!("rdb-nested-{}", crate::util::new_id()));
        let idx = index(&dir);
        if let Ok(mut s) = idx.settings.write() {
            std::sync::Arc::make_mut(&mut s)
                .update(&json!({"index.mapping.nested_objects.limit": 2}))
                .expect("settings");
        }
        assert!(idx.parse_doc(&json!({"a": [{"k": "x"}, {"k": "y", "c": []}]})).is_ok());
        let e = idx
            .parse_doc(&json!({"a": [{"k": "x", "c": [{"z": "1"}]}, {"k": "y"}]}))
            .unwrap_err();
        assert_eq!(e.typ, "document_parsing_exception");
        let e = idx.parse_doc(&json!({"a": [1]})).unwrap_err();
        assert_eq!(e.typ, "document_parsing_exception");
        drop(idx);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
