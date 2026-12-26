//! The fields of a row of a segment as the painless scripts of aggregations see them (`doc['f']`): the columns of the
//! doc values, not the source of the document.
use crate::error::{EsError, EsResult};
use crate::index::{Dv, GeoPts, MultiCol, MvVals, SegState};
use crate::mapping::FType;
use crate::painless::{DocReads, Name, Order, Program, Row, Table, Time, V};
use crate::query::ShardCtx;
use serde_json::Value as J;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

/// The row the scripts are at.
pub type Cursor = Rc<Cell<u32>>;

pub struct SegDoc {
    at: Cursor,
    fields: Vec<(Box<str>, Col)>,
    /// the names in `fields` are all the script can ask for
    all: bool,
    /// (`lang: expression`: every value is a double, and a field without one is 0)
    plain: bool,
}

enum Col {
    Values(As, Arc<Dv>, Option<Arc<MultiCol>>),
    Geo(GeoPts),
    /// `_index`: one value for all rows
    One(Rc<str>),
    Unmapped,
    /// `_seq_no` (`true`) or `_version`
    Written(Arc<crate::index::Seg>, bool),
    /// the values of the field cannot be read
    Refused(EsError),
}

/// What the values of a column are to a script.
#[derive(Clone, Copy, PartialEq)]
enum As {
    Number,
    Bool,
    Date,
    Text,
    Ip,
    Version,
}

impl SegDoc {
    /// The fields `names` of a segment.
    pub fn bind(names: &Names, ctx: &ShardCtx<'_>, st: &SegState, at: Cursor, plain: bool) -> EsResult<SegDoc> {
        let mut fields = Vec::with_capacity(names.fields.len());
        for name in &names.fields {
            fields.push((name.as_str().into(), SegDoc::col(name, ctx, st)?));
        }
        Ok(SegDoc {
            at,
            fields,
            all: !names.others,
            plain,
        })
    }

    fn col(name: &str, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Col> {
        if name == "_index" {
            return Ok(Col::One(Rc::from(ctx.index.name.as_str())));
        }
        if name == "_id" {
            return Ok(Col::Refused(crate::search::id_fielddata()));
        }
        if let Some(rf) = ctx.runtime_field(name) {
            let how = match rf.typ.as_str() {
                "keyword" => As::Text,
                "date" => As::Date,
                "boolean" => As::Bool,
                _ => As::Number,
            };
            let (dv, multi) = rf.column(st, ctx)?;
            return Ok(Col::Values(how, dv, Some(multi)));
        }
        let Some(f) = ctx.mapping.get(name).filter(|f| !crate::aggs::scripts::is_computed(f)) else {
            return Ok(match name {
                "_seq_no" | "_version" if st.seg.child.is_none() => Col::Written(st.seg.clone(), name == "_seq_no"),
                _ => Col::Unmapped,
            });
        };
        if crate::fielddata::enabled(f) {
            let (dv, multi) = crate::fielddata::column(ctx, st, f)?;
            return Ok(Col::Values(As::Text, dv, Some(multi)));
        }
        let how = match &f.ty {
            t if t.is_text() => return Ok(Col::Refused(crate::fielddata::disabled(f, ctx))),
            FType::GeoPoint => return Ok(Col::Geo(GeoPts::open(&st.seg, f.col)?)),
            FType::Range(_) => return Ok(Col::Refused(crate::ranges::no_script_values(&f.path))),
            FType::GeoShape | FType::DenseVector(_) => {
                return Ok(Col::Refused(EsError::unsupported(format!(
                    "a field of type [{}] in the script of an aggregation",
                    f.type_name()
                ))))
            }
            FType::Boolean => As::Bool,
            FType::Date { .. } => As::Date,
            FType::Ip => {
                crate::ip::check_doc_values(f)?;
                As::Ip
            }
            FType::Version => As::Version,
            FType::Keyword { .. } => As::Text,
            _ => As::Number,
        };
        Ok(Col::Values(how, st.seg.dv(f.col)?, st.seg.multi.get(&f.col).cloned()))
    }

    fn text(how: As, s: &str) -> V {
        V::Str(match how {
            As::Ip => Rc::from(crate::ip::key_text(s)),
            As::Version => Rc::from(crate::version::text(s)),
            _ => Rc::from(s),
        })
    }

    fn of_int(&self, how: As, n: i64) -> V {
        match how {
            _ if self.plain => V::Num(n as f64),
            As::Bool => V::Bool(n != 0),
            As::Date => V::time(Time::of_millis(n)),
            _ => V::Int(n),
        }
    }
}

impl Row for SegDoc {
    fn plain(&self) -> bool {
        self.plain
    }

    fn field(&self, name: &str) -> EsResult<Option<u32>> {
        match self.fields.iter().position(|(n, _)| **n == *name) {
            Some(i) => match &self.fields[i].1 {
                Col::Unmapped => Ok(None),
                Col::Refused(e) => Err(e.clone()),
                _ => Ok(Some(i as u32)),
            },
            None if self.all => Ok(None),
            None => Err(EsError::unsupported(format!(
                "reading the field [{name}] through [doc] by a name that is neither in the script nor in its parameters"
            ))),
        }
    }

    fn has(&self, name: &str) -> EsResult<bool> {
        match self.fields.iter().find(|(n, _)| **n == *name) {
            Some((_, c)) => Ok(!matches!(c, Col::Unmapped)),
            None => self.field(name).map(|f| f.is_some()),
        }
    }

    fn len(&self, field: u32) -> usize {
        let row = self.at.get();
        match &self.fields[field as usize].1 {
            Col::Values(_, dv, multi) => match dv.has(row as usize) {
                true => 1 + multi.as_ref().map_or(0, |m| m.range(row).len()),
                false => self.plain as usize,
            },
            Col::Geo(pts) => {
                let mut n = 0;
                pts.each(row, |_, _| n += 1);
                n
            }
            Col::One(_) | Col::Written(..) => 1,
            Col::Unmapped | Col::Refused(_) => 0,
        }
    }

    fn value(&self, field: u32, i: usize) -> V {
        let row = self.at.get();
        let r = row as usize;
        match &self.fields[field as usize].1 {
            Col::Values(how, dv, _) if i == 0 => match &**dv {
                Dv::K { .. } => dv.str(r).map(|s| SegDoc::text(*how, s)),
                Dv::I { .. } => dv.i64(r).map(|n| self.of_int(*how, n)),
                Dv::F { .. } => dv.f64(r).map(V::Num),
                Dv::Missing => None,
            }
            .unwrap_or(if self.plain { V::Num(0.0) } else { V::Null }),
            Col::Values(how, dv, multi) => {
                let Some(m) = multi else { return V::Null };
                let at = m.range(row).start + i - 1;
                match (m.vals(), &**dv) {
                    (MvVals::K(c), Dv::K { dict, .. }) => {
                        dict.get(c.get(at) as usize).map_or(V::Null, |s| SegDoc::text(*how, s))
                    }
                    (MvVals::I(v), _) => self.of_int(*how, v.get(at)),
                    (MvVals::F(v), _) => V::Num(v.get(at)),
                    _ => V::Null,
                }
            }
            Col::Geo(pts) => {
                let mut all = Vec::new();
                pts.each(row, |lat, lon| all.push(crate::geo::quantize(lat, lon)));
                let Some((lat, lon)) = all.get(i) else { return V::Null };
                // (sorted: by that it prints as a point)
                let mut p = Table::new(Order::Sorted);
                p.insert("lat", V::Num(*lat));
                p.insert("lon", V::Num(*lon));
                V::map(p)
            }
            Col::One(s) => V::Str(s.clone()),
            Col::Written(seg, seq) => {
                let (version, no) = seg.idt.ver(row);
                V::Int(if *seq { no } else { version } as i64)
            }
            Col::Unmapped | Col::Refused(_) => V::Null,
        }
    }
}

/// A script over the rows of a segment, with the variables it has there.
pub struct Bound {
    prog: Rc<Program>,
    vars: Vec<(Name, V)>,
    room: Vec<(Name, V)>,
    at: Cursor,
    score: Option<Name>,
    /// the parameters, when the script reads the document through them (`params._source`)
    source: Option<V>,
    seg: Arc<crate::index::Seg>,
}

impl Bound {
    /// `text`: the source of the script, `plain`: see [`SegDoc`].
    pub fn new(
        (prog, text): (Rc<Program>, &str),
        params: V,
        names: &Names,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        plain: bool,
    ) -> EsResult<Bound> {
        prog.resolved(&["params", "state", "_value", "_score", "ctx"])?;
        let at = Rc::new(Cell::new(0));
        let doc = SegDoc::bind(names, ctx, st, at.clone(), plain)?;
        let mut out = Bound {
            source: text.contains("_source").then(|| params.clone()),
            score: prog.name("_score"),
            prog,
            vars: Vec::new(),
            room: Vec::new(),
            at,
            seg: st.seg.clone(),
        };
        out.set(out.prog.name("params"), params);
        out.set(out.prog.name("doc"), V::doc(doc));
        out.set(out.score, V::Num(0.0));
        Ok(out)
    }

    pub fn cursor(&self) -> Cursor {
        self.at.clone()
    }

    pub fn name(&self, name: &str) -> Option<Name> {
        self.prog.name(name)
    }

    pub fn wants_score(&self) -> bool {
        self.score.is_some()
    }

    /// A variable for the runs that follow (`None`: the script has none of that name).
    pub fn set(&mut self, name: Option<Name>, v: V) {
        let Some(name) = name else { return };
        match self.vars.iter_mut().find(|x| x.0 == name) {
            Some(slot) => slot.1 = v,
            None => self.vars.push((name, v)),
        }
    }

    /// The parameters for the runs that follow.
    pub fn set_params(&mut self, params: V) {
        if let Some(source) = &mut self.source {
            *source = params.clone();
        }
        self.set(self.prog.name("params"), params);
    }

    /// Goes to a row.
    pub fn go(&mut self, row: u32, score: f32) -> EsResult<()> {
        self.at.set(row);
        self.set(self.score, V::Num(score as f64));
        if let Some(V::Map(params)) = &self.source {
            let src: J = crate::jsonin::from_slice(&self.seg.source(row)?).unwrap_or(J::Null);
            params.borrow_mut().insert("_source", V::from_json(&src));
        }
        Ok(())
    }

    /// Runs the script there. (The caller guards it: [`Program::step`].)
    pub fn step(&mut self) -> EsResult<V> {
        self.prog
            .step(&self.vars, &mut self.room)
            .map_err(|e| match e.typ.as_str() {
                // (a field that cannot be read: an exception inside the script)
                "illegal_argument_exception" if !e.reason.starts_with("not supported by") => {
                    EsError::new(400, "script_exception", format!("runtime error: {}", e.reason))
                }
                _ => e,
            })
    }
}

/// The names of fields a script may ask `doc` for.
#[derive(Clone, Debug, Default)]
pub struct Names {
    pub fields: Vec<String>,
    /// some name is made while the script runs: it is one of the texts of the script or its parameters, or refused
    pub others: bool,
}

impl Names {
    pub fn of(reads: DocReads, params: &[&J]) -> Names {
        let mut fields = reads.fields;
        if reads.others {
            fields.extend(reads.texts);
            let mut next = params.to_vec();
            while let Some(v) = next.pop() {
                match v {
                    J::String(s) => fields.push(s.clone()),
                    J::Array(a) => next.extend(a),
                    J::Object(o) => {
                        fields.extend(o.keys().cloned());
                        next.extend(o.values());
                    }
                    _ => {}
                }
            }
        }
        fields.sort_unstable();
        fields.dedup();
        Names {
            fields,
            others: reads.others,
        }
    }
}

/// A script error as Elasticsearch prints it, but for the place in the script: with the script and the Java exception
/// behind it.
pub fn explained(e: EsError, source: &str, lang: &str) -> EsError {
    let shown = |what: &str| -> Option<String> { e.reason.strip_prefix(what).map(str::to_string) };
    let (what, reason) = match (shown("runtime error: "), shown("compile error: ")) {
        // (what the aggregation says of a value, and one that is explained)
        _ if e.typ != "script_exception" || !e.extra.is_empty() => return e,
        (Some(r), _) => ("runtime error", r),
        (_, Some(r)) => ("compile error", r),
        _ => return e,
    };
    let has = |s: &str| reason.contains(s);
    let cause = match () {
        _ if has("A document doesn't have a value for a field!") => "illegal_state_exception",
        _ if reason == "/ by zero" || reason == "long overflow" => "arithmetic_exception",
        _ if has("null value") || has("\" is null") => "null_pointer_exception",
        _ if has("out of bounds") || has("at position [") || has("fromIndex") || has("toIndex") => {
            "index_out_of_bounds_exception"
        }
        _ if has("annot cast") || has("annot apply") || has("cannot compare") => "class_cast_exception",
        _ if has("Unknown time-zone") || has("Unsupported unit") => "zone_rules_exception",
        _ if has("could not be parsed at") => "date_time_parse_exception",
        _ if has("aliases is required; received [") => "invalid_argument_exception",
        _ if has("Cannot compute [") => "ql_illegal_argument_exception",
        _ => "illegal_argument_exception",
    };
    let mut out = EsError::new(400, "script_exception", what);
    out.extra = vec![
        ("script_stack".into(), serde_json::json!([])),
        ("script".into(), J::String(source.to_string())),
        ("lang".into(), J::String(lang.to_string())),
        ("caused_by".into(), serde_json::json!({"type": cause, "reason": reason})),
    ];
    out
}
