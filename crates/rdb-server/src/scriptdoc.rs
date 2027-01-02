//! The fields of a row of a segment as the painless scripts of aggregations see them (`doc['f']`): the columns of the
//! doc values, not the source of the document.
use crate::error::{EsError, EsResult};
use crate::index::{Dv, GeoPts, MultiCol, MvVals, SegState};
use crate::mapping::FType;
use crate::painless::plan::{self, Plain, Plan};
use crate::painless::{self, DocReads, Name, Program, Row, Time, V};
use crate::query::ShardCtx;
use serde_json::Value as J;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

/// The row the scripts are at.
pub type Cursor = Rc<Cell<u32>>;

/// The fields a script may read in a segment. (Threads share them.)
pub struct SegCols {
    salt: u32,
    /// (in the order of their names, as [`Names`] has them)
    fields: Vec<(Box<str>, Col, Classes)>,
    /// the names in `fields` are all the script can ask for
    all: bool,
}

pub struct SegDoc {
    at: Cursor,
    cols: Arc<SegCols>,
    /// (`lang: expression`: every value is a double, and a field without one is 0)
    plain: bool,
}

/// What `doc['f']` and `field('f')` are.
type Classes = (&'static str, &'static str);

macro_rules! classes {
    ($doc:expr, $field:literal) => {
        ($doc, concat!("org.elasticsearch.script.field.", $field))
    };
}

/// The classes of the values of a field, as its mapper makes them.
fn classes(ty: &FType) -> Classes {
    use painless::{BOOLEANS, DATES, DOUBLES, LONGS, POINTS, STRINGS};
    match ty {
        FType::Integer => classes!(LONGS, "IntegerDocValuesField"),
        FType::Short => classes!(LONGS, "ShortDocValuesField"),
        FType::Byte => classes!(LONGS, "ByteDocValuesField"),
        FType::Double => classes!(DOUBLES, "DoubleDocValuesField"),
        FType::Float => classes!(DOUBLES, "FloatDocValuesField"),
        FType::HalfFloat => classes!(DOUBLES, "HalfFloatDocValuesField"),
        FType::Date { .. } => classes!(DATES, "DateMillisDocValuesField"),
        FType::Boolean => classes!(BOOLEANS, "BooleanDocValuesField"),
        FType::GeoPoint => classes!(POINTS, "GeoPointDocValuesField"),
        FType::Ip => classes!(STRINGS, "IpDocValuesField"),
        FType::Version => (
            "org.elasticsearch.xpack.versionfield.VersionScriptDocValues",
            "org.elasticsearch.xpack.versionfield.VersionStringDocValuesField",
        ),
        FType::Range(_) => classes!(
            "org.elasticsearch.index.fielddata.ScriptDocValues$BytesRefs",
            "BinaryDocValuesField"
        ),
        FType::DenseVector(_) => classes!(
            "org.elasticsearch.index.mapper.vectors.DenseVectorScriptDocValues",
            "vectors.DenseVectorDocValuesField"
        ),
        FType::Keyword { .. } | FType::Text { .. } | FType::SearchAsYouType { .. } | FType::GeoShape => {
            classes!(STRINGS, "KeywordDocValuesField")
        }
        FType::Long => classes!(LONGS, "LongDocValuesField"),
    }
}

/// The type of a runtime field as that of a mapped one.
fn runtime_type(typ: &str) -> FType {
    match typ {
        "long" => FType::Long,
        "double" => FType::Double,
        "boolean" => FType::Boolean,
        "ip" => FType::Ip,
        "geo_point" => FType::GeoPoint,
        "date" => FType::Date { format: String::new() },
        _ => FType::Keyword { ignore_above: None },
    }
}

enum Col {
    Vector(crate::vectors::ScriptVec),
    /// the ranges of a row are one value, in a form of Lucene's that no script reads
    Range(crate::ranges::RangeCols),
    Values(As, Arc<Dv>, Option<Arc<MultiCol>>),
    Geo(GeoPts),
    /// `_index`: one value for all rows
    One(Arc<str>),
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

impl SegCols {
    /// The fields `names` of a segment.
    pub fn bind(names: &Names, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<SegCols> {
        let mut fields = Vec::with_capacity(names.fields.len());
        // (the texts of the parameters may be among them, as many as there are)
        for name in &names.fields {
            crate::util::paced(16);
            let (col, of) = SegCols::col(name, names.own, ctx, st)?;
            fields.push((name.as_str().into(), col, of));
        }
        // (what makes the numbers of `randomScore` others in every shard)
        let index = ctx
            .index
            .name
            .encode_utf16()
            .fold(0u32, |h, c| h.wrapping_mul(31).wrapping_add(c as u32));
        let shard = st.seg.base.split('/').nth(1).and_then(|s| s.parse::<u32>().ok());
        Ok(SegCols {
            salt: index << 10 | shard.unwrap_or(0),
            fields,
            all: !names.others,
        })
    }

    fn find(&self, name: &str) -> Option<usize> {
        self.fields.binary_search_by(|f| (*f.0).cmp(name)).ok()
    }

    fn col(name: &str, own: bool, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<(Col, Classes)> {
        let keyword = FType::Keyword { ignore_above: None };
        let refused = |e| Ok((Col::Refused(e), classes(&keyword)));
        if name == "_index" {
            return Ok((
                Col::One(Arc::from(ctx.index.name.as_str())),
                classes!(painless::STRINGS, "DelegateDocValuesField"),
            ));
        }
        if name == "_id" {
            return refused(crate::search::id_fielddata());
        }
        if let Some(rf) = ctx.runtime_field(name).filter(|_| !own) {
            // (an error of the script that reads it)
            if let Some(e) = crate::runtime::refused(name) {
                return refused(e);
            }
            let ty = runtime_type(&rf.typ);
            let (dv, multi) = rf.column(st, ctx)?;
            return Ok((Col::Values(SegDoc::kind(&ty), dv, Some(multi)), classes(&ty)));
        }
        let Some(f) = ctx.mapping.get(name).filter(|f| !crate::aggs::scripts::is_computed(f)) else {
            return Ok(match name {
                "_seq_no" if st.seg.child.is_none() => (
                    Col::Written(st.seg.clone(), true),
                    classes!(painless::LONGS, "SeqNoDocValuesField"),
                ),
                "_version" if st.seg.child.is_none() => (
                    Col::Written(st.seg.clone(), false),
                    classes!(painless::LONGS, "VersionDocValuesField"),
                ),
                // (a key of a flattened object that no document had yet)
                _ if (name.match_indices('.')).any(|(i, _)| ctx.mapping.flattened.contains(&name[..i])) => {
                    (Col::Values(As::Text, Arc::new(Dv::Missing), None), classes(&keyword))
                }
                _ => (Col::Unmapped, classes(&keyword)),
            });
        };
        if crate::fielddata::enabled(f) {
            let (dv, multi) = crate::fielddata::column(ctx, st, f)?;
            return Ok((Col::Values(As::Text, dv, Some(multi)), classes(&keyword)));
        }
        if !f.ty.is_text() {
            if let Err(e) = crate::fielddata::check_doc_values(ctx.mapping, f) {
                return refused(e);
            }
        }
        let col = match &f.ty {
            t if t.is_text() => return refused(crate::fielddata::disabled(f, ctx)),
            FType::GeoPoint => Col::Geo(GeoPts::open(&st.seg, f.col)?),
            FType::Range(_) => Col::Range(crate::ranges::RangeCols::open(st, f)?),
            FType::DenseVector(spec) => Col::Vector(crate::vectors::ScriptVec::new(f, spec, st)?),
            FType::GeoShape => {
                return refused(EsError::unsupported(format!(
                    "a field of type [{}] in a script",
                    f.type_name()
                )))
            }
            ty => Col::Values(SegDoc::kind(ty), st.seg.dv(f.col)?, st.seg.multi.get(&f.col).cloned()),
        };
        Ok((col, classes(&f.ty)))
    }
}

impl SegDoc {
    /// The fields `names` of a segment.
    pub fn bind(names: &Names, ctx: &ShardCtx<'_>, st: &SegState, at: Cursor, plain: bool) -> EsResult<SegDoc> {
        Ok(SegDoc {
            at,
            cols: Arc::new(SegCols::bind(names, ctx, st)?),
            plain,
        })
    }

    fn kind(ty: &FType) -> As {
        match ty {
            FType::Boolean => As::Bool,
            FType::Date { .. } => As::Date,
            FType::Ip => As::Ip,
            FType::Version => As::Version,
            FType::Keyword { .. } => As::Text,
            _ => As::Number,
        }
    }

    fn text(how: As, s: &str) -> V {
        V::read(match how {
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

impl plan::Known for SegDoc {
    fn field(&self, name: &str) -> Option<u32> {
        let i = self.cols.find(name)?;
        match &self.cols.fields[i].1 {
            Col::Values(As::Text, dv, _) if matches!(dv.whole(), Dv::K { .. } | Dv::Missing) => Some(i as u32),
            Col::Values(As::Number | As::Bool | As::Date, dv, _) if !matches!(dv.whole(), Dv::K { .. }) => {
                Some(i as u32)
            }
            _ => None,
        }
    }

    fn mapped(&self, name: &str) -> Option<bool> {
        self.has(name).ok()
    }

    fn type_of(&self, field: u32) -> Option<plan::Given> {
        use plan::Given;
        let of = self.cols.fields[field as usize].2 .1.rsplit('.').next()?;
        Some(match of {
            "IntegerDocValuesField" => Given::Int,
            "LongDocValuesField" => Given::Long,
            "DoubleDocValuesField" => Given::Double,
            "BooleanDocValuesField" | "KeywordDocValuesField" => Given::Other,
            // (a `byte`, a `short`, a `float`: what is done with them is for the interpreter)
            _ => return None,
        })
    }
}

impl plan::Row for SegDoc {
    #[inline]
    fn first(&self, field: u32) -> Option<Plain<'_>> {
        let r = self.at.get() as usize;
        let Col::Values(how, dv, _) = &self.cols.fields[field as usize].1 else {
            return None;
        };
        let none = if self.plain { Plain::Num(0.0) } else { Plain::Null };
        Some(match &**dv {
            Dv::I { .. } => match (dv.i64(r), how) {
                (None, _) => none,
                (Some(n), _) if self.plain => Plain::Num(n as f64),
                (Some(n), As::Bool) => Plain::Bool(n != 0),
                (Some(n), As::Date) => Plain::Date(n),
                (Some(n), _) => Plain::Long(n),
            },
            Dv::F { .. } => dv.f64(r).map_or(none, Plain::Num),
            Dv::K { .. } => dv.str(r).map_or(none, Plain::Text),
            Dv::Missing => none,
            Dv::Part { .. } => return None,
        })
    }

    fn count(&self, field: u32) -> usize {
        self.len(field)
    }
}

impl Row for SegDoc {
    fn salt(&self) -> u32 {
        self.cols.salt
    }

    fn plain(&self) -> bool {
        self.plain
    }

    fn field(&self, name: &str) -> EsResult<Option<u32>> {
        match self.cols.find(name) {
            Some(i) => match &self.cols.fields[i].1 {
                Col::Unmapped => Ok(None),
                Col::Refused(e) => Err(e.clone()),
                _ => Ok(Some(i as u32)),
            },
            None if self.cols.all => Ok(None),
            None => Err(EsError::unsupported(format!(
                "reading the field [{name}] through [doc] by a name that is neither in the script nor in its parameters"
            ))),
        }
    }

    fn has(&self, name: &str) -> EsResult<bool> {
        match self.cols.find(name) {
            Some(i) => Ok(!matches!(self.cols.fields[i].1, Col::Unmapped)),
            None => self.field(name).map(|f| f.is_some()),
        }
    }

    fn classes(&self, field: u32) -> Classes {
        self.cols.fields[field as usize].2
    }

    fn name(&self, field: u32) -> Option<String> {
        Some(self.cols.fields[field as usize].0.to_string())
    }

    fn usual(&self, name: &str) -> Option<V> {
        let f = plan::Known::field(self, name).filter(|_| !self.plain)?;
        match plan::Row::first(self, f)? {
            Plain::Null => None,
            v => Some(v.value()),
        }
    }

    fn check(&self, field: u32) -> EsResult<()> {
        let (name, col, _) = &self.cols.fields[field as usize];
        match col {
            Col::Range(_) => Err(EsError::unsupported(format!(
                "the values of the range field [{name}] in a script"
            ))),
            _ => Ok(()),
        }
    }

    fn len(&self, field: u32) -> usize {
        let row = self.at.get();
        match &self.cols.fields[field as usize].1 {
            Col::Values(_, dv, multi) => match dv.has(row as usize) {
                true => 1 + multi.as_ref().map_or(0, |m| m.range(row).len()),
                false => self.plain as usize,
            },
            Col::Geo(pts) => pts.len(row),
            Col::One(_) | Col::Written(..) => 1,
            Col::Vector(v) => v.has(row) as usize,
            Col::Range(r) => r.has(row) as usize,
            Col::Unmapped | Col::Refused(_) => 0,
        }
    }

    fn value(&self, field: u32, i: usize) -> V {
        let row = self.at.get();
        let r = row as usize;
        match &self.cols.fields[field as usize].1 {
            Col::Values(how, dv, _) if i == 0 => match dv.whole() {
                Dv::K { .. } => dv.str(r).map(|s| SegDoc::text(*how, s)),
                Dv::I { .. } => dv.i64(r).map(|n| self.of_int(*how, n)),
                Dv::F { .. } => dv.f64(r).map(V::Num),
                Dv::Part { .. } | Dv::Missing => None,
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
            Col::Vector(v) => v
                .values(row)
                .map_or(V::Null, |(v, elem)| painless::vector_value(v, elem)),
            Col::Range(_) => V::Null,
            Col::Geo(pts) => {
                let Some((lat, lon)) = pts.at(row, i) else {
                    return V::Null;
                };
                let (lat, lon) = crate::geo::quantize(lat, lon);
                painless::point_of(lat, lon)
            }
            Col::One(s) => V::read(Rc::from(&**s)),
            Col::Written(seg, seq) => {
                let (version, no) = seg.idt.ver(row);
                V::Int(if *seq { no } else { version } as i64)
            }
            Col::Unmapped | Col::Refused(_) => V::Null,
        }
    }
}

/// A document that is given by its source, or by the values another node sent: a row without a segment.
pub struct Record {
    fields: Vec<(String, Vec<V>, Classes)>,
    /// (that cannot be read, and why)
    refused: Vec<(String, EsError)>,
    /// the names there may be, where not every one is known to be asked for or not
    asked: Option<Arc<[String]>>,
}

impl Record {
    /// Values as they are; `asked`: another name is one that nothing is known of.
    pub fn of(fields: Vec<(String, Vec<V>)>, asked: Arc<[String]>) -> Record {
        let long = classes(&FType::Long);
        let of = |v: &V| match v {
            V::Num(_) => classes(&FType::Double),
            V::Bool(_) => classes(&FType::Boolean),
            V::Str(_) => classes(&FType::Keyword { ignore_above: None }),
            _ => long,
        };
        let fields = fields.into_iter().map(|(name, l)| {
            let c = l.first().map_or(long, of);
            (name, l, c)
        });
        Record {
            fields: fields.collect(),
            refused: Vec::new(),
            asked: Some(asked),
        }
    }

    /// The fields `names` of a document of an index; `new`: one that is being written, where a word that is there twice is
    /// two values yet.
    pub fn read(
        names: &Names,
        source: &J,
        mapping: &crate::mapping::Mapping,
        analyzers: &crate::analysis::Registry,
        index: &str,
        new: bool,
    ) -> Record {
        let mut out = Record {
            fields: Vec::new(),
            refused: Vec::new(),
            asked: names.others.then(|| names.fields.clone().into()),
        };
        for name in &names.fields {
            if name == "_index" {
                let of = classes!(painless::STRINGS, "DelegateDocValuesField");
                out.fields.push((name.clone(), vec![V::str(index)], of));
            }
            let Some(f) = mapping.get(name) else {
                // (a key of a flattened object that no document had yet)
                let mut above = name.match_indices('.').map(|(i, _)| &name[..i]);
                if above.any(|p| mapping.flattened.contains(p)) {
                    let of = classes(&FType::Keyword { ignore_above: None });
                    let mut found = Vec::new();
                    crate::hitfields::source_values(source, name, &mut found);
                    let l = found.into_iter().map(|v| V::str(crate::mustache::text_of(v)));
                    out.fields.push((name.clone(), l.collect(), of));
                }
                continue;
            };
            if f.ty.is_text() {
                let e = crate::fielddata::disabled_in(&f.path, index);
                out.refused.push((name.clone(), e));
                continue;
            }
            let mut l = match Record::values_of(f, source, mapping, analyzers, index, new) {
                Ok(l) => l,
                Err(e) => {
                    out.refused.push((name.clone(), e));
                    continue;
                }
            };
            if !matches!(f.ty, FType::GeoPoint) {
                l.sort_by(|a, b| painless::natural(a, b).unwrap_or(std::cmp::Ordering::Equal));
            }
            if !new && matches!(f.ty, FType::Keyword { .. } | FType::Ip | FType::Version) {
                l.dedup_by(|a, b| painless::natural(a, b).is_ok_and(|o| o.is_eq()));
            }
            out.fields.push((name.clone(), l, classes(&f.ty)));
        }
        out
    }

    fn values_of(
        f: &crate::mapping::FieldDef,
        source: &J,
        mapping: &crate::mapping::Mapping,
        analyzers: &crate::analysis::Registry,
        index: &str,
        new: bool,
    ) -> EsResult<Vec<V>> {
        // (what is in a nested object is not of the document)
        if !f.in_scope(None) {
            return Ok(Vec::new());
        }
        if let Some(c) = &f.constant {
            return Ok(vec![V::str(c.as_str())]);
        }
        if let Some(def) = crate::fieldscript::of(f) {
            let made = crate::fieldscript::run(f, def, source, mapping, analyzers, index, new)?;
            let one = |v: &J| match &f.ty {
                FType::Date { .. } => v.as_i64().map(|ms| V::time(Time::of_millis(ms))),
                _ => Record::value_of(f, v),
            };
            return Ok(made.iter().filter_map(one).collect());
        }
        let mut found = Vec::new();
        // (a key of a flattened object has the path of the object)
        let paths = match f.hidden {
            true => vec![f.path.as_str()],
            false => crate::present::paths(mapping, f),
        };
        for path in paths {
            match &f.null_value {
                Some(null) if matches!(f.ty, FType::GeoPoint) => {
                    crate::hitfields::source_holders_or(source, path, null, &mut found)
                }
                _ if matches!(f.ty, FType::GeoPoint) => crate::hitfields::source_holders(source, path, &mut found),
                Some(null) => crate::hitfields::source_values_or(source, path, null, &mut found),
                None => crate::hitfields::source_values(source, path, &mut found),
            }
        }
        if matches!(f.ty, FType::GeoPoint) {
            let points = found.into_iter().flat_map(|v| crate::present::points_of(f, v));
            let mut points: Vec<_> = points.collect();
            points.sort_by_key(|p| crate::geo::doc_value(p.0, p.1));
            return Ok(points
                .into_iter()
                .map(|(lat, lon)| crate::geo::quantize(lat, lon))
                .map(|(lat, lon)| painless::point_of(lat, lon))
                .collect());
        }
        if matches!(f.ty, FType::Range(_)) {
            // (all of them are one value, in a form no script reads)
            return Ok(found.first().map(|_| V::Null).into_iter().collect());
        }
        if let Some(name) = &f.token_count {
            let analyzer = analyzers.get(name)?;
            let counts = found
                .into_iter()
                .filter_map(|v| crate::present::tokens_of(f, &analyzer, v));
            return Ok(counts.map(V::Int).collect());
        }
        // (as the index takes them)
        crate::hitfields::empty_strings_as_null(f, &mut found);
        if f.ignore_malformed {
            found.retain(|v| !crate::present::passed_over(f, v));
        }
        Ok(found.into_iter().filter_map(|v| Record::value_of(f, v)).collect())
    }

    /// A value of a document as its field has it.
    fn value_of(f: &crate::mapping::FieldDef, v: &J) -> Option<V> {
        let number = || match v {
            J::Number(n) => n.as_f64(),
            J::String(s) => s.trim().parse::<f64>().ok(),
            _ => None,
        };
        let text = || match v {
            J::String(s) => Some(s.clone()),
            J::Number(_) | J::Bool(_) => Some(crate::mustache::text_of(v)),
            _ => None,
        };
        Some(match &f.ty {
            FType::Long | FType::Integer | FType::Short | FType::Byte => {
                let whole = v.as_i64().or_else(|| v.as_str()?.trim().parse().ok());
                let n = whole.or_else(|| number().map(|x| x as i64))?;
                let (least, most) = match &f.ty {
                    FType::Byte => (i8::MIN as i64, i8::MAX as i64),
                    FType::Short => (i16::MIN as i64, i16::MAX as i64),
                    FType::Integer => (i32::MIN as i64, i32::MAX as i64),
                    _ => (i64::MIN, i64::MAX),
                };
                V::Int(Some(n).filter(|n| (least..=most).contains(n))?)
            }
            FType::Double if f.scaling.is_some() => V::Num(crate::present::value(f, v, None, true)?.as_f64()?),
            FType::Double => V::Num(number()?),
            FType::Float => V::Num(number()? as f32 as f64),
            FType::HalfFloat => V::Num(crate::query::half(number()?)),
            FType::Boolean => V::Bool(match v {
                J::Bool(b) => *b,
                J::String(s) if s == "true" => true,
                J::String(s) if s == "false" || s.is_empty() => false,
                _ => return None,
            }),
            FType::Date { format } => {
                let s = text()?;
                V::time(Time::of_millis(crate::datemath::parse_date(
                    &s,
                    format,
                    &crate::tz::Zone::UTC,
                )?))
            }
            FType::GeoPoint => {
                let (lat, lon) = crate::geo::parse_point(v)?;
                let (lat, lon) = crate::geo::quantize(lat, lon);
                painless::point_of(lat, lon)
            }
            FType::Ip => V::str(crate::ip::format(&crate::ip::parse(&text()?)?)),
            FType::Version | FType::Text { .. } | FType::SearchAsYouType { .. } => V::str(text()?),
            FType::Keyword { .. } => {
                let s = text()?;
                if crate::present::too_long(f, &s) {
                    return None;
                }
                V::str(&*f.normalize(&s))
            }
            FType::GeoShape | FType::Range(_) | FType::DenseVector(_) => return None,
        })
    }
}

impl Row for Record {
    fn field(&self, name: &str) -> EsResult<Option<u32>> {
        if let Some((_, e)) = self.refused.iter().find(|f| f.0 == name) {
            return Err(e.clone());
        }
        let at = self.fields.iter().position(|f| f.0 == name);
        match (&self.asked, at) {
            (Some(asked), None) if !asked.iter().any(|f| f == name) => Err(painless::unseen(name)),
            _ => Ok(at.map(|i| i as u32)),
        }
    }

    fn has(&self, name: &str) -> EsResult<bool> {
        Ok(self.refused.iter().any(|f| f.0 == name) || self.field(name)?.is_some())
    }

    fn len(&self, field: u32) -> usize {
        self.fields[field as usize].1.len()
    }

    fn value(&self, field: u32, i: usize) -> V {
        self.fields[field as usize].1.get(i).cloned().unwrap_or(V::Null)
    }

    fn classes(&self, field: u32) -> Classes {
        self.fields[field as usize].2
    }

    fn name(&self, field: u32) -> Option<String> {
        Some(self.fields[field as usize].0.clone())
    }
}

/// A script over the rows of a segment, with the variables it has there.
pub struct Bound {
    prog: Rc<Program>,
    /// (a script may ask for it by [`field`](crate::painless) alone)
    doc: V,
    vars: Vec<(Name, V)>,
    room: painless::Room,
    /// the shorter way, once it was looked for
    plan: Option<Option<Plan>>,
    row: SegDoc,
    at: Cursor,
    score: Option<Name>,
    /// the parameters, when the script reads the document through them (`params._source`)
    source: Option<V>,
    seg: Arc<crate::index::Seg>,
    /// (tests: it is in [`was_planned`])
    #[cfg(test)]
    told: Cell<bool>,
}

/// (tests: every script by the interpreter alone; the scripts of which a row had an answer of a plan)
#[cfg(test)]
pub static NO_PLANS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
static PLANNED: rdb_common::sync::Mutex<Vec<String>> = rdb_common::sync::Mutex::new(Vec::new());

/// Whether a row of the script `source` had an answer of a plan since this was asked last.
#[cfg(test)]
pub fn was_planned(source: &str) -> bool {
    let mut all = PLANNED.lock().unwrap();
    let n = all.len();
    all.retain(|s| s != source);
    all.len() < n
}

impl Bound {
    /// `plain`: see [`SegDoc`].
    pub fn new(
        prog: Rc<Program>,
        params: V,
        names: &Names,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        plain: bool,
    ) -> EsResult<Bound> {
        let cols = Arc::new(SegCols::bind(names, ctx, st)?);
        Bound::over(prog, params, cols, st.seg.clone(), plain)
    }

    /// The same with the fields of a segment that are there already.
    pub fn over(
        prog: Rc<Program>,
        params: V,
        cols: Arc<SegCols>,
        seg: Arc<crate::index::Seg>,
        plain: bool,
    ) -> EsResult<Bound> {
        let at = Rc::new(Cell::new(0));
        let doc = SegDoc {
            at: at.clone(),
            cols: cols.clone(),
            plain,
        };
        let row = SegDoc {
            at: at.clone(),
            cols,
            plain,
        };
        let mut out = Bound {
            // (a filter has only its own parameters)
            source: (prog.source().contains("_source") && prog.context().name != "filter").then(|| params.clone()),
            score: prog.name("_score"),
            prog,
            doc: V::doc(doc),
            vars: Vec::new(),
            room: Vec::new(),
            plan: None,
            row,
            at,
            seg,
            #[cfg(test)]
            told: Default::default(),
        };
        out.also_in(&params)?;
        out.set(out.prog.name("params"), params);
        out.set(out.prog.name("doc"), out.doc.clone());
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
            None => {
                self.vars.push((name, v));
                self.plan = None;
            }
        }
    }

    /// The parameters for the runs that follow.
    pub fn set_params(&mut self, params: V) -> EsResult<()> {
        let name = self.prog.name("params");
        let same = |v: &V| matches!((v, &params), (V::Map(a), V::Map(b)) if a.ptr() == b.ptr());
        if self.vars.iter().any(|v| Some(v.0) == name && same(&v.1)) {
            return Ok(());
        }
        if let Some(source) = &mut self.source {
            *source = params.clone();
        }
        self.also_in(&params)?;
        self.set(name, params);
        // (the values in them are part of it)
        self.plan = None;
        Ok(())
    }

    /// Gives the parameters of a script that reads the documents through them what it reads there.
    fn also_in(&self, params: &V) -> EsResult<()> {
        if let (true, V::Map(m)) = (in_params(&self.prog), params) {
            let mut m = m.inside()?;
            m.insert("doc", self.doc.clone());
            m.insert("_doc", self.doc.clone());
            // (of the fields the mapping stores: there are none)
            m.insert("_fields", V::from_json(&J::Object(Default::default())));
        }
        Ok(())
    }

    /// What the script gives at the row it is at, where that needs no more than a [`Plan`].
    #[inline]
    pub fn plain(&mut self) -> Option<Plain<'_>> {
        #[cfg(test)]
        if NO_PLANS.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        if self.plan.is_none() {
            self.plan = Some(self.planned());
        }
        let v = self.plan.as_ref()?.as_ref()?.run(&self.row, &self.vars);
        #[cfg(test)]
        self.tell(v.is_some());
        v
    }

    #[cfg(test)]
    fn tell(&self, planned: bool) {
        if planned && !self.told.replace(true) {
            PLANNED.lock().unwrap().push(self.prog.source().to_string());
        }
    }

    /// Runs the script at the first of `rows`, as many as have a short way together ([`Plan::add_all`]), and gives how many.
    #[inline]
    pub fn many(&mut self, rows: &[u32]) -> usize {
        match self.plan {
            None | Some(Some(Plan::Add(..))) => self.many_added(rows),
            _ => 0,
        }
    }

    fn many_added(&mut self, rows: &[u32]) -> usize {
        #[cfg(test)]
        if NO_PLANS.load(std::sync::atomic::Ordering::Relaxed) {
            return 0;
        }
        if self.source.is_some() || self.score.is_some() {
            return 0;
        }
        if self.plan.is_none() {
            self.plan = Some(self.planned());
        }
        let Some(Some(plan)) = &self.plan else { return 0 };
        let n = plan.add_all(&self.row, &self.vars, rows, |r| self.at.set(r));
        #[cfg(test)]
        self.tell(n > 0);
        n
    }

    /// (once for many rows, and apart from them)
    #[cold]
    #[inline(never)]
    fn planned(&self) -> Option<Plan> {
        if self.source.is_some() || in_params(&self.prog) {
            return None;
        }
        let params = self.prog.name("params");
        let params = self.vars.iter().find(|v| Some(v.0) == params);
        Plan::of(&self.prog, params.map_or(&V::Null, |v| &v.1), &self.vars, &self.row)
    }

    /// Goes to a row.
    pub fn go(&mut self, row: u32, score: f32) -> EsResult<()> {
        self.at.set(row);
        self.set(self.score, V::Num(score as f64));
        match &self.source {
            Some(params) => self.read_source(row, params),
            None => Ok(()),
        }
    }

    #[inline(never)]
    fn read_source(&self, row: u32, params: &V) -> EsResult<()> {
        let V::Map(params) = params else { return Ok(()) };
        let mut src: J = crate::util::read_back(&self.seg.seen(row)?, "the source of a document")?;
        crate::semantic::show(&mut src, false);
        params.inside()?.insert("_source", V::from_json(&src));
        Ok(())
    }

    /// Runs the script there. (The caller guards it: [`Program::step`].)
    pub fn step(&mut self) -> EsResult<V> {
        if let Some(v) = self.plain() {
            return Ok(v.value());
        }
        self.prog.step(&self.vars, &self.doc, &mut self.room, None)
    }

    /// The same of a script that gives its values with `emit`.
    pub fn emitted(&mut self) -> EsResult<Vec<V>> {
        let V::List(l) = V::list(Vec::new()) else {
            return Ok(Vec::new());
        };
        self.prog.step(&self.vars, &self.doc, &mut self.room, Some(l.clone()))?;
        l.taken()
    }
}

/// Whether a script may read the documents through its parameters.
fn in_params(prog: &Program) -> bool {
    let has = |s: &str| prog.source().contains(s);
    // (a text in the script may name the key, in either quotes)
    let named = || prog.doc_reads().texts.iter().any(|t| t == "doc") || has("'doc'") || has("\"doc\"");
    has("params") && (has("_doc") || has("_fields") || has("params.doc") || named()) && prog.context().name != "filter"
}

/// The names of fields a script may ask `doc` for.
#[derive(Clone, Debug, Default)]
pub struct Names {
    /// (sorted, each of them once)
    pub fields: Vec<String>,
    /// some name is made while the script runs: it is one of the texts of the script or its parameters, or refused
    pub others: bool,
    /// only of the fields of the index, see [`painless::OWN`]
    pub own: bool,
}

impl Names {
    /// Those of a script. (`params._doc` is `doc` by another name.)
    pub fn of_program(prog: &Program, params: &[&J]) -> Names {
        let mut reads = prog.doc_reads();
        reads.others |= in_params(prog);
        Names::of(reads, params)
    }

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
            own: false,
        }
    }
}
