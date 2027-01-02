//! `_doc_count`: how many documents one document stands for (those of downsampled indices do). The buckets of
//! aggregations count that many; the number of hits and the metrics do not.
use crate::error::{EsError, EsResult, DOC_COL, DOC_LINE};
use crate::index::{Dv, SegState};
use crate::mapping::{FType, Mapping};
use crate::query::{ShardCtx, Q};
use rdb_common::sync::Arc;
use serde_json::Value as J;
use std::cell::Cell;

pub(crate) const FIELD: &str = "_doc_count";

thread_local! {
    /// what the document that is collected on this thread counts for
    static HERE: Cell<u64> = const { Cell::new(1) };
}

/// What the document being collected adds to the count of a bucket.
#[inline]
pub(crate) fn here() -> u64 {
    HERE.with(Cell::get)
}

/// The counts of a segment; `None`: each of its documents is one.
pub(crate) fn of(ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Option<Arc<Dv>>> {
    match ctx.mapping.get(FIELD).filter(|f| matches!(f.ty, FType::Long)) {
        Some(f) => st.seg.dv(f.col).map(Some),
        None => Ok(None),
    }
}

pub(crate) fn is_used(m: &Mapping) -> bool {
    m.get(FIELD).is_some()
}

/// Documents count for one within it, until [`Scope::at`] says more. (A thread that waits may take up the work of
/// another search meanwhile: what was there before comes back.)
pub(crate) struct Scope(u64);

impl Scope {
    pub(crate) fn new() -> Scope {
        Scope(HERE.with(|h| h.replace(1)))
    }

    /// The next document that is collected.
    #[inline]
    pub(crate) fn at(&self, counts: &Option<Arc<Dv>>, row: u32) {
        if let Some(dv) = counts {
            let n = dv.f64(row as usize).filter(|n| *n >= 1.0);
            HERE.with(|h| h.set(n.map_or(1, |n| n as u64)));
        }
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        HERE.with(|h| h.set(self.0));
    }
}

/// The document `row` that a nested one belongs to.
pub(crate) fn above(ctx: &ShardCtx<'_>, st: &SegState, row: u32) -> EsResult<Option<Scope>> {
    if !is_used(ctx.mapping) {
        return Ok(None);
    }
    let scope = Scope::new();
    scope.at(&of(ctx, st)?, row);
    Ok(Some(scope))
}

/// The value of a document: a whole number above 0.
pub(crate) fn read(v: &J) -> EsResult<i64> {
    let fail = |why: EsError| EsError::doc_field(FIELD, FIELD, v, why);
    let one = match v {
        J::Array(a) if a.len() == 1 => &a[0],
        J::Array(a) if a.len() > 1 => {
            let why = EsError::illegal(format!("Arrays are not allowed for field [{FIELD}]."));
            return Err(EsError::doc_field_shown(
                FIELD,
                FIELD,
                v,
                &crate::docpos::preview(&a[1]),
                why,
            ));
        }
        v => v,
    };
    let Some(n) = one.as_f64().filter(|_| one.is_number()) else {
        let mut e = EsError::parsing(format!(
            "Failed to parse object: expecting token of type [VALUE_NUMBER] but found [{}]",
            crate::templates::token(one)
        ));
        e.extra.push(("line".into(), J::from(DOC_LINE)));
        e.extra.push(("col".into(), J::from(DOC_COL)));
        let mut out = fail(e.clone());
        out.inner = Some(Box::new(e));
        return Err(out);
    };
    if n.fract() != 0.0 {
        let n = crate::util_fmt::java_double_string(n);
        return Err(fail(EsError::illegal(format!(
            "{n} cannot be converted to Integer without data loss"
        ))));
    }
    if n > i32::MAX as f64 || n < i32::MIN as f64 {
        return Err(fail(EsError::illegal(format!(
            "Numeric value ({one}) out of range of int ({} - {})",
            i32::MIN,
            i32::MAX
        ))));
    }
    if n < 1.0 {
        return Err(fail(EsError::illegal(format!(
            "Field [{FIELD}] must be a positive integer. Value [{}] is not allowed.",
            n as i64
        ))));
    }
    Ok(n as i64)
}

pub(crate) fn no_values() -> EsError {
    EsError::illegal(format!(
        "Fielddata is not supported on field [{FIELD}] of type [{FIELD}]"
    ))
}

/// Why a query cannot ask for the field.
pub(crate) fn refused(q: &Q) -> Option<EsError> {
    let not = |what: &str| {
        let why = format!("Field [{FIELD}] of type [{FIELD}] does not support {what} queries");
        let cause = EsError::illegal(why.clone());
        EsError::because(
            400,
            "query_shard_exception",
            format!("failed to create query: {why}"),
            cause,
        )
    };
    let only = |what: &str| crate::aggmetric::not_on(what, FIELD, FIELD);
    Some(match q {
        Q::Match { .. } => not("match"),
        Q::MatchPhrase { .. } => not("match_phrase"),
        Q::MatchPhrasePrefix { .. } => not("match_phrase_prefix"),
        Q::BoolPrefix { .. } => not("match_bool_prefix"),
        Q::Range { .. } => not("range"),
        Q::Fuzzy { .. } => only("fuzzy"),
        Q::Exists { .. } => EsError::new(
            400,
            "query_shard_exception",
            format!("Field [{FIELD}] of type [{FIELD}] does not support exists queries"),
        ),
        Q::Prefix { .. } => only("prefix"),
        Q::MultiTerm { name, .. } => only(name),
        _ => EsError::new(
            400,
            "query_shard_exception",
            format!("Field [{FIELD}] of type [{FIELD}] is not searchable"),
        ),
    })
}
