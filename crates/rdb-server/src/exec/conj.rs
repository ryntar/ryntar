//! `bool` (plan task 3.3): required clauses (filter + must), prohibited (must_not), optional (should with
//! `minimum_should_match`).
//!
//! Required clauses are ordered by `est.rows`; the smallest (the lead) is materialized (inside the caller's
//! window or set). Each following clause either tests the rows found so far one by one through its verifier,
//! when `acc.len() * 8 < est` (fewer rows to test than its matches), or gives its matches inside the rows found
//! so far (`bitmap(Within::Set(&acc))`). Prohibited clauses are verified or subtracted the same way. Optional
//! clauses are a pure filter here (scores are stage 6): the rows of `acc` matched by at least
//! `minimum_should_match` of them. Deleted rows are not subtracted (see the clause contract in `clause.rs`;
//! `exec::live_matches` subtracts them last).
//!
//! Matching semantics are those of `ShardCtx::eval_bool`, including its rules for `minimum_should_match`: with
//! no required clause at least one optional clause must match; a minimum above the number of optional clauses
//! matches nothing. One legacy quirk is not reproduced natively: a `range` filter over a floating point field may
//! be evaluated by the legacy code with all four bounds compared (`gt` and `gte` both applied) and malformed
//! bounds ignored, depending on how many rows the other filters left; a `bool` holding such a filter (two lower
//! or two upper bounds, or a bound that is not a number) is compiled as a whole to the legacy clause.

use super::clause::{compile, universe, Clause, Est, KeyTest, Verifier, Within};
use super::leaf_basic::MatchNone;
use crate::error::EsResult;
use crate::index::SegState;
use crate::query::{num_value, ShardCtx, Q};
use roaring::RoaringBitmap;
use serde_json::Value as J;

/// Whether `q` is a `range` filter over a floating point field that the legacy `bool` may evaluate by its
/// shortcut with a result different from the general path.
pub(crate) fn float_range_quirk(ctx: &ShardCtx, q: &Q) -> bool {
    let Q::Range {
        field,
        gt,
        gte,
        lt,
        lte,
        ..
    } = q
    else {
        return false;
    };
    if !ctx.mapping.get(field).is_some_and(|f| f.ty.is_float()) {
        return false;
    }
    let bad = |v: &Option<J>| v.as_ref().is_some_and(|v| num_value(v).is_none());
    (gt.is_some() && gte.is_some()) || (lt.is_some() && lte.is_some()) || [gt, gte, lt, lte].into_iter().any(bad)
}

fn is_float_range(ctx: &ShardCtx, q: &Q) -> bool {
    matches!(q, Q::Range { field, .. } if ctx.mapping.get(field).is_some_and(|f| f.ty.is_float()))
}

/// Compiles a `bool` (`Ok(None)`: it must be evaluated by the legacy code, see the module documentation).
/// Clauses are compiled in the order the legacy code evaluates them, so that the first error is the same.
#[allow(clippy::too_many_arguments)]
pub(crate) fn compile_bool(
    ctx: &ShardCtx,
    st: &SegState,
    must: &[Q],
    filter: &[Q],
    should: &[Q],
    must_not: &[Q],
    msm: Option<&J>,
    boost: f32,
    need: bool,
) -> EsResult<Option<Box<dyn Clause>>> {
    if filter.iter().any(|q| float_range_quirk(ctx, q)) {
        return Ok(None);
    }
    let rows = st.seg.rows;
    let mut req: Vec<Box<dyn Clause>> = Vec::with_capacity(must.len() + filter.len());
    for q in filter.iter().filter(|q| !is_float_range(ctx, q)) {
        req.push(compile(ctx, q, st, false)?);
    }
    for q in filter.iter().filter(|q| is_float_range(ctx, q)) {
        req.push(compile(ctx, q, st, false)?);
    }
    let mut must_scores: Vec<Option<f32>> = Vec::with_capacity(must.len());
    for q in must {
        let c = compile(ctx, q, st, true)?;
        must_scores.push(c.const_score());
        req.push(c);
    }
    let mut opt: Vec<Box<dyn Clause>> = Vec::with_capacity(should.len());
    for q in should {
        opt.push(compile(ctx, q, st, true)?);
    }
    let required = !must.is_empty() || !filter.is_empty();
    let n_should = should.len() as i64;
    let min_should = crate::scoreform::least(msm, should.len(), required)?;
    let mut not: Vec<Box<dyn Clause>> = Vec::with_capacity(must_not.len());
    for q in must_not {
        not.push(compile(ctx, q, st, false)?);
    }
    // scores: the sum of the must clauses' scores (in f64, in request order) times the boost, when it is the
    // same for every match: no optional clause adds to it
    let score = if !need {
        Some(0.0)
    } else if should.is_empty() {
        let mut sum = 0f64;
        let mut all = true;
        for s in &must_scores {
            match s {
                Some(v) => sum += *v as f64,
                None => all = false,
            }
        }
        all.then_some((sum as f32) * boost)
    } else {
        None
    };
    if min_should > n_should || (min_should > 0 && should.is_empty()) {
        return Ok(Some(Box::new(MatchNone::new(score))));
    }
    let msm = min_should.max(0) as usize;
    if msm == 0 {
        opt.clear();
    }
    // a clause that every row matches (a range of time around all of a segment) asks nothing of the others
    let all_rows = |c: &dyn Clause| c.est().exact && c.est().rows == rows as u64;
    if req.iter().any(|c| !all_rows(&**c)) {
        req.retain(|c| !all_rows(&**c));
    } else {
        req.truncate(1);
    }
    // the lead first; ties keep the request order
    req.sort_by_key(|c| c.est().rows);
    let est = {
        let e = if let Some(lead) = req.first() {
            Est {
                rows: lead.est().rows,
                exact: req.len() == 1 && msm == 0 && lead.est().exact,
            }
        } else if msm > 0 {
            let n: u64 = opt.iter().map(|c| c.est().rows).sum();
            Est {
                rows: n,
                exact: opt.len() == 1 && opt[0].est().exact,
            }
        } else {
            // (all rows but those of the one that is prohibited)
            let out = match &not[..] {
                [one] if one.est().exact => one.est().rows,
                _ => 0,
            };
            Est::exact((rows as u64).saturating_sub(out))
        };
        Est {
            rows: e.rows.min(rows as u64),
            exact: e.exact && (not.is_empty() || (req.is_empty() && msm == 0 && not.len() == 1 && not[0].est().exact)),
        }
    };
    Ok(Some(Box::new(BoolClause {
        rows,
        req,
        opt,
        not,
        msm,
        est,
        score,
    })))
}

pub(crate) struct BoolClause {
    rows: u32,
    /// required clauses, smallest estimate first
    req: Vec<Box<dyn Clause>>,
    /// optional clauses (empty when they do not restrict the matches)
    opt: Vec<Box<dyn Clause>>,
    not: Vec<Box<dyn Clause>>,
    /// rows must match at least this many optional clauses (0: no condition)
    msm: usize,
    est: Est,
    score: Option<f32>,
}

/// Keeps the rows of `acc` the verifier accepts.
fn filter_rows(acc: &RoaringBitmap, v: &mut dyn Verifier, keep: bool) -> EsResult<RoaringBitmap> {
    if let Some(m) = v.matches_of(acc)? {
        return Ok(if keep { m } else { acc - m });
    }
    let mut out = RoaringBitmap::new();
    for r in acc {
        crate::util::paced(1);
        if v.matches(r)? == keep {
            out.push(r);
        }
    }
    Ok(out)
}

impl BoolClause {
    /// `acc ∩ c`.
    fn and(&self, c: &dyn Clause, acc: RoaringBitmap) -> EsResult<RoaringBitmap> {
        crate::util::in_time();
        if acc.len().saturating_mul(8) < c.est().rows {
            if let Some(mut v) = c.verifier() {
                return filter_rows(&acc, &mut *v, true);
            }
        }
        c.bitmap(Some(&Within::Set(&acc)))
    }

    /// `acc − c`.
    fn minus(&self, c: &dyn Clause, mut acc: RoaringBitmap) -> EsResult<RoaringBitmap> {
        crate::util::in_time();
        if acc.len().saturating_mul(8) < c.est().rows {
            if let Some(mut v) = c.verifier() {
                return filter_rows(&acc, &mut *v, false);
            }
        }
        let m = c.bitmap(Some(&Within::Set(&acc)))?;
        acc -= m;
        Ok(acc)
    }

    /// Rows of `base` (the caller's window or set, or all rows) matched by at least `msm` optional clauses.
    fn optional(&self, base: Option<&Within>) -> EsResult<RoaringBitmap> {
        // few candidates: count per row through the verifiers
        if let Some(Within::Set(s)) = base {
            let est: u64 = self.opt.iter().map(|c| c.est().rows).sum();
            if s.len().saturating_mul(8) < est {
                let vs: Option<Vec<Box<dyn Verifier + '_>>> = self.opt.iter().map(|c| c.verifier()).collect();
                if let Some(mut vs) = vs {
                    let mut out = RoaringBitmap::new();
                    for r in s.iter().take_while(|&r| r < self.rows) {
                        crate::util::paced(vs.len());
                        let mut n = 0;
                        for v in vs.iter_mut() {
                            if v.matches(r)? {
                                n += 1;
                                if n >= self.msm {
                                    break;
                                }
                            }
                        }
                        if n >= self.msm {
                            out.push(r);
                        }
                    }
                    return Ok(out);
                }
            }
        }
        if self.msm == 1 {
            let mut out = RoaringBitmap::new();
            for c in &self.opt {
                crate::util::in_time();
                out |= c.bitmap(base)?;
            }
            return Ok(out);
        }
        // (many clauses of which many must match: rows are counted, instead of a step per clause and level)
        if self.msm > 8 {
            // (a counter for each row that may match: those of the window, or of the set)
            let most = match base {
                Some(Within::Set(s)) => 6 * s.len() as usize,
                Some(Within::Rows(w)) => 2 * w.len(),
                None => 2 * self.rows as usize,
            };
            crate::memgov::check_room(most, "minimum_should_match")?;
            let set: Option<Vec<u32>> = match base {
                Some(Within::Set(s)) => Some(s.iter().take_while(|&r| r < self.rows).collect()),
                _ => None,
            };
            let window = match base {
                Some(Within::Rows(w)) => w.start.min(self.rows)..w.end.min(self.rows),
                _ => 0..self.rows,
            };
            let mut n = vec![0u16; set.as_ref().map_or(window.len(), Vec::len)];
            for c in &self.opt {
                crate::util::in_time();
                let b = c.bitmap(base)?;
                match &set {
                    // (both are in order)
                    Some(set) => {
                        let mut at = 0;
                        for r in &b {
                            at += set[at..].partition_point(|&x| x < r);
                            if set.get(at) == Some(&r) {
                                n[at] = n[at].saturating_add(1);
                            }
                        }
                    }
                    None => {
                        for r in &b {
                            if let Some(n) = r.checked_sub(window.start).and_then(|i| n.get_mut(i as usize)) {
                                *n = n.saturating_add(1);
                            }
                        }
                    }
                }
            }
            let row = |i: usize| set.as_ref().map_or(window.start + i as u32, |s| s[i]);
            let of = |(i, n): (usize, &u16)| (*n as usize >= self.msm).then(|| row(i));
            return RoaringBitmap::from_sorted_iter(n.iter().enumerate().filter_map(of))
                .map_err(|e| crate::error::EsError::new(500, "exception", e.to_string()));
        }
        // level k: rows matched by at least k + 1 of the clauses so far
        let mut lv: Vec<RoaringBitmap> = vec![RoaringBitmap::new(); self.msm];
        for c in &self.opt {
            crate::util::in_time();
            let b = c.bitmap(base)?;
            for k in (1..self.msm).rev() {
                let up = &lv[k - 1] & &b;
                lv[k] |= up;
            }
            lv[0] |= b;
        }
        Ok(lv.pop().unwrap_or_default())
    }
}

struct BoolVerifier<'a> {
    req: Vec<Box<dyn Verifier + 'a>>,
    opt: Vec<Box<dyn Verifier + 'a>>,
    not: Vec<Box<dyn Verifier + 'a>>,
    msm: usize,
    rows: u32,
}

impl Verifier for BoolVerifier<'_> {
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        if row >= self.rows {
            return Ok(false);
        }
        for v in &mut self.req {
            if !v.matches(row)? {
                return Ok(false);
            }
        }
        if self.msm > 0 {
            let mut n = 0;
            for v in &mut self.opt {
                if v.matches(row)? {
                    n += 1;
                    if n >= self.msm {
                        break;
                    }
                }
            }
            if n < self.msm {
                return Ok(false);
            }
        }
        for v in &mut self.not {
            if v.matches(row)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn matches_of(&mut self, acc: &RoaringBitmap) -> EsResult<Option<RoaringBitmap>> {
        // the clauses with bitmap answers go first, each asked about the rows the ones before it left; the rest
        // row by row
        let mut out = acc.clone();
        out.remove_range(self.rows..);
        let (mut req, mut not) = (Vec::new(), Vec::new());
        for v in self.req.iter_mut() {
            let m = v.matches_of(&out)?;
            req.push(m.is_some());
            out = m.unwrap_or(out);
        }
        for v in self.not.iter_mut() {
            let m = v.matches_of(&out)?;
            not.push(m.is_some());
            if let Some(m) = m {
                out -= m;
            }
        }
        if !req.iter().chain(&not).any(|done| *done) {
            return Ok(None);
        }
        if self.msm == 0 && req.iter().chain(&not).all(|done| *done) {
            return Ok(Some(out));
        }
        let mut kept = RoaringBitmap::new();
        'rows: for r in &out {
            crate::util::paced(1 + self.opt.len());
            for (v, m) in self.req.iter_mut().zip(&req) {
                if !*m && !v.matches(r)? {
                    continue 'rows;
                }
            }
            if self.msm > 0 {
                let mut n = 0;
                for v in &mut self.opt {
                    if v.matches(r)? {
                        n += 1;
                        if n >= self.msm {
                            break;
                        }
                    }
                }
                if n < self.msm {
                    continue;
                }
            }
            for (v, m) in self.not.iter_mut().zip(&not) {
                if !*m && v.matches(r)? {
                    continue 'rows;
                }
            }
            kept.push(r);
        }
        Ok(Some(kept))
    }
}

impl Clause for BoolClause {
    fn est(&self) -> Est {
        self.est
    }

    fn key_tests<'a>(&'a self, col: u32, out: &mut Vec<KeyTest<'a>>) {
        self.req.iter().for_each(|c| c.key_tests(col, out));
        // (of what is prohibited only a clause that is about the key and nothing else)
        out.extend(
            self.not
                .iter()
                .filter_map(|c| c.keys(col))
                .map(|ranges| KeyTest { ranges, within: false }),
        );
    }

    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        let mut acc = if let Some((lead, rest)) = self.req.split_first() {
            let mut acc = lead.bitmap(within)?;
            for c in rest {
                if acc.is_empty() {
                    break;
                }
                acc = self.and(&**c, acc)?;
            }
            if self.msm > 0 && !acc.is_empty() {
                acc = self.optional(Some(&Within::Set(&acc)))?;
            }
            acc
        } else if self.msm > 0 {
            self.optional(within)?
        } else {
            universe(self.rows, within)
        };
        for c in &self.not {
            if acc.is_empty() {
                break;
            }
            acc = self.minus(&**c, acc)?;
        }
        Ok(acc)
    }

    fn count(&self, deletes: Option<&RoaringBitmap>) -> EsResult<Option<u64>> {
        if !self.opt.is_empty() || !self.not.is_empty() || self.msm > 0 || self.req.len() < 2 {
            return Ok(None);
        }
        let Some(terms) = self.req.iter().map(|c| c.as_term()).collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        match terms.into_iter().collect::<Option<Vec<_>>>() {
            Some(terms) => super::leaf_text::count_all(terms, deletes, self.rows).map(Some),
            None => Ok(Some(0)),
        }
    }

    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        fn all(cs: &[Box<dyn Clause>]) -> Option<Vec<Box<dyn Verifier + '_>>> {
            cs.iter().map(|c| c.verifier()).collect()
        }
        Some(Box::new(BoolVerifier {
            req: all(&self.req)?,
            opt: all(&self.opt)?,
            not: all(&self.not)?,
            msm: self.msm,
            rows: self.rows,
        }))
    }

    fn const_score(&self) -> Option<f32> {
        self.score
    }

    fn name(&self) -> &'static str {
        "bool"
    }
}

#[cfg(test)]
mod tests {
    use crate::regress::{call, good};
    use serde_json::{json, Value as J};

    /// What every row matches is left out of the others, and the rows without one value are told from those that have it;
    /// deleted rows, rows without a value and several values in one are part of it.
    #[test]
    fn what_all_rows_match_and_what_one_value_leaves() {
        let s = crate::oracle::server();
        let map = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {
            "all": {"type": "long"}, "some": {"type": "long"}, "many": {"type": "long"}}}});
        good(&s, "PUT /cj", &map.to_string());
        let mut bulk = String::new();
        for i in 0..3000 {
            let d = match i % 10 {
                0 => json!({"all": 1}),
                _ => json!({"all": i % 5, "some": i % 7, "many": [i % 3, i % 4]}),
            };
            bulk += &format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{d}\n");
        }
        good(&s, "POST /cj/_bulk?refresh=true", &bulk);
        good(&s, "POST /cj/_forcemerge?max_num_segments=1", "");
        let mut gone: Vec<u32> = Vec::new();
        for round in 0..2 {
            let live = |f: &dyn Fn(u32) -> bool| (0..3000).filter(|i| !gone.contains(i) && f(*i)).count() as u64;
            let (all, any) = (
                json!({"range": {"all": {"gte": 0}}}),
                json!({"range": {"many": {"gte": 0}}}),
            );
            let (one, two) = (json!({"term": {"some": 3}}), json!({"term": {"many": 1}}));
            let has = |i: u32| !i.is_multiple_of(10);
            let three = |i: u32| has(i) && i % 7 == 3;
            let of_one = |i: u32| has(i) && (i % 3 == 1 || i % 4 == 1);
            let cases: Vec<(J, u64)> = vec![
                (json!({"filter": [all]}), live(&|_| true)),
                (json!({"filter": [all, all]}), live(&|_| true)),
                (json!({"filter": [all, any]}), live(&has)),
                (json!({"filter": [all, one]}), live(&three)),
                (json!({"must": [one, all, two]}), live(&|i| three(i) && of_one(i))),
                (json!({"must_not": [all]}), 0),
                (json!({"must_not": [one]}), live(&|i| !three(i))),
                (json!({"must_not": [two]}), live(&|i| !of_one(i))),
                (json!({"must_not": [any]}), live(&|i| !has(i))),
                (json!({"must_not": [one, two]}), live(&|i| !three(i) && !of_one(i))),
                (json!({"filter": [all], "must_not": [one]}), live(&|i| !three(i))),
                (
                    json!({"filter": [all], "should": [one], "minimum_should_match": 1}),
                    live(&three),
                ),
                (
                    json!({"should": [one], "must_not": [two]}),
                    live(&|i| three(i) && !of_one(i)),
                ),
            ];
            for (q, want) in cases {
                let body = json!({"size": 0, "track_total_hits": true, "query": {"bool": q},
                    "aggs": {"n": {"value_count": {"field": "all"}}}});
                let (_, r) = call(&s, "POST /cj/_search", &body.to_string());
                assert_eq!(r["hits"]["total"]["value"], json!(want), "{round} {q}");
                assert_eq!(r["aggregations"]["n"]["value"], json!(want), "{round} {q}");
                let (_, r) = call(&s, "POST /cj/_count", &json!({"query": {"bool": q}}).to_string());
                assert_eq!(r["count"], json!(want), "{round} {q}");
            }
            // (the scores are those of all clauses)
            let twice = json!({"constant_score": {"filter": all, "boost": 2.0}});
            let q = json!({"size": 1, "query": {"bool": {"must": [twice, one]}}});
            let (_, r) = call(&s, "POST /cj/_search", &q.to_string());
            assert_eq!(r["hits"]["hits"][0]["_score"], json!(3.0));
            if round == 0 {
                gone = (0..3000).filter(|i: &u32| i % 11 == 3).collect();
                let bulk: String = gone
                    .iter()
                    .map(|i| format!("{{\"delete\":{{\"_id\":\"{i}\"}}}}\n"))
                    .collect();
                good(&s, "POST /cj/_bulk?refresh=true", &bulk);
            }
        }
    }
}
