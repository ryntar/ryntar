//! Which segments of a shard to merge in the background: a tiered policy after Lucene's `TieredMergePolicy`,
//! with sizes in live rows.
//!
//! Segments are grouped into tiers by size, each tier [`MERGE_FACTOR`] times the previous one; a shard may hold
//! [`SEGS_PER_TIER`] segments per tier. Above that budget the cheapest merge is chosen: segments of similar size
//! (a merge that rewrites one large segment to absorb a few small ones is the expensive kind), with a preference
//! for segments that carry deleted rows. Independently of the count, deleted rows are reclaimed once they exceed
//! [`MAX_DELETED_FRACTION`] of the shard — an overwrite workload otherwise keeps segments alive that are mostly
//! dead.
//!
//! The number of segments is therefore bounded by `SEGS_PER_TIER * (number of tiers)`, and the number of tiers
//! grows with the logarithm of the shard size.

/// Segments allowed per tier before a merge is due.
pub const SEGS_PER_TIER: usize = 10;
/// Segments merged at once, and the size ratio between tiers.
pub const MERGE_FACTOR: usize = 10;
/// Segments smaller than this count as this size: tiny segments (one per refresh) are merged eagerly.
pub const FLOOR_ROWS: u64 = 10_000;
/// A merge does not produce a segment with more live rows than this; a segment of half this size or more is
/// merged again only to reclaim deleted rows.
pub const MAX_MERGED_ROWS: u64 = 10_000_000;
/// The share of deleted rows in a shard above which they are reclaimed.
pub const MAX_DELETED_FRACTION: f64 = 0.2;
/// The share of deleted rows that makes a segment worth rewriting on its own.
const REWRITE_DELETED_FRACTION: f64 = 0.1;

/// Sources of one forced merge at most (Lucene's `maxMergeAtOnceExplicit`): each source keeps its column files
/// open while the merge runs, so a shard of thousands of segments is merged in rounds, not all at once.
pub const FORCED_SOURCES_MAX: usize = 30;

/// Background merging is on unless `RYNTAR_BACKGROUND_MERGE=false` (for measurements and for diagnosing).
pub fn enabled() -> bool {
    std::env::var("RYNTAR_BACKGROUND_MERGE").map_or(true, |v| v != "false")
}

/// Shards a `_forcemerge` without `max_num_segments` merges side by side; each merge holds a few columns of
/// its inputs decoded.
pub const SHARDS_AT_ONCE: usize = 3;

/// Pause of the merge thread when no shard needed a merge.
pub const IDLE: std::time::Duration = std::time::Duration::from_secs(1);

/// Size of a segment: all rows, and those not deleted.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SegSize {
    pub rows: u64,
    pub live: u64,
}

impl SegSize {
    fn deleted_fraction(&self) -> f64 {
        if self.rows == 0 {
            0.0
        } else {
            self.rows.saturating_sub(self.live) as f64 / self.rows as f64
        }
    }
}

/// How many segments the policy allows for these sizes (live rows of the segments that can still be merged).
fn budget(live: &[u64]) -> usize {
    let Some(smallest) = live.iter().min() else { return 0 };
    let mut level = (*smallest).max(FLOOR_ROWS) as f64;
    let mut left: f64 = live.iter().map(|x| (*x).max(1) as f64).sum();
    let mut allowed = 0.0;
    loop {
        let count = left / level;
        if count < SEGS_PER_TIER as f64 {
            allowed += count.ceil();
            break;
        }
        allowed += SEGS_PER_TIER as f64;
        left -= SEGS_PER_TIER as f64 * level;
        level *= MERGE_FACTOR as f64;
    }
    // a shard of tiny segments still gets one tier: fewer segments than that are never worth a merge
    (allowed as usize).max(SEGS_PER_TIER)
}

/// Cost of merging the segments at `picked`: lower is better. Lucene's formula: the skew of the sizes (1/n for
/// equal sizes, 1 when one segment dominates), slightly favouring smaller merges and strongly favouring merges
/// that drop deleted rows.
fn score(segs: &[SegSize], picked: &[usize]) -> f64 {
    let floored = |i: usize| segs[i].live.max(FLOOR_ROWS) as f64;
    let total: f64 = picked.iter().map(|i| floored(*i)).sum();
    let largest = picked.iter().map(|i| floored(*i)).fold(0.0, f64::max);
    let rows: u64 = picked.iter().map(|i| segs[*i].rows).sum();
    let live: u64 = picked.iter().map(|i| segs[*i].live).sum();
    let live_ratio = if rows == 0 { 1.0 } else { live as f64 / rows as f64 };
    (largest / total) * total.powf(0.05) * live_ratio.powi(2)
}

/// The segments to merge next (indices into `segs`), or `None` when the shard is within its budget.
/// A result of one segment is a rewrite that drops its deleted rows.
#[cfg(test)]
pub fn pick(segs: &[SegSize]) -> Option<Vec<usize>> {
    pick_within(segs, MAX_MERGED_ROWS, true)
}

/// [`pick`] with merges of at most `max_rows` live rows (what the memory of the node allows; at most
/// [`MAX_MERGED_ROWS`]). `any`: a segment that is larger than that may be rewritten without its deleted rows, where no
/// smaller one has any.
pub fn pick_within(segs: &[SegSize], max_rows: u64, any: bool) -> Option<Vec<usize>> {
    let max_rows = max_rows.min(MAX_MERGED_ROWS);
    // by size, largest first; segments at or above half the maximum take no part in size-driven merges
    let mut order: Vec<usize> = (0..segs.len()).collect();
    order.sort_by(|a, b| segs[*b].live.cmp(&segs[*a].live).then(a.cmp(b)));
    let mergeable: Vec<usize> = order.iter().copied().filter(|i| segs[*i].live < max_rows / 2).collect();
    let sizes: Vec<u64> = mergeable.iter().map(|i| segs[*i].live).collect();
    if mergeable.len() > budget(&sizes) {
        let mut best: Option<(f64, Vec<usize>)> = None;
        for start in 0..mergeable.len() {
            let mut picked = Vec::with_capacity(MERGE_FACTOR);
            let mut total = 0u64;
            for &i in &mergeable[start..] {
                if picked.len() == MERGE_FACTOR {
                    break;
                }
                // a segment that would make the result too large is skipped: smaller ones may still fit
                if total + segs[i].live > max_rows {
                    continue;
                }
                total += segs[i].live;
                picked.push(i);
            }
            if picked.len() < 2 {
                continue;
            }
            let s = score(segs, &picked);
            if best.as_ref().is_none_or(|(b, _)| s < *b) {
                best = Some((s, picked));
            }
        }
        if let Some((_, mut picked)) = best {
            picked.sort_unstable();
            return Some(picked);
        }
    }
    // deleted rows: once they are too large a share of the shard, rewrite the segments that hold most of them
    let rows: u64 = segs.iter().map(|s| s.rows).sum();
    let live: u64 = segs.iter().map(|s| s.live).sum();
    if rows == 0 || rows.saturating_sub(live) as f64 / rows as f64 <= MAX_DELETED_FRACTION {
        return None;
    }
    let mut dirty: Vec<usize> = (0..segs.len())
        .filter(|i| segs[*i].deleted_fraction() >= REWRITE_DELETED_FRACTION)
        .collect();
    dirty.sort_by(|a, b| {
        segs[*b]
            .deleted_fraction()
            .total_cmp(&segs[*a].deleted_fraction())
            .then(a.cmp(b))
    });
    let mut picked = Vec::new();
    let mut total = 0u64;
    let large = dirty.first().copied().filter(|_| any);
    for i in dirty {
        if picked.len() == MERGE_FACTOR {
            break;
        }
        if total + segs[i].live > max_rows {
            continue;
        }
        total += segs[i].live;
        picked.push(i);
    }
    if picked.is_empty() {
        picked.extend(large);
    }
    if picked.is_empty() {
        return None;
    }
    picked.sort_unstable();
    Some(picked)
}

/// Up to `width` merges to run at the same time: the first is [`pick`]; each next one is what [`pick`] asks for
/// once the merges before it are done, as long as it does not take the result of one of them (disjoint sources).
pub fn pick_many(segs: &[SegSize], width: usize, max_rows: u64, any: bool) -> Vec<Vec<usize>> {
    // the shard as it will be: sizes, and the index in `segs` (none for the result of a merge picked here)
    let mut cur: Vec<(SegSize, Option<usize>)> = segs.iter().copied().zip((0..segs.len()).map(Some)).collect();
    let mut out = Vec::new();
    while out.len() < width {
        let sizes: Vec<SegSize> = cur.iter().map(|c| c.0).collect();
        let Some(picked) = pick_within(&sizes, max_rows, any) else {
            break;
        };
        let Some(orig) = picked.iter().map(|&i| cur[i].1).collect::<Option<Vec<usize>>>() else {
            break;
        };
        let live: u64 = picked.iter().map(|&i| cur[i].0.live).sum();
        for &i in picked.iter().rev() {
            cur.remove(i);
        }
        cur.push((SegSize { rows: live, live }, None));
        out.push(orig);
    }
    out
}

/// The next merge of a `_forcemerge` to `max` segments when one merge may not hold all the rows of the shard:
/// the smallest segments, as many as fit into `max_rows` (two at least), or with `clean` a segment that still has
/// deleted rows. `None`: nothing left that fits.
pub fn pick_forced(segs: &[SegSize], max: usize, max_rows: u64, clean: bool) -> Option<Vec<usize>> {
    if segs.len() > max.max(1) {
        let mut order: Vec<usize> = (0..segs.len()).collect();
        order.sort_by_key(|i| (segs[*i].live, *i));
        let mut total = 0u64;
        let mut picked: Vec<usize> = Vec::new();
        // (no more than make one of those that are too many)
        let most = (segs.len() - max.max(1) + 1).min(FORCED_SOURCES_MAX);
        for i in order {
            total += segs[i].live;
            if total > max_rows || picked.len() == most {
                break;
            }
            picked.push(i);
        }
        if picked.len() > 1 {
            picked.sort_unstable();
            return Some(picked);
        }
    }
    (0..segs.len())
        .find(|i| clean && segs[*i].live < segs[*i].rows && segs[*i].live <= max_rows)
        .map(|i| vec![i])
}

/// The next segment a `_forcemerge` with `only_expunge_deletes` writes again: one with more deleted rows than the merge
/// policy leaves in peace.
pub fn pick_expunged(segs: &[SegSize], max_rows: u64) -> Option<Vec<usize>> {
    (0..segs.len())
        .find(|i| segs[*i].deleted_fraction() > REWRITE_DELETED_FRACTION && segs[*i].live <= max_rows)
        .map(|i| vec![i])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_forced_merge_leaves_as_many_segments_as_asked_for() {
        let segs: Vec<SegSize> = (0..40).map(|_| full(10)).collect();
        let n = |segs: &[SegSize], max| pick_forced(segs, max, 1 << 30, false).map_or(0, |p| p.len());
        assert_eq!((n(&segs, 30), n(&segs, 1)), (11, FORCED_SOURCES_MAX));
        assert_eq!((n(&segs[..10], 5), n(&segs[..10], 10)), (6, 0));
    }

    #[test]
    fn a_forced_merge_of_many_segments_goes_in_rounds() {
        // (a bulk load without refreshes: one small segment per bulk request)
        let mut segs: Vec<SegSize> = (0..1379).map(|_| full(7_000)).collect();
        let mut merges = 0;
        while let Some(p) = pick_forced(&segs, 1, u64::MAX, true) {
            assert!(p.len() <= FORCED_SOURCES_MAX);
            let live: u64 = p.iter().map(|i| segs[*i].live).sum();
            for i in p.iter().rev() {
                segs.remove(*i);
            }
            segs.push(full(live));
            merges += 1;
        }
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].live, 1379 * 7_000);
        assert!(merges < 60, "{merges} merges");
    }

    #[test]
    fn a_forced_merge_goes_as_far_as_memory_allows() {
        let mut segs: Vec<SegSize> = (1..=20).map(|i| full(i * 100)).collect();
        // all fit: one segment
        assert_eq!(pick_forced(&segs, 1, 1 << 30, true).map(|p| p.len()), Some(20));
        let mut merges = 0;
        while let Some(p) = pick_forced(&segs, 1, 5_000, true) {
            let live: u64 = p.iter().map(|i| segs[*i].live).sum();
            assert!(live <= 5_000);
            for i in p.iter().rev() {
                segs.remove(*i);
            }
            segs.push(full(live));
            merges += 1;
            assert!(merges < 30);
        }
        assert_eq!(segs.iter().map(|s| s.live).sum::<u64>(), 21_000);
        assert!(segs.len() <= 9, "{segs:?}");
        // deleted rows are dropped one segment at a time
        let dirty = [
            full(4_000),
            SegSize {
                rows: 4_000,
                live: 3_000,
            },
        ];
        assert_eq!(pick_forced(&dirty, 1, 5_000, true), Some(vec![1]));
        assert_eq!(pick_forced(&dirty, 1, 5_000, false), None);
        assert_eq!(pick_forced(&dirty, 2, 5_000, false), None);
    }

    #[test]
    fn background_merges_stay_within_the_rows_memory_allows() {
        let segs: Vec<SegSize> = (0..60).map(|_| full(100_000)).collect();
        let p = pick_within(&segs, 350_000, true).unwrap();
        assert_eq!(p.len(), 3);
        // large ones are left alone
        let segs: Vec<SegSize> = (0..60).map(|_| full(200_000)).collect();
        assert_eq!(pick_within(&segs, 350_000, true), None);
    }

    fn full(rows: u64) -> SegSize {
        SegSize { rows, live: rows }
    }

    /// Applies merges until the policy is satisfied; returns the number of merges.
    fn settle(segs: &mut Vec<SegSize>) -> usize {
        let mut merges = 0;
        while let Some(picked) = pick(segs) {
            let live: u64 = picked.iter().map(|i| segs[*i].live).sum();
            for i in picked.iter().rev() {
                segs.remove(*i);
            }
            if live > 0 {
                segs.push(full(live));
            }
            merges += 1;
            assert!(merges < 10_000, "the policy does not settle");
        }
        merges
    }

    #[test]
    fn a_few_segments_are_left_alone() {
        assert_eq!(pick(&[]), None);
        assert_eq!(pick(&[full(5)]), None);
        assert_eq!(
            pick(&(0..SEGS_PER_TIER as u64).map(|_| full(100)).collect::<Vec<_>>()),
            None
        );
    }

    #[test]
    fn small_segments_over_the_budget_are_merged_together() {
        let mut segs: Vec<SegSize> = vec![full(2_000_000)];
        segs.extend((0..40).map(|_| full(500)));
        let picked = pick(&segs).unwrap();
        // ten of the small ones, not the large one
        assert_eq!(picked.len(), MERGE_FACTOR);
        assert!(!picked.contains(&0));
    }

    #[test]
    fn appending_keeps_the_segment_count_logarithmic() {
        // a segment of 1,000 rows per refresh, 5,000 refreshes: 5,000,000 rows
        let mut segs = Vec::new();
        let mut most = 0;
        for _ in 0..5_000 {
            segs.push(full(1_000));
            settle(&mut segs);
            most = most.max(segs.len());
        }
        assert_eq!(segs.iter().map(|s| s.live).sum::<u64>(), 5_000_000);
        // three tiers above the floor (10k, 100k, 1M) plus the remainder
        assert!(most <= 4 * SEGS_PER_TIER, "{most} segments");
    }

    #[test]
    fn overwriting_keeps_segments_and_dead_rows_bounded() {
        // 200,000 ids overwritten in a loop, 2,000 per refresh: every new segment kills 2,000 rows of the
        // oldest data. Without merges the count only falls when a segment has lost every row.
        const IDS: u64 = 200_000;
        const BATCH: u64 = 2_000;
        let mut segs: Vec<SegSize> = vec![full(IDS)];
        let (mut most, mut worst_dead) = (0usize, 0f64);
        for _ in 0..3_000 {
            // the batch replaces the oldest live rows
            let mut to_kill = BATCH;
            for s in segs.iter_mut() {
                let k = to_kill.min(s.live);
                s.live -= k;
                to_kill -= k;
                if to_kill == 0 {
                    break;
                }
            }
            segs.retain(|s| s.live > 0);
            segs.push(full(BATCH));
            settle(&mut segs);
            most = most.max(segs.len());
            let rows: u64 = segs.iter().map(|s| s.rows).sum();
            worst_dead = worst_dead.max((rows - IDS) as f64 / rows as f64);
        }
        assert!(most <= 3 * SEGS_PER_TIER, "{most} segments");
        assert!(
            worst_dead <= MAX_DELETED_FRACTION + 0.05,
            "{worst_dead} of the rows are dead"
        );
    }

    #[test]
    fn a_mostly_dead_segment_is_rewritten() {
        let segs = [
            SegSize {
                rows: 1_000_000,
                live: 300_000,
            },
            full(400_000),
        ];
        assert_eq!(pick(&segs), Some(vec![0]));
        // few dead rows in the shard: nothing to do
        assert_eq!(
            pick(&[
                SegSize {
                    rows: 1_000_000,
                    live: 900_000
                },
                full(400_000)
            ]),
            None
        );
    }

    #[test]
    fn a_merge_never_exceeds_the_maximum() {
        let segs: Vec<SegSize> = (0..30).map(|_| full(MAX_MERGED_ROWS / 3)).collect();
        let picked = pick(&segs).unwrap();
        assert!(picked.iter().map(|i| segs[*i].live).sum::<u64>() <= MAX_MERGED_ROWS);
        // segments of half the maximum and more are final
        let big: Vec<SegSize> = (0..30).map(|_| full(MAX_MERGED_ROWS / 2)).collect();
        assert_eq!(pick(&big), None);
    }

    #[test]
    fn merges_side_by_side_are_disjoint_and_what_the_policy_asks_next() {
        // 40 flushed segments: four merges of ten are due
        let segs: Vec<SegSize> = (0..40).map(|i| full(100_000 + i)).collect();
        let picks = pick_many(&segs, 3, MAX_MERGED_ROWS, true);
        assert_eq!(picks.len(), 3);
        assert_eq!(Some(&picks[0]), pick(&segs).as_ref());
        let mut seen = std::collections::HashSet::new();
        for p in &picks {
            assert!(p.iter().all(|i| seen.insert(*i)), "{picks:?}");
        }
        // a shard within its budget: nothing
        assert!(pick_many(&segs[..5], 3, MAX_MERGED_ROWS, true).is_empty());
        // a next merge that would take the result of a picked one is not run beside it
        // (ten of the small ones make the tenth of the next size, which are then too many themselves)
        let mut left_out = 0;
        for (small, large) in (10..60).flat_map(|s| (0..30).map(move |l| (s, l))) {
            let small = (0..small).map(|_| full(100_000));
            let tier: Vec<SegSize> = small.chain((0..large).map(|_| full(1_000_000))).collect();
            let all = pick_many(&tier, 1000, MAX_MERGED_ROWS, true);
            assert!(all.iter().flatten().all(|i| *i < tier.len()), "{all:?}");
            let mut alone = tier.clone();
            let mut one_by_one = 0;
            while let Some(p) = pick(&alone) {
                let live = p.iter().map(|i| alone[*i].live).sum();
                let mut i = 0;
                alone.retain(|_| {
                    i += 1;
                    !p.contains(&(i - 1))
                });
                alone.push(full(live));
                one_by_one += 1;
            }
            assert!(
                all.len() <= one_by_one && all.is_empty() == (one_by_one == 0),
                "{all:?} of {one_by_one}"
            );
            left_out += one_by_one - all.len();
        }
        assert!(left_out > 0);
    }
}
