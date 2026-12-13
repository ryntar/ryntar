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
/// The floor in bytes on disk, Elasticsearch's default `index.merge.policy.floor_segment` (16mb): in rows, the
/// shard's average row size decides it; it raises [`FLOOR_ROWS`], never lowers it. With small rows the floor
/// of 10,000 rows was about 2 MB, and geonames kept 92 segments after its force-merge where Elasticsearch keeps
/// 47; with this floor the same store settles at 48, and term matching over the dictionaries of fewer
/// segments is faster.
pub const FLOOR_BYTES: u64 = 16 << 20;
/// A merge does not produce a segment with more live rows than this; a segment of half this size or more is
/// merged again only to reclaim deleted rows.
pub const MAX_MERGED_ROWS: u64 = 10_000_000;
/// The share of deleted rows in a shard above which they are reclaimed.
pub const MAX_DELETED_FRACTION: f64 = 0.2;
/// The share of deleted rows that makes a segment worth rewriting on its own.
const REWRITE_DELETED_FRACTION: f64 = 0.1;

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
    /// bytes on disk (0: unknown, the floor stays [`FLOOR_ROWS`])
    pub bytes: u64,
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

/// The floor in rows for these segments: [`FLOOR_BYTES`] at their average row size, at least [`FLOOR_ROWS`].
fn floor_rows(segs: &[SegSize]) -> u64 {
    let (rows, bytes) = segs
        .iter()
        .filter(|s| s.bytes > 0)
        .fold((0u64, 0u64), |(r, b), s| (r + s.rows, b + s.bytes));
    if rows == 0 || bytes == 0 {
        return FLOOR_ROWS;
    }
    let at_size = (FLOOR_BYTES as u128 * rows as u128 / bytes as u128).min(u64::MAX as u128) as u64;
    at_size.max(FLOOR_ROWS)
}

/// How many segments the policy allows for these sizes (live rows of the segments that can still be merged).
fn budget(live: &[u64], floor: u64) -> usize {
    let Some(smallest) = live.iter().min() else { return 0 };
    let mut level = (*smallest).max(floor) as f64;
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
fn score(segs: &[SegSize], picked: &[usize], floor: u64) -> f64 {
    let floored = |i: usize| segs[i].live.max(floor) as f64;
    let total: f64 = picked.iter().map(|i| floored(*i)).sum();
    let largest = picked.iter().map(|i| floored(*i)).fold(0.0, f64::max);
    let rows: u64 = picked.iter().map(|i| segs[*i].rows).sum();
    let live: u64 = picked.iter().map(|i| segs[*i].live).sum();
    let live_ratio = if rows == 0 { 1.0 } else { live as f64 / rows as f64 };
    (largest / total) * total.powf(0.05) * live_ratio.powi(2)
}

/// The segments to merge next (indices into `segs`), or `None` when the shard is within its budget.
/// A result of one segment is a rewrite that drops its deleted rows.
pub fn pick(segs: &[SegSize]) -> Option<Vec<usize>> {
    // by size, largest first; segments at or above half the maximum take no part in size-driven merges
    let mut order: Vec<usize> = (0..segs.len()).collect();
    order.sort_by(|a, b| segs[*b].live.cmp(&segs[*a].live).then(a.cmp(b)));
    let mergeable: Vec<usize> = order
        .iter()
        .copied()
        .filter(|i| segs[*i].live < MAX_MERGED_ROWS / 2)
        .collect();
    let sizes: Vec<u64> = mergeable.iter().map(|i| segs[*i].live).collect();
    let floor = floor_rows(segs);
    if mergeable.len() > budget(&sizes, floor) {
        let mut best: Option<(f64, Vec<usize>)> = None;
        for start in 0..mergeable.len() {
            let mut picked = Vec::with_capacity(MERGE_FACTOR);
            let mut total = 0u64;
            for &i in &mergeable[start..] {
                if picked.len() == MERGE_FACTOR {
                    break;
                }
                // a segment that would make the result too large is skipped: smaller ones may still fit
                if total + segs[i].live > MAX_MERGED_ROWS {
                    continue;
                }
                total += segs[i].live;
                picked.push(i);
            }
            if picked.len() < 2 {
                continue;
            }
            let s = score(segs, &picked, floor);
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
    for i in dirty {
        if picked.len() == MERGE_FACTOR {
            break;
        }
        if !picked.is_empty() && total + segs[i].live > MAX_MERGED_ROWS {
            continue;
        }
        total += segs[i].live;
        picked.push(i);
    }
    if picked.is_empty() {
        return None;
    }
    picked.sort_unstable();
    Some(picked)
}

/// Up to `width` merges to run at the same time: the first is [`pick`]; each next one is what [`pick`] asks for
/// once the merges before it are done, as long as it does not take the result of one of them (disjoint sources).
pub fn pick_many(segs: &[SegSize], width: usize) -> Vec<Vec<usize>> {
    // the shard as it will be: sizes, and the index in `segs` (none for the result of a merge picked here)
    let mut cur: Vec<(SegSize, Option<usize>)> = segs.iter().copied().zip((0..segs.len()).map(Some)).collect();
    let mut out = Vec::new();
    while out.len() < width {
        let sizes: Vec<SegSize> = cur.iter().map(|c| c.0).collect();
        let Some(picked) = pick(&sizes) else { break };
        let Some(orig) = picked.iter().map(|&i| cur[i].1).collect::<Option<Vec<usize>>>() else {
            break;
        };
        let live: u64 = picked.iter().map(|&i| cur[i].0.live).sum();
        // (the merged segment's bytes: its live rows at the average row size of its sources)
        let (rows, bytes) = picked
            .iter()
            .fold((0u64, 0u64), |(r, b), &i| (r + cur[i].0.rows, b + cur[i].0.bytes));
        let bytes = if rows == 0 {
            0
        } else {
            (bytes as u128 * live as u128 / rows as u128) as u64
        };
        for &i in picked.iter().rev() {
            cur.remove(i);
        }
        cur.push((
            SegSize {
                rows: live,
                live,
                bytes,
            },
            None,
        ));
        out.push(orig);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn full(rows: u64) -> SegSize {
        SegSize {
            rows,
            live: rows,
            bytes: 0,
        }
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
                bytes: 0,
            },
            full(400_000),
        ];
        assert_eq!(pick(&segs), Some(vec![0]));
        // few dead rows in the shard: nothing to do
        assert_eq!(
            pick(&[
                SegSize {
                    rows: 1_000_000,
                    live: 900_000,
                    bytes: 0,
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
        let picks = pick_many(&segs, 3);
        assert_eq!(picks.len(), 3);
        assert_eq!(Some(&picks[0]), pick(&segs).as_ref());
        let mut seen = std::collections::HashSet::new();
        for p in &picks {
            assert!(p.iter().all(|i| seen.insert(*i)), "{picks:?}");
        }
        // a shard within its budget: nothing
        assert!(pick_many(&segs[..5], 3).is_empty());
        // with sizes on disk too
        let sized: Vec<SegSize> = (0..40)
            .map(|i| SegSize {
                rows: 30_000 + i,
                live: 30_000 + i,
                bytes: (30_000 + i) * 200,
            })
            .collect();
        let picks = pick_many(&sized, 3);
        assert_eq!(Some(&picks[0]), pick(&sized).as_ref());
        assert!(picks.iter().flatten().all(|i| *i < sized.len()));
        // a next merge that would take the result of a picked one is not run beside it
        let tier: Vec<SegSize> = (0..11)
            .map(|_| full(100_000))
            .chain((0..9).map(|_| full(1_000_000)))
            .collect();
        for p in pick_many(&tier, 3) {
            assert!(p.iter().all(|i| *i < tier.len()));
        }
    }

    #[test]
    fn the_floor_is_sixteen_megabytes_of_rows_but_never_below_the_row_floor() {
        let sized = |rows: u64, row_bytes: u64| SegSize {
            rows,
            live: rows,
            bytes: rows * row_bytes,
        };
        // unknown sizes: the row floor
        assert_eq!(floor_rows(&[full(1_000)]), FLOOR_ROWS);
        // 200-byte rows (geonames): 16 MB is about 84,000 rows
        assert_eq!(floor_rows(&[sized(1_000_000, 200), sized(500, 200)]), (16 << 20) / 200);
        // 26 KB rows (pmc): 16 MB is 645 rows, the row floor stays
        assert_eq!(floor_rows(&[sized(100_000, 26_000)]), FLOOR_ROWS);
        // deleted rows are on disk too: the average is over all rows
        let half_dead = SegSize {
            rows: 1_000_000,
            live: 500_000,
            bytes: 200_000_000,
        };
        assert_eq!(floor_rows(&[half_dead]), (16 << 20) / 200);
    }

    #[test]
    fn small_rows_settle_at_fewer_segments_with_the_byte_floor() {
        // geonames-like: one shard of 2.28M rows of about 210 bytes, flushed in segments of 30,000 rows
        let settle_with = |row_bytes: u64| {
            let mut segs = Vec::new();
            for _ in 0..76 {
                segs.push(SegSize {
                    rows: 30_000,
                    live: 30_000,
                    bytes: 30_000 * row_bytes,
                });
                while let Some(picked) = pick(&segs) {
                    let live: u64 = picked.iter().map(|i| segs[*i].live).sum();
                    let bytes: u64 = picked.iter().map(|i| segs[*i].bytes).sum();
                    for i in picked.iter().rev() {
                        segs.remove(*i);
                    }
                    segs.push(SegSize {
                        rows: live,
                        live,
                        bytes,
                    });
                }
            }
            assert_eq!(segs.iter().map(|s| s.live).sum::<u64>(), 76 * 30_000);
            segs.len()
        };
        let unknown = settle_with(0);
        let small = settle_with(210);
        assert!(
            small < unknown,
            "{small} segments with the byte floor, {unknown} without"
        );
        // large rows: the row floor decides, as before
        assert_eq!(settle_with(30_000), unknown);
    }
}
