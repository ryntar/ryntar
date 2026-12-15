# Latency breakdown per stage: geonames on Mac stand 2 (2026-12-12)

Where the server time of each geonames operation goes, from the per-stage tracing of branch `stage-breakdown`.
Use it to choose what to optimise, not as a speed result: timings come from a Mac stand. On this Mac only
differences above about 3% on operations of 50 ms and more mean anything (see `docs/plan-stands-and-next.md`,
section 2).

## How it was measured

- Binary `f811697` (branch `stage-breakdown`), release build in the stand builder, at `/Volumes/WD/stand/s2/bin/rs.cand`.
- Data: full geonames, a fresh APFS clone of the golden dataset (`stand.sh clone 2 geonames --force`). The server
  had 2 CPUs (VM CPUs 2-3) and a 1500 MB memory limit; the driver had 1 CPU.
- `STAND_WHO=bd scripts/stand/breakdown.py 2 geonames --who bd`: server started with
  `--slowlog-ms 0 --trace-sample 1`. Each operation got up to 10 warm-up iterations, then 30 measured ones, paced
  at the track's throughput (gap at most 0.2 s), with one client. Every request carried its own `traceparent`,
  and its slow log line was matched by trace id. All 29 operations ran with 0 errors and no missing log lines.
- Raw results: `/Volumes/WD/stand/s2/results/breakdown-2026-12-12-2151-geonames-cand.json` (medians per stage,
  plus count/sum/max of level 1-2 spans) and the `.md` table next to it (absolute ms, client times).

Definitions: the *server* time runs from the first byte of the request read to the last byte of the response
written. Level-0 stages follow each other inside it. *Unaccounted* is the server time minus the level-0 stages:
routing, auth, metrics, and anything no span covers. Medians of the parts do not add up exactly to the median
total.

## Share of the server time per level-0 stage (%)

The server column is the median in ms; each other cell is a percentage of it (`0` = less than 0.5%, empty = stage
absent). `*` marks the scroll row: one iteration there is 26 requests (25 pages of 1000 hits and the
clear-scroll), summed.

| operation | server ms | read | parse | plan | query | merge | fetch | response | aggs.red | post | serialize | encode | write | unacc. |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| index-stats | 0.16 | 5 |  |  |  |  |  |  |  |  | 12 | 18 | 7 | 60 |
| node-stats | 0.22 | 1 | 0 | 0 | 0 | 0 | 0 | 0 |  | 0 | 5 | 14 | 6 | 75 |
| default | 0.55 | 4 | 3 | 2 | 45 | 1 | 8 | 1 |  | 0 | 1 | 16 | 4 | 10 |
| term | 0.56 | 3 | 2 | 2 | 56 | 1 | 8 | 1 |  | 0 | 1 | 9 | 4 | 7 |
| phrase | 0.26 | 1 | 1 | 0 | 79 | 1 | 6 | 0 | 0 | 0 | 1 | 5 | 3 | 3 |
| country_agg_uncached | 28.9 | 0 | 0 | 0 | 99 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| country_agg_cached | 0.04 | 14 | 14 | 16 | 0 | 0 | 0 | 0 |  | 0 | 0 | 25 | 13 | 20 |
| scroll * | 39.6 | 0 | 0 | 0 | 8 | 3 | 26 | 0 |  | 0 | 8 | 49 | 1 | 4 |
| expression | 95.1 | 0 | 0 | 0 | 100 | 0 | 0 | 0 |  | 0 | 0 | 0 | 0 | 0 |
| painless_static | 98.0 | 0 | 0 | 0 | 100 | 0 | 0 | 0 |  | 0 | 0 | 0 | 0 | 0 |
| painless_dynamic | 105 | 0 | 0 | 0 | 100 | 0 | 0 | 0 |  | 0 | 0 | 0 | 0 | 0 |
| decay_geo_gauss_function_score | 150 | 0 | 0 | 0 | 100 | 0 | 0 | 0 |  | 0 | 0 | 0 | 0 | 0 |
| decay_geo_gauss_script_score | 237 | 0 | 0 | 0 | 100 | 0 | 0 | 0 |  | 0 | 0 | 0 | 0 | 0 |
| field_value_function_score | 82.3 | 0 | 0 | 0 | 100 | 0 | 0 | 0 |  | 0 | 0 | 0 | 0 | 0 |
| field_value_script_score | 111 | 0 | 0 | 0 | 100 | 0 | 0 | 0 |  | 0 | 0 | 0 | 0 | 0 |
| large_terms | 90.6 | 0 | 3 | 0 | 96 | 0 | 0 | 0 |  | 0 | 0 | 0 | 0 | 0 |
| large_filtered_terms | 101 | 0 | 3 | 0 | 97 | 0 | 0 | 0 |  | 0 | 0 | 0 | 0 | 0 |
| large_prohibited_terms | 91.6 | 0 | 3 | 0 | 96 | 0 | 0 | 0 |  | 0 | 0 | 0 | 0 | 0 |
| desc_sort_population | 1.24 | 2 | 2 | 1 | 53 | 1 | 8 | 0 |  | 0 | 1 | 18 | 3 | 4 |
| desc_sort_population_can_match_shortcut | 2.17 | 1 | 2 | 1 | 65 | 0 | 7 | 0 |  | 0 | 1 | 13 | 2 | 3 |
| desc_sort_population_no_can_match_shortcut | 2.15 | 1 | 1 | 1 | 71 | 0 | 6 | 0 |  | 0 | 1 | 12 | 2 | 3 |
| asc_sort_population | 1.05 | 3 | 3 | 2 | 60 | 1 | 6 | 0 |  | 0 | 1 | 10 | 4 | 6 |
| asc_sort_with_after_population | 1.29 | 2 | 3 | 1 | 61 | 1 | 8 | 0 |  | 0 | 1 | 12 | 3 | 4 |
| desc_sort_geonameid | 0.83 | 2 | 3 | 2 | 63 | 1 | 9 | 0 |  | 0 | 1 | 9 | 3 | 5 |
| desc_sort_with_after_geonameid | 0.89 | 2 | 3 | 1 | 73 | 1 | 6 | 0 |  | 0 | 1 | 5 | 3 | 4 |
| asc_sort_geonameid | 0.99 | 3 | 3 | 2 | 55 | 1 | 9 | 0 |  | 0 | 1 | 10 | 3 | 6 |
| asc_sort_with_after_geonameid | 1.26 | 2 | 3 | 2 | 67 | 1 | 7 | 0 |  | 0 | 1 | 7 | 3 | 6 |
| sort_country_code_can_match_shortcut | 2.04 | 2 | 2 | 1 | 81 | 0 | 3 | 0 |  | 0 | 0 | 5 | 2 | 3 |
| sort_country_code_no_can_match_shortcut | 1.83 | 2 | 2 | 1 | 80 | 1 | 3 | 0 |  | 0 | 0 | 5 | 2 | 3 |

Stage names: `read` = `http.read` (from the request's first byte to the handler, admission queue included),
`encode` = `http.encode` (gzip and framing), `write` = `http.write` (socket write), `aggs.red` = `aggs.reduce`.

## Findings that matter for optimisation

1. **Most of the long operations spend almost all their time in the per-segment query loop.** The script and
   function_score operations (82-237 ms), country_agg_uncached (29 ms) and the large_terms family (91-101 ms)
   spend 96-100% of their server time in `query`. Every other stage together takes under 0.5 ms, except the 2.7 ms parse of the large_terms bodies. The work runs on 92
   segments in 5 shards over 2 cores: the level-2 spans add up to about 1.6-1.8 times the stage. For the scored
   operations, nearly all of it is `seg.match`, which evaluates the script or function per document (124-436 ms
   summed). `seg.topk` stays at about 18-20 ms summed in every one of them: on a match_all query, every document
   goes through the top-k. Per-document scoring is the main target here; the top-k is a secondary,
   operation-independent one. For country_agg_uncached it is `seg.aggs` (50.5 of 50.9 ms summed).
2. **large_terms, large_filtered_terms, large_prohibited_terms: compiling the terms set per segment is the
   cost.** `seg.compile` sums to 160-163 ms out of 158-177 ms of `shard.query` (92 compilations, up to 6.4 ms each),
   while matching (`seg.window`) is 3-24 ms. Compiling the large terms list once per shard or request, and only
   looking it up per segment dictionary, would remove most of the operation. Parsing the large body is another
   2.7 ms (3%).
3. **Scroll: gzip is half the server time.** `http.encode` is 49% (19.5 ms over the 26 requests, about 0.75 ms
   per 1000-hit page). Fetch is 26% (`fetch.source` 8.9 ms of 10.3 ms), serialize 8% and query 8%. A cheaper
   deflate (another level or another implementation) is the largest server-side lever on scroll. It changes
   only the compressed bytes, not the decompressed response, but that must still be checked. The client-side
   23 ms (driver time minus server time) is decompression and parsing in the driver.
4. **On the cheap searches (0.3-2 ms), fixed costs around the query are visible but small.** Query is 45-81%.
   gzip takes 5-18% (0.05-0.3 ms), fetch 3-9%, and unaccounted 3-10% (0.04-0.07 ms). In the sort operations,
   `shard.sorted.plan` (0.15-0.35 ms summed over 5 shards) is a third to a half of `shard.query`, a fixed
   planning cost per shard. On these sizes the Mac stand cannot see a change below about 20%, so any change
   here must be judged on `hp`. Unaccounted time is large only where no stage exists (index-stats 60%,
   node-stats 75%: the stats handlers have no spans), and on the 0.04 ms cached aggregation.

## Caveats

- These are medians of one run on a Mac stand in the evening, with other agents building and measuring. The
  shares are a guide to where time goes; the absolute numbers are not comparable with any other run.
- node-stats and country_agg_cached show search stages with a median of 0 (and level-1 spans with a median
  count of 0) in the breakdown output; the run of 09:57 showed the same. The server's slow log lines for
  `/_nodes/stats` in this run hold only `http.read`, `serialize`, `http.encode` and `http.write`. The phantom
  zero columns come from `breakdown.py`'s aggregation and were not investigated further; they do not change
  any share above.
