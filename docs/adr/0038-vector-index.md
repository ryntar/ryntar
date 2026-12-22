# ADR-0038. Vector index: HNSW on the int8 form, exact rescoring, graphs built in the background

**Context.** kNN was an exact scan of every vector of the shard that passed the filter (about 14 ms per search on
the dense_vector track); `index_options` were parsed and ignored. Vectors were stored
twice: in the `.vec` file and as JSON numbers in `_source`.

**Decision.**
* **Graph** (`hnsw.rs`). Per segment and field an HNSW graph laid out as Lucene's: random levels, up to `2m`
  neighbours on level 0 and `m` above, the diversity heuristic. `m` (default 16) and `ef_construction` (default
  100) come from `index_options`. Nodes are vector ordinals. Fields of a `flat` type, fields without a similarity
  and fields with fewer than 4096 vectors in the segment get no graph.
* **int8 form** (`vectors.rs`). The graph of a float field is built and searched on an int8 form of the vectors:
  one scale per segment and field from the quantile of element magnitudes at ES's `int8_hnsw` confidence interval
  (`1 − 1/(dims + 1)`, sample of at most 20 000 vectors). Byte vectors are used as they are, bit vectors by their
  bits. Vectors of fewer than 32 elements have no int8 form (2026-12-21): their graph is built and searched on the
  floats. The errors of rounding do not average out over so few elements: with 100 candidates, recall of the 10 nearest
  of 9000 random vectors was 0.44 at 4 dims, 0.80 at 8, 0.99 at 16 on int8, and is 1.0 on the floats (ES: 1.0). Graphs
  written before are read as they are and searched on the floats. All graph index types (`hnsw`, `int8_hnsw`, `int4_hnsw`, `bbq_hnsw`) take this one path.
* **File.** Graphs are in `{base}.vgr` (magic `VGR1`: per field the scale, then entry point, levels and delta-varint
  neighbour lists). The int8 form is not stored: it is recomputed from the float vectors when the graph is first
  read, and graph, int8 form and vectors are held in the structure cache (heap), not mapped as the plan had it.
* **Search.** Per segment a beam of `ef = num_candidates` (default `1.5 k`, at most 10 000) on int8 similarities.
  Segments run side by side, largest first, as Lucene's optimistic multi-segment search: each is first searched
  for its share of the candidates, and again for all of them only if its last candidate is still among the shard's
  best `ef`; a score floor shared by the segments cuts later searches short. The shard's best `num_candidates`
  int8 candidates are then scored exactly on the stored vectors, so a returned `_score` is the exact-scan score.
  Segments of at most `20 · ef` vectors are scanned on the int8 form; a filter leaving at most `4 · ef` rows or
  under 1% of the vectors, a graph that does not match the vector count, and a segment without a graph are scanned
  exactly.
* **Build.** A flush writes `.vec` and queues the graphs of the new segment to one background thread (4 insertion
  threads per graph, oldest first); the segment is published without waiting. A merge rebuilds the graph of the
  merged segment from all its vectors with 4 threads (the plan had "extend the largest source's graph").
* **`_source`.** Unless `index.mapping.exclude_source_vectors` is `false`, an indexed vector is replaced in the
  stored `_source` by a marker naming its column and put back from the vector file by the reads that show it.
* A `knn` query or section is ranked without dense score arrays; `script_score` vector functions run compiled over
  rows in parallel.

**Consequences and limits.**
* kNN is approximate. Recall depends on `num_candidates`; rescoring fixes scores, not missed neighbours.
* Until the background thread has written the graph of a new segment, that segment is scanned exactly. During
  indexing many segments are in that state, and a search concurrent with indexing is slower than in ES.
* A merge pays a full graph build; graphs still to be built are reported as merges under way in index stats.
* The int8 form costs one byte per dimension in the cache and its recomputation after an eviction or restart.
* A vector read back into `_source` is the value the index holds (a `cosine` vector normalised and multiplied by
  its stored length), not the original JSON text.

**Measurement** (opbench on a loaded Mac mini, not the final Rally run): load 5.7 s plus 30 s of graph builds (ES
about 127 s), force-merge 63 s (ES 160), store 1.11 GiB (ES 1.32); kNN about 14 ms → 0.30–1.06 ms; recall@10
0.98–0.99, recall@100 0.998; `script-score` 192 → 24.1 ms (ES 31.4). Not met: kNN concurrent with indexing
4.44 / 5.70 ms against ES 1.84 / 3.00, and the 100–1000 multiple-segments operation p50 1.06 against 0.93.
