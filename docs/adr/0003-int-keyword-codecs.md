# ADR-0003. Integers and keyword

**Integers.** CONST / FOR + bit-packing / DELTA / RLE, chosen from block statistics (min, max, deltas, number of runs).
FOR is preferred unless the alternative is at least 20% smaller: only CONST and FOR give O(1) point access.
Measured: FOR decode 0.54 ns/value, DELTA 0.83, RLE 0.13; sorted timestamps — 0.375 bytes/value,
runs — 0.005. Bit-packing is written in safe code (0.39 ns/value) — `unsafe` was not needed.

**Keyword.** A per-segment dictionary sorted by bytes: code order = string order, so a string range
becomes a code range, and sorting on equality becomes a comparison of codes. Codes are an integer column (bit-packing,
RLE for sort-key columns). The dictionary is stored in chunks of 1024 strings with an index of first keys: a string by code and a
code by string are found by reading one chunk, so a dictionary of 10M keys need not be loaded entirely.
The inverted index (Roaring per value) is built automatically when cardinality ≤ max(1024, rows/16);
a bloom filter (10 bits/value) is built per the column flag and always for the document key.

**Alternatives.** FSST/front-coding of the dictionary (better compression of long strings, but point access is harder) — deferred.
A global table dictionary — rejected: it breaks segment immutability and atomic publication.
