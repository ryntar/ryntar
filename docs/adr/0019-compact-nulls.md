# ADR-0019. Compact null storage with a rank index

**Before (ADR-0004).** A block with nulls stored a dense vector with the previous value in place of each null.
For half-empty columns, because of the repeats, the encoder chose RLE with runs of length ~2, which unpacked
4–5 times slower than FOR: a profile of an expression over 2000 columns showed that most of the time went there.

**Now.** If nulls are ≥ 1/8, the block stores a bitmap and only the set values consecutively (`P_COMPACT`).
A row's value index is the rank of its bit; prefix sums of ones per word are built when the block is parsed, so point access
stays O(1). On unpacking, values are spread out according to the map. Blocks with rare nulls (< 1/8) are stored
dense as before: unpacking them needs no spreading. RLE is now chosen only when the average run length is ≥ 4.

**Measurement (200K rows × 2014 columns):** disk 976.4 → 935.6 MB (2.42 → 2.32 bytes per cell); loading
4.8 → 4.1 s; sum of 1000 ratios over 2000 columns: 122.6 → 71.0 ms.

**Rejected variant (measured).** Keep dense storage and just forbid short RLE runs: 91.5 ms, but
+8.7% file size — a speed gain at the expense of disk.
