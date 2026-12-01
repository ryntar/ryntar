# ADR-0002. Double encoding: ALP-lite with auto-selection, BSS as a fallback

**Decision.** For each block the encoder tries "ALP-lite" (v = i / 10^e, the exponent is chosen from a sample, the integers
go to the integer codec, values that do not round-trip bit-for-bit are exceptions). If exceptions > 1/8, the smaller of
XOR and byte-stream-split + general compression (or raw) is chosen; runs of repeats go through RLE on the bit representation.

**Measurements** (`cargo bench -p cdb-codec`, bytes per value / ns per value on read):

| dataset | ALP-lite | BSS+lz4 | BSS+zstd | XOR | raw |
|---|---|---|---|---|---|
| amounts, 2 decimals | **2.50 / 0.73** | 7.04 / 1.97 | 5.11 / 4.36 | 7.80 / 5.26 | 8 / 0.13 |
| ratios, 4 decimals | **1.75** | 7.03 | 6.75 | 7.97 | 8 |
| integers in double | **1.63** | 2.04 | 1.66 | 2.97 | 8 |
| "real" doubles (a/b) | 11.92 | **7.48** / 2.05 | 7.07 / 2.98 | 8.36 / 5.88 | 8 |

ALP-lite is 2–4 times more compact and 3–7 times faster than the alternatives on decimal data; the XOR scheme won nowhere and
is kept only for comparison. An important property: ALP on top of FOR allows **point access** to a value without unpacking
the block (2.7 ns); top-N over a sparse sample and row fetch are built on this.

**Difference from "real" ALP.** There is no second multiplier (f) and no vectorized ALP-RD scheme for "real" doubles —
they use BSS + general compression. Decoding is a division by 10^e (precision is checked at encoding time).

**Not done.** Encoding is slow: 6–7.5 ns per value (auto-selection encodes a block in several ways).
