# ADR-0005. General compression: lz4 by default, zstd and none as options

General compression is applied to a block after the codec and only if it gives a gain of ≥ 5%. Measured: ALP/FOR blocks are
practically incompressible by general compression (it is discarded, and the block stays available for point reads), BSS blocks do compress;
lz4 decompresses BSS at 2.0 ns/value, zstd at 3.0–4.4. Segment write time barely depends on the none/lz4/zstd choice
(42.2–42.9 ms for 2.3M values). lz4 is the default: zstd wins 5–25% of size only on "real" doubles.
