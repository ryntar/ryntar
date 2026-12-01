# ADR-0004. Nulls

A block stores one of four presence kinds: ALL (no map), NONE (2 bytes per block), BITMAP (map + a **dense**
value vector, with the previous value in place of null), SPARSE (positions + values when fill ≤ 1/32).
A completely empty column is not written to the segment at all (no catalog entry).

A dense vector under the map was chosen over "only the set values" to allow point access without rank over the bitmap;
repeating the previous value is almost free for FOR/ALP/RLE. Measured: a 65,536-row block with 66 values — < 400 bytes;
a half-empty block — no more than the dense one + 8 KB of map. In the 2000-column test table (60% dense, 30% half
empty, 9% sparse, 1% empty) this comes to 2.42 bytes per cell.

**Update (the "hardening" stage).** For blocks with a null share ≥ 1/8 the dense vector with fillers was replaced by compact
storage with a rank index — see [ADR-0019](0019-compact-nulls.md).
