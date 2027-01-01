# ADR-0033: multi-valued fields

**Status (2027-01-01): accepted; "Not covered" is out of date.** Arrays of `geo_point` are ADR-0037, `nested` objects
ADR-0035, and every sort `mode` is taken (docs/compatibility.md).

## Context

Elasticsearch accepts an array wherever a field takes a value, and an array of objects is flattened into its
leaf fields. The server stored one value per row and column and rejected such documents outright — the largest
gap for real data (`tags`, line items, any repeated attribute).

Columns, their dictionaries, zone maps and every dense loop of the query path are built around "one value per
row". Turning columns into lists would tax every query on every index, although most columns never hold an
array.

## Decision

The column stays single-valued and stores the **smallest** value of the row. The further values live in a
per-column side structure, `MultiCol`: the ascending list of rows that have more values, offsets, and the
values (ascending per row). It exists only for columns that actually contain an array in that segment.

* **Storage.** The structures are appended to the segment `.meta` file after `SegMeta`. A segment without
  arrays is written byte for byte as before; older files simply end after the first part. No new file, so
  replication, snapshots and garbage collection are unchanged.
* **Keywords.** Further values are dictionary codes of the same column: the segment writer accepts
  dictionary-only values (`write_keyword_with_dict`), so there is one code space. The reader's sanity bound on
  the dictionary size is now its chunk index, not the row count.
* **Doc-values order**, as in Lucene: keywords are a sorted set (repeats dropped), numbers a sorted list
  (repeats kept).
* **Queries.** `term`, `terms`, `range`, `prefix` evaluate on the column as before and add the rows whose
  further values match; string predicates are translated to code ranges once per segment.
* **Sorting.** Ascending uses the smallest value — the column itself, nothing changes. Descending uses the
  largest (`mode: max`, the Elasticsearch default) through separate key sources chosen once per segment.
* **Aggregations.** Metrics see every value. A bucket aggregation counts a document once per bucket one of
  its values falls into; sub-aggregations see the whole document. Columns with a `MultiCol` take the general
  per-row path; the dense loops are untouched.
* **Merges** carry the structures over, remapping rows and — for keywords — codes through strings, since every
  input segment has its own dictionary.

## Cost

Measured on the bench data (no arrays), old and new server side by side, requests interleaved: filters 1.002,
text 0.993, aggregations 0.987 of the previous build; 0.99–1.01 under concurrent load. A first version that
wrapped the per-row aggregation call cost 7.8% on aggregations; the single-valued case is now one inlined
pointer test.

## Not covered

* Arrays of `geo_point` (one point per document; a clear parsing error).
* `nested` objects: arrays of objects are flattened, so a query cannot require two conditions to hold inside
  the same array element.
* Sort `mode` other than the defaults (`min` ascending, `max` descending).
