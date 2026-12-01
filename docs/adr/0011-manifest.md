# ADR-0011. Manifest and atomic publication

A table = `CURRENT` (version number) + `manifest-<V>.json` (schema, settings, versions of shard manifests) +
`shard-<S>/manifest-<v>.json` (segments, deletion maps, sizes and CRCs). A new version is prepared alongside (segments,
deletion maps, manifests) and published by a single atomic replacement of `CURRENT` (write to a temp file + rename + fsync
of the directory). This replaces alias switching in Elasticsearch: one commit point for all shards.

A reader takes an `Arc<TableState>` and works with that version as long as needed; the files of segments that dropped out of the new version
are deleted only once the last reader releases them. Manifests are JSON (serde): readable, with the format version in the
`format` field. For 2014 columns the table manifest is ~150 KB, and opening a table takes 0.6–1.6 ms.

**Alternatives.** A manifest change log (as in LSM) — not needed with infrequent publications; a single manifest for everything —
rejected, a shard must replicate independently.
