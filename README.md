<div align="center">

<img src="docs/img/logo.svg" alt="" width="72" height="72">

# Ryntar

**Elasticsearch-compatible search server in Rust: about twice as fast in text search, a third of the memory.**

[**Website**](https://ryntar.com/) · [**Documentation**](https://ryntar.com/docs/) · [**Benchmarks**](https://ryntar.com/benchmarks/) · [**Live demo**](https://ryntar.com/demo/)

[![Release](https://img.shields.io/github/v/release/ryntar/ryntar?color=1f9d68)](https://github.com/ryntar/ryntar/releases)
[![Docker pulls](https://img.shields.io/docker/pulls/ryntar/ryntar?color=1f9d68)](https://hub.docker.com/r/ryntar/ryntar)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache--2.0-1f9d68)](LICENSE)

</div>

Ryntar is an open-source search and analytics server. It speaks the Elasticsearch 9 REST API, so you keep your
clients and queries and change only the address.

- **Fast.** [On a 16 vCPU Linux server](https://github.com/ryntar/bench/tree/develop/external/servertest-2026-12-28) text queries run
  1.95× as fast as in Elasticsearch 9.5.7 and those of ClickBench 1.69×, in the geometric mean.
- **Small.** 6 MB of memory when idle, 318 MB against 907 MB after loading 500,000 documents, runs from 256 MB. One binary, no JVM, a 45 MB Docker image.
- **Capable.** Full text, aggregations, geo, vectors, ES|QL, transforms, snapshots, clusters with replicas.
- **Reads files and meaning.** Text out of [PDF, Word and other files](https://ryntar.com/docs/attachments/), and
  [semantic search](https://ryntar.com/docs/semantic-search/) with an embedding service of your choice, such as Ollama.
- **More than search.** Optional [Redis protocol](https://ryntar.com/docs/redis/) and
  [MCP for AI agents](https://ryntar.com/docs/mcp/) in the same process.

## Quick start

```bash
docker run --stop-timeout 130 -p 127.0.0.1:9200:9200 -v ryntar-data:/data ryntar/ryntar:1.6.0
```

A stop waits up to 120 seconds for running requests; Docker alone kills the server after 10.

Add a document and find it:

```bash
curl -X POST 'localhost:9200/products/_doc?refresh=true' \
  -H 'content-type: application/json' -d '{"title": "Trail running shoes"}'

curl 'localhost:9200/products/_search?q=title:shoes'
```

Open `http://localhost:9200/_dashboard` in a browser to see how the server is doing: its load, nodes, indices and shards.

Already have an application? Change the address in its Elasticsearch client (Go, Python, Java, JavaScript, PHP):

```python
es = Elasticsearch("http://localhost:9200")
```

More ways to run it: [Docker](https://ryntar.com/docs/docker/) ·
[Kubernetes](https://ryntar.com/docs/kubernetes/) · [binary or source](https://ryntar.com/docs/installation/)

## Benchmarks

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/latency-dark.svg">
  <img src="docs/img/latency-light.svg" alt="Median latency by type of query, Ryntar against Elasticsearch" width="820">
</picture>

Seven Rally tracks, version 1.3.0, both engines on the same Mac mini with 4 GB of memory each, 21 December 2026: 4.7× lower
median latency, the geometric mean of 144 operations. Of all 157,
141 are no worse than Elasticsearch in p50, p90 and throughput, 5 are worse and 11 cannot be compared. The main loss
is nested queries: 20.5 ms against 18.7 ms.

[All results](https://ryntar.com/benchmarks/) ·
[every operation](https://ryntar.com/benchmarks/operations/) ·
[how we measure](https://ryntar.com/benchmarks/methodology/) ·
[scripts and raw data](https://github.com/ryntar/bench)

## Before production

- **Compatibility.** Most of the API is covered, not all of it:
  [what is supported](https://ryntar.com/docs/compatibility/) and the [known limits](https://ryntar.com/docs/limits/).
- **Security.** Without credentials the API is open to everyone who reaches the port. Set
  [users and TLS](https://ryntar.com/docs/security/) before you expose it.
- **Durability.** A single server keeps every acknowledged write through a crash, but it has one copy of
  the data. A [cluster](https://ryntar.com/docs/cluster/) with replicas also outlives the loss of a disk.

## Documentation

| | |
|---|---|
| **Start** | [Quick start](https://ryntar.com/docs/quickstart/) · [Migrate from Elasticsearch](https://ryntar.com/docs/migrate-from-elasticsearch/) · [FAQ](https://ryntar.com/docs/faq/) |
| **Use** | [Search](https://ryntar.com/docs/search/) · [Aggregations](https://ryntar.com/docs/aggregations/) · [Vectors](https://ryntar.com/docs/vector-search/) · [Semantic search](https://ryntar.com/docs/semantic-search/) · [Files](https://ryntar.com/docs/attachments/) · [Redis](https://ryntar.com/docs/redis/) · [MCP](https://ryntar.com/docs/mcp/) |
| **Operate** | [Configuration](https://ryntar.com/docs/configuration/) · [Memory](https://ryntar.com/docs/memory/) · [Monitoring](https://ryntar.com/docs/monitoring/) · [Snapshots](https://ryntar.com/docs/snapshots/) · [Upgrades](https://ryntar.com/docs/upgrades/) |
| **Develop** | [Build and crates](docs/development.md) · [Embed in a Rust program](https://ryntar.com/docs/embedding/) · [Design decisions](docs/adr/) |

Questions and ideas: [Discussions](https://github.com/ryntar/ryntar/discussions). A problem or a difference from
Elasticsearch: [open an issue](https://github.com/ryntar/ryntar/issues). A security problem:
[report it privately](https://github.com/ryntar/ryntar/security/advisories/new).

## License

Ryntar is licensed under the [Apache License 2.0](LICENSE). You may use it, change it, sell it and build it into
closed products; keep the license and the notices. Releases up to 1.3.1 were published under the AGPL-3.0.
Contributions are accepted under the same license.

Third-party material and its terms: [NOTICE](NOTICE), [THIRD-PARTY.md](THIRD-PARTY.md).

**Name.** "Ryntar" is the name of this project, and the license gives no right to it. Please distribute modified
versions under a different name.

Elasticsearch is a trademark of Elasticsearch B.V., registered in the U.S. and in other countries. Ryntar is not affiliated with or endorsed by Elastic.
