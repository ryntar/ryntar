# Kibana

Kibana 9.5.7 starts against ryntar, reaches the status `available` and works in its main parts. Checked on 2026-12-26
with the image `docker.elastic.co/kibana/kibana:9.5.7`, one node, without security, by comparing with a real
Elasticsearch 9.5.7 (basic licence): the requests of Kibana were recorded, asked of both servers and compared.

## How to run it

```sh
ryntar-server --http-addr 0.0.0.0:9200 --data-dir data
docker run -d --name kibana -p 127.0.0.1:5601:5601 -e ELASTICSEARCH_HOSTS=http://HOST:9200 \
  -e TELEMETRY_OPTIN=false docker.elastic.co/kibana/kibana:9.5.7
```

The first start takes a minute or two: Kibana makes its indices, templates and policies. No setting of the server is
needed. The version of Kibana has to be the one `GET /` answers (9.5.7).

## What works

| part | how it was checked |
|---|---|
| start, migration of the saved objects, status | `/api/status` is `available`; also after a restart of ryntar and of Kibana with the data kept |
| data views: create, list of fields, runtime fields | Kibana's HTTP API; the lists of fields are those of Elasticsearch |
| Discover with a data view: documents, histogram, KQL, Lucene, filters, field statistics, saved searches | HTTP API and in a browser |
| dashboards and Lens: metrics, terms with "other", date histograms, percentiles, filters, time shift, annotations, controls, maps, Vega | the three sample data sets: every search of their dashboards that is not ES\|QL gives the answer of Elasticsearch, value for value |
| sample data (flights, logs, eCommerce): install | HTTP API |
| Dev Tools console, with laid out answers (`?pretty`) | HTTP API |
| Index Management: indices, data streams, index and component templates; index lifecycle policies, ingest pipelines | HTTP API |
| saved objects: find, export, import, tags, spaces | HTTP API |
| the task manager, the list of rules | tasks are claimed and run; at rest Kibana costs the server 1 to 2% of a core |

## What does not

| part | why |
|---|---|
| **Discover in the ES\|QL mode** ("Query in ES\|QL") | shows "Unable to retrieve search results": Kibana gives the time range as named parameters (`params`), reads fields with several values, and draws the histogram with `BUCKET(@timestamp, 3 hour)`. The server has none of these. "Switch to Classic" goes back; the classic mode is the one Discover opens in and does not need ES\|QL |
| 7 ES\|QL panels of the dashboard "[Logs] Web Traffic" | each shows the error in its place, the others work. They need `RENAME`, `CASE`, `COUNT_DISTINCT`, `INLINESTATS`, `BUCKET`, `NOW`, time spans (`1 hour`), `PERCENTILE` |
| the new alerting (`alerting_v2`), ES\|QL rules | `METADATA`, `CASE`, `JSON_EXTRACT`, `INLINE STATS`, and views (`_query/view`). Its dispatcher asks every few seconds and logs an error each time |
| Streams | the `passthrough` type, failure stores, `normalize_for_stream`, `_streams/*/_enable` |
| AI assistants, knowledge bases, migration of SIEM rules | the `semantic_text` type and `_inference` endpoints |
| machine learning, Watcher, Fleet, transforms, rollups, cross-cluster replication | not in the server. What a client may ask about them is answered as by an Elasticsearch where none was made (see "Not served" in [compatibility.md](compatibility.md)); making one is refused |
| closing and opening an index in Index Management | `_close` and `_open` are not in the server |
| the policies, templates and pipelines Elasticsearch brings with it (`logs`, `metrics`, `ilm-history`, ...) | there are none: the lists of Index Management start with those of Kibana |

Differences that are seen but harmless: document numbers in the sort values of hits (`_doc`, `_shard_doc`), and
scores of saved objects, which depend on how many deleted copies an index still holds.

Not tried: Kibana with security turned on, Kibana against a cluster (the same requests are tested on three nodes in
`tests/cluster.rs`), the solutions Security and Observability beyond their start, reporting.
