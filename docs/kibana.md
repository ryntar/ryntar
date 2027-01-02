# Kibana

Kibana 9.5.7 starts against ryntar, reaches the status `available` and works in its main parts. Checked on 2026-12-26
with the image `docker.elastic.co/kibana/kibana:9.5.7`, by comparing with a real Elasticsearch 9.5.7 (basic licence):
the requests of Kibana were recorded, asked of both servers and compared. Without security on one node, with users and
passwords on one node and on a cluster of three.

## How to run it

```sh
ryntar-server --http-addr 0.0.0.0:9200 --data-dir data
docker run -d --name kibana -p 127.0.0.1:5601:5601 -e ELASTICSEARCH_HOSTS=http://HOST:9200 \
  -e TELEMETRY_OPTIN=false docker.elastic.co/kibana/kibana:9.5.7
```

With `0.0.0.0` and without users everyone in the network can read and delete all data: do it on a machine of your own
only, or set users as below (see [security.md](security.md)).

The first start takes a minute or two: Kibana makes its indices, templates and policies. No setting of the server is
needed. The version of Kibana has to be the one `GET /` answers (9.5.7).

With users, give the server two lines in its credentials file (see [security.md](security.md)), one for Kibana itself
and one for the first person who signs in, both with the role `admin`:

```
kibana_system:admin:<secret>
elastic:admin:<secret>
```

and Kibana the first of them: `-e ELASTICSEARCH_USERNAME=kibana_system -e ELASTICSEARCH_PASSWORD=<secret>`, and three
keys of 32 characters or more (`XPACK_SECURITY_ENCRYPTIONKEY`, `XPACK_ENCRYPTEDSAVEDOBJECTS_ENCRYPTIONKEY`,
`XPACK_REPORTING_ENCRYPTIONKEY`), the same on every Kibana, or sessions end with its restart. Other roles and users are
made in Kibana (Stack Management, Security).

## What works

| part | how it was checked |
|---|---|
| start, migration of the saved objects, status | `/api/status` is `available`; also after a restart of ryntar and of Kibana with the data kept |
| data views: create, list of fields, runtime fields | Kibana's HTTP API; the lists of fields are those of Elasticsearch |
| Discover with a data view: documents, histogram, KQL, Lucene, filters, field statistics, saved searches | HTTP API and in a browser |
| dashboards and Lens: metrics, terms with "other", date histograms, percentiles, filters, time shift, annotations, controls, maps, Vega | the three sample data sets: every search of their dashboards that is not ES\|QL gives the answer of Elasticsearch, value for value |
| sample data (flights, logs, eCommerce): install | HTTP API |
| Dev Tools console, with laid out answers (`?pretty`) | HTTP API |
| **Discover in the ES\|QL mode**: table, histogram, breakdown, time range, full text (`MATCH`, `:`, `KQL`, `QSTR`) | in a browser; the queries compared with Elasticsearch |
| the dashboard "[Logs] Web Traffic" with its ES\|QL panels | in a browser; the queries compared with Elasticsearch |
| the new alerting (`alerting_v2`): its data streams, views and the query of its dispatcher | with events made by hand, the answers compared with Elasticsearch |
| Index Management: indices, closing and opening them, data streams, index and component templates; index lifecycle policies, ingest pipelines | HTTP API; closing and opening in a browser |
| Transforms: the list, create with a data view, preview, start, stop, change, reset, delete with the index; the messages of a transform are empty (its errors are in its health) | HTTP API, the list in a browser, on 2026-12-30 |
| saved objects: find, export, import, tags, spaces | HTTP API |
| signing in, users, roles with privileges of Kibana and of indices, user profiles; what a role does not allow is not shown (403) | in a browser and by HTTP, as an administrator and as a user who may read one index; on three nodes too |
| alerting rules with users: a rule runs with an API key of who made it, its action writes into an index; turning it off and on, a new key, deleting it | HTTP API, on 2026-12-27, as an administrator and as a user with `kibana_admin` and a role for two indices |
| Stack Management, API keys: create, change, list with its filters, search, invalidate | the requests of the page, by HTTP |
| the results of a background search belong to the user who sent it | another user gets 404 for them, on every node |
| the task manager, the list of rules | tasks are claimed and run; at rest Kibana costs the server 1 to 2% of a core |

## What does not

| part | why |
|---|---|
| `ENRICH`, `LOOKUP JOIN`, `CHANGE_POINT`, `CATEGORIZE` | not in the server's ES\|QL (400 with the reason, see "ES\|QL" in [compatibility.md](compatibility.md)) |
| with users: tokens (`_security/oauth2/token`) | answered as by an Elasticsearch where they are turned off; signing in by SAML and the like needs them, signing in with a password does not |
| with users: role mappings | stored and shown; they give nobody a role: there is no realm they are for |
| with users: a service account token for Kibana itself instead of the name and password (`elasticsearch.serviceAccountToken`) | the server takes it and gives it the rights in [security.md](security.md#service-accounts); Kibana was not run with one |
| with users: SAML, OpenID Connect, Kerberos, the roles `viewer` and `editor`, security by document or field | not in the server; `kibana_admin` and `superuser` are |
| Streams | the `passthrough` type, failure stores, `normalize_for_stream`, `_streams/*/_enable` |
| AI assistants, knowledge bases, migration of SIEM rules | the endpoints of `_inference` Elasticsearch brings with it, and the task `chat_completion` |
| machine learning, Watcher, Fleet, rollups, cross-cluster replication | not in the server. What a client may ask about them is answered as by an Elasticsearch where none was made (see "Not served" in [compatibility.md](compatibility.md)); making one is refused |
| the policies, templates and pipelines Elasticsearch brings with it (`logs`, `metrics`, `ilm-history`, ...) | there are none: the lists of Index Management start with those of Kibana |

Differences that are seen but harmless: document numbers in the sort values of hits (`_doc`, `_shard_doc`), and
scores of saved objects, which depend on how many deleted copies an index still holds, and rows that are equal by the
`SORT` of an ES|QL query.

Not tried: rules of `alerting_v2` over a longer time, the solutions Security and Observability beyond their start,
reporting.
