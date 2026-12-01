# Security model

## Network exposure

`coredb-server` listens on `127.0.0.1:9200` unless `--http-addr` / `COREDB_HTTP_ADDR` says otherwise (the
container images and the Helm chart pass `0.0.0.0:9200` explicitly). Opening the client API on a non-loopback
address without credentials logs a warning at startup.

The Helm chart ships a `NetworkPolicy` (on by default): the database port accepts traffic from other coredb
pods and from the peers listed in `networkPolicy.clients` (pods of the release namespace when the list is
empty). The client `Service` is `ClusterIP` by default.

## Node-to-node traffic

Raft, cluster state, replication and shard-level search run under `/_internal/` on the same port as the client
API. Every such request must carry the cluster secret in the `X-Coredb-Cluster-Auth` header; requests without
it are answered with 403, and without a configured secret the routes do not exist at all.

* Cluster mode (`--masters`) refuses to start without a secret of at least 16 characters.
* Sources, in order: `--cluster-secret-file` / `COREDB_CLUSTER_SECRET_FILE` (a mounted secret),
  `COREDB_CLUSTER_SECRET`. The secret is never accepted as a plain command-line value.
* The Helm chart generates a random secret on first install and keeps it across upgrades
  (`clusterSecret.existingSecret` supplies your own). All nodes must share one value: rotating it means
  restarting every node together.

The secret authenticates peers; it does not encrypt the wire. On a network you do not trust, run the cluster
over an encrypted transport (service-mesh mTLS, WireGuard).

## Client authentication

Optional. Without credentials the client API is open — the same as Elasticsearch with security disabled.

* `--auth-file` / `COREDB_AUTH_FILE`: one `name:role:secret` per line, `#` comments. Roles:
  * `read` — search, get, counts, `_cat`, monitoring, scroll and point-in-time handling;
  * `write` — `read` plus document writes (index, bulk, update, delete, by-query, refresh);
  * `admin` — everything: index and alias management, mappings, settings, snapshots, cluster APIs.
* `COREDB_PASSWORD` (or `COREDB_PASSWORD_FILE`): password of the built-in `elastic` user with the `admin` role,
  the same convention as the Elasticsearch image.

Clients authenticate the way Elasticsearch clients do: `Authorization: Basic base64(name:secret)`
(`Username` / `Password` in the official clients) or `Authorization: ApiKey base64(name:secret)` (`APIKey`).
Missing or wrong credentials give 401 `security_exception` with `WWW-Authenticate`; a role that does not cover
the request gives 403. An endpoint the server does not classify requires `admin`.

`GET /_health/live` and `GET /_health/ready` are always open — they carry no data and are what the Kubernetes
probes use. `/_prometheus/metrics` requires the `read` role when credentials are configured.

## Destructive operations

`DELETE /<expression>` refuses wildcards and `_all` (Elasticsearch `action.destructive_requires_name`, default
true). `COREDB_DESTRUCTIVE_REQUIRES_NAME=false` (Helm: `destructiveRequiresName: false`) restores deletion by
pattern.

## Resource limits that double as protection

| Limit | Default | Elasticsearch counterpart |
|---|---|---|
| request line / header line | 16 KiB (414 / 431) | `http.max_initial_line_length` |
| all headers of a request | 64 KiB, 200 fields | `http.max_header_size` |
| request body | 100 MB (`--http-max-body`) | `http.max_content_length` |
| time to send headers | 30 s (`--http-header-timeout-s`), then 408 | — |
| body upload | 30 s + size / 16 KiB/s (`--http-body-timeout-s`, `--http-min-body-rate`) | — |
| open scrolls / points in time | 500 each per node (429) | `search.max_open_scroll_context` |
| `keep_alive` | 24 h | `search.max_keep_alive` |
| scroll batch, `from + size` | `index.max_result_window` | same |
| shards | 1000 per data node | `cluster.max_shards_per_node` |

The HTTP parser is strict where leniency enables request smuggling behind a proxy: a header name followed by
whitespace, folded header lines, `Transfer-Encoding` other than `chunked`, `Transfer-Encoding` together with
`Content-Length`, and conflicting `Content-Length` values are rejected with 400 / 501.
