# Security model

## Network exposure

`ryntar-server` listens on `127.0.0.1:9200` unless `--http-addr` / `RYNTAR_HTTP_ADDR` says otherwise (the
container images and the Helm chart pass `0.0.0.0:9200` explicitly). Opening the client API on a non-loopback
address without credentials logs a warning at startup.

The Helm chart ships a `NetworkPolicy` (on by default): the database port accepts traffic from other ryntar
pods and from the peers listed in `networkPolicy.clients` (pods of the release namespace when the list is
empty). The client `Service` is `ClusterIP` by default.

## Node-to-node traffic

Raft, cluster state, replication and shard-level search run under `/_internal/` on the same port as the client
API. Every such request must carry the cluster secret in the `X-Ryntar-Cluster-Auth` header; requests without
it are answered with 403, and without a configured secret the routes do not exist at all.

* Cluster mode (`--masters`) refuses to start without a secret of at least 16 characters.
* Sources, in order: `--cluster-secret-file` / `RYNTAR_CLUSTER_SECRET_FILE` (a mounted secret),
  `RYNTAR_CLUSTER_SECRET`. The secret is never accepted as a plain command-line value.
* The Helm chart generates a random secret on first install and keeps it across upgrades
  (`clusterSecret.existingSecret` supplies your own). All nodes must share one value: rotating it means
  restarting every node together.

The secret authenticates peers; it does not encrypt the wire. On a network you do not trust, run the cluster
over an encrypted transport (service-mesh mTLS, WireGuard).

## Client authentication

Optional. Without credentials the client API is open — the same as Elasticsearch with security disabled.

* `--auth-file` / `RYNTAR_AUTH_FILE`: one `name:role:secret` per line, `#` comments. Roles:
  * `read` — search, get, counts, `_cat`, monitoring, scroll and point-in-time handling;
  * `write` — `read` plus document writes (index, bulk, update, delete, by-query, refresh);
  * `admin` — everything: index and alias management, mappings, settings, snapshots, cluster APIs.
* `RYNTAR_PASSWORD` (or `RYNTAR_PASSWORD_FILE`): password of the built-in `elastic` user with the `admin` role,
  the same convention as the Elasticsearch image.

Clients authenticate the way Elasticsearch clients do: `Authorization: Basic base64(name:secret)`
(`Username` / `Password` in the official clients) or `Authorization: ApiKey base64(name:secret)` (`APIKey`).
Missing or wrong credentials give 401 `security_exception` with `WWW-Authenticate`; a role that does not cover
the request gives 403. An endpoint the server does not classify requires `admin`.

`GET /_health/live` and `GET /_health/ready` are always open — they carry no data and are what the Kubernetes
probes use. `/_prometheus/metrics` requires the `read` role when credentials are configured.

## Files named in analysis settings

`synonyms_path`, `user_dictionary` and the like read files of the directory given with `--path-conf` /
`RYNTAR_PATH_CONF` (`path_conf` of `Config` in a program that embeds the server), and nothing without it. Absolute paths, `..`, links that leave the directory and anything but
regular files are refused; a file is at most 5 MiB, the files of an index 10 MiB. Any client that may call
`_analyze` can learn words of these files, so the directory must hold word lists only, never credentials. See
"Files with words" in [compatibility.md](compatibility.md).

## Destructive operations

`DELETE /<expression>` refuses wildcards and `_all` (Elasticsearch `action.destructive_requires_name`, default
true). `RYNTAR_DESTRUCTIVE_REQUIRES_NAME=false` (Helm: `destructiveRequiresName: false`) restores deletion by
pattern.

## Snapshot repositories

A client that may register repositories (role `admin`) makes the server read and write files and call other hosts,
so where it may do that is set by the operator (in a program that embeds the server: `path_repo`, `gcs_endpoints`
and `s3_endpoints` of `Config`; the credentials come from the environment there too):

* `fs`: only below the directories of `--path-repo` / `RYNTAR_PATH_REPO` (comma-separated). None by default.
* `gcs`: only Google's endpoint and those of `--gcs-endpoints` / `RYNTAR_GCS_ENDPOINTS`.
* `s3`: only Amazon's endpoints, the endpoint the operator gave to the client (below) and those of
  `--s3-endpoints` / `RYNTAR_S3_ENDPOINTS` (`https://host:port`, comma-separated). HTTPS certificates are checked
  against the built-in list of authorities; `http://` works for endpoints listed by the operator.

**S3 credentials** come from the environment of the server or from files, per client name (the `client` setting of a
repository, `default` if there is none). Every node of a cluster needs them.

| variable | |
|---|---|
| `RYNTAR_S3_CLIENT_<NAME>_ACCESS_KEY`, `..._SECRET_KEY`, `..._SESSION_TOKEN` | the credentials; with `_FILE` appended the variable names a file that holds the value (a mounted secret; read again within a minute after a change) |
| `RYNTAR_S3_CLIENT_<NAME>_ENDPOINT`, `..._REGION`, `..._PATH_STYLE_ACCESS` | where the client connects; a repository may say otherwise within the limits above |
| `RYNTAR_S3_CLIENT_<NAME>_READ_TIMEOUT`, `..._MAX_RETRIES` | how long to wait for an answer, how often to repeat a request |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION` | used for the client `default` when it has none of its own |

`<NAME>` is the client name in upper case with `-` as `_`. Credentials in repository settings (`access_key`,
`secret_key` and the like) are refused, because settings are returned to every client and stored in the cluster
state. Credentials are not logged and not part of any answer; requests are signed (Signature Version 4), the secret
itself is never sent. Bodies of `_snapshot` requests do not go into the slow log.

What a repository contains is treated as untrusted on restore: names, counts and sizes are checked before anything
is written, and every file against the CRC-32 recorded when it was copied. That finds damage, not forgery: whoever
can write into the repository can change what a restore brings back. Files are stored as they are, without
encryption by ryntar (`server_side_encryption` asks S3 to encrypt them).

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
