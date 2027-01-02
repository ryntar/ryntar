# Security model

## Network exposure

`ryntar-server` listens on `127.0.0.1:9200` unless `--http-addr` / `RYNTAR_HTTP_ADDR` says otherwise (the
container images and the Helm chart pass `0.0.0.0:9200` explicitly). Opening the client API on a non-loopback
address without credentials logs a warning at startup.

The Helm chart ships a `NetworkPolicy` (on by default): the database port accepts traffic from other ryntar
pods, from the peers listed in `networkPolicy.clients` (pods of the release namespace when the list is
empty) and from those of `networkPolicy.metrics` (the namespace `monitoring`; the metrics are on the same port, so with
`auth.disabled` these pods can do everything). The chart does not install without `auth.existingSecret` or
`auth.disabled=true`. The client `Service` is `ClusterIP` by default.

## What a release is made of

The release workflow signs who built its files and its image, from 1.7 on. To check one that was downloaded, or the image:

```bash
gh attestation verify ryntar-server-1.7.0-linux-x86_64-musl.tar.gz -R ryntar/ryntar
gh attestation verify oci://docker.io/ryntar/ryntar:1.7.0 -R ryntar/ryntar
```

The attestation is not a condition of a release: if GitHub could not make it, the release is there without one, and the
command says that it finds none. `SHA256SUMS` is always there; it shows that a download is whole, not who made it.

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

The secret authenticates peers; it does not encrypt the wire. On a network you do not trust, turn on TLS (below) or
run the cluster over an encrypted transport (service-mesh mTLS, WireGuard).

## TLS

Off by default. With a certificate the port speaks HTTPS only (HTTP/1.1 over TLS 1.2 or 1.3); there is no second
plain port for it. The Redis port (`--kv-addr`, off by default) has no TLS: passwords and data go over it in clear, also
between the nodes (see [kv.md](kv.md)). Who signs in there needs the role `read` at least, and after ten wrong passwords the
connection is closed. Its files in `<data dir>/kv` are for the user of the server alone (mode 600, the
directory 700).

| flag | variable | |
|---|---|---|
| `--tls-cert` | `RYNTAR_TLS_CERT` | PEM file with the certificate of the server, followed by the intermediate ones |
| `--tls-key` | `RYNTAR_TLS_KEY` | PEM file with its private key (PKCS#8, PKCS#1 or SEC1, not encrypted) |
| `--tls-client-ca` | `RYNTAR_TLS_CLIENT_CA` | optional: only clients with a certificate of these authorities may connect |
| `--tls-ca` | `RYNTAR_TLS_CA` | the authorities of the certificates of the other nodes; required in cluster mode |

A program that embeds the server sets `Config.tls`.

* The server does not start if a file is missing, cannot be read or is not PEM, if the key is encrypted or belongs to
  another certificate, or if the certificate is expired or not yet valid. The message names the file, never its
  contents.
* The files are looked at every 10 seconds. A changed certificate is used for new connections, without a restart;
  what cannot be used is logged once and the old one stays. Renew by replacing the files (rename over them, or a
  mounted Kubernetes secret). From 14 days before the end of a certificate on, and after it, the log says so once a day;
  the metric `ryntar_tls_certificate_expires_seconds` is its end as Unix time.
* A handshake has 10 seconds (or `--http-header-timeout-s`, if that is less), runs on the thread of its connection,
  and the connection counts towards the limit of connections from its first byte: a client that stalls does not keep
  others waiting. Failures are counted in `ryntar_tls_handshake_failures_total` and logged at `debug`.
* A client certificate admits to the connection. Who the client is and what it may do is still decided by its
  credentials, if there are any. The probes of Kubernetes have no certificate, so they fail with `--tls-client-ca`.
* **Between nodes**: with a certificate, all `/_internal/` traffic uses TLS too. Each node checks the certificate of
  the other against `--tls-ca` and the host name in `--advertise` / `--masters`, so certificates have to name those
  hosts, and presents its own certificate where `--tls-client-ca` is set. A cluster cannot run with TLS on some nodes
  only: turn it on with a restart of all nodes. The cluster secret stays mandatory.
* Implementation: rustls with the `ring` provider (no OpenSSL). HTTP/2 is not offered, as Elasticsearch does not
  either.
* Helm: `tls.existingSecret` names a Secret with `tls.crt`, `tls.key` and `ca.crt`.

## Client authentication

Optional. Without credentials the client API is open — the same as Elasticsearch with security disabled.

* `--auth-file` / `RYNTAR_AUTH_FILE`: one `name:role:secret` per line, `#` comments. Roles, each includes the ones
  before it:
  * `none` — nothing outside of the indices it has rights on;
  * `monitor` — the cluster as a whole, without documents: `GET /`, health, nodes, statistics, tasks, index templates,
    `_cluster/settings`;
  * `read` — search, get, counts, `_cat`, monitoring, scroll and point-in-time handling;
  * `write` — `read` plus document writes (index, bulk, update, delete, by-query, refresh); a write may create its
    index;
  * `admin` — everything: index and alias management, mappings, settings, snapshots, cluster APIs.
  A blank beside a name or at the end of a secret is an error at the start: nobody could log in with it.
  The file is read once, at the start: after a change of it the nodes have to be restarted (with the Helm chart: change
  `podAnnotations`). Users that come and go are better kept in the database, see below.
* `RYNTAR_PASSWORD` (or `RYNTAR_PASSWORD_FILE`): password of the built-in `elastic` user with the `admin` role,
  the same convention as the Elasticsearch image.

Clients authenticate the way Elasticsearch clients do: `Authorization: Basic base64(name:secret)`
(`Username` / `Password` in the official clients) or `Authorization: ApiKey base64(name:secret)` (`APIKey`).
Missing or wrong credentials give 401 `security_exception` with `WWW-Authenticate`; a role that does not cover
the request gives 403. An endpoint the server does not classify requires `admin`.

### Roles on some indices

The role field may hold several parts separated by `;`. A part `role` holds everywhere (at most one; none means
`none`), a part `role=pattern,pattern` on the names that match (`*` any characters, `?` one; `read`, `write` and
`admin` only). A name gets the strongest of the roles that match it.

```
shop:monitor;write=orders-*,customers;read=catalog:...
reports:read=*-public:...
dashboard:read;write=dashboard-state:...
```

Give a client `monitor` too if it calls `GET /` (`info()` and `ping()` of the official clients) or `_cat/indices`: as in
Elasticsearch these are refused without a right on the cluster.

Files with one role per line mean what they meant. Servers before 1.1 refuse a line with index roles.

A program that embeds the server writes `Credential::new(name, secret, Role::None).on(Role::Read, ["catalog"])`. The
`Database` of a request has the permissions of its client. A route needs its role everywhere, so for clients with
index roles register it with `Role::None` and let the database decide.

What a credential without its role everywhere may do, as in Elasticsearch:

* **Names are checked as they are written.** A permission on an alias gives the documents its filter shows, not the
  index behind it, by search and by id: a document the filter hides is refused with 403 (Elasticsearch ignores the
  filter for requests by id); one on an index does not cover an alias by another name. An exclusion (`*,-secret`) takes the name
  away, not an alias that leads to it. Backing indices of a data stream follow
  the name of the stream.
* **Wildcards, `_all` and no index** mean the permitted names they match, and nothing is no error. A name without
  permission is answered with 403 `security_exception`, whether or not it exists; with `ignore_unavailable=true` it is
  left out. A client without the right on any index gets 403 also for a wildcard.
* **Names in bodies** are checked the same way: `_msearch`, `_mget`, `_reindex`, the actions of `_aliases` and of
  `_data_stream/_modify` (its streams and its indices), aliases of a new index, `terms` lookup, `more_like_this`, `percolate`, `indexed_shape`, ES|QL, SQL, EQL. In `_bulk` each item is
  checked by the index it goes to after the pipelines, and refused alone.
* The `term` and `phrase` suggesters read the words of whole indices: through an alias with a filter they are refused to
  a client without a right on the index behind it.
* For ES|QL and SQL an index that may not be read does not exist (400 `Unknown index`); a `more_like_this` document
  that may not be read is ignored.
* `_cat/indices`, `_cat/shards` and `_cat/segments` need `monitor` as well. They, `_stats`, `_mapping`, `_resolve/index`, `_data_stream`, `_alias` and the like list
  permitted names only.
* **Scrolls and points in time** belong to the credential that opened them, for every credential: another one gets 404.
  In a cluster, where the id holds the context, it carries a mark made with the cluster secret.
* **What is not about single indices** needs its role everywhere: changes of templates, pipelines, stored scripts, lifecycle
  policies, snapshots and restore (a snapshot holds the indices of everyone), `_cluster/state`. Health, nodes, tasks,
  templates (reading) and statistics need `monitor`.
* An endpoint the server does not classify is refused; a test fails when the router has one that is not classified.

Differences from Elasticsearch: the roles are fixed sets instead of single privileges (`read` includes the metadata and
statistics of an index, which are `view_index_metadata` and `monitor` there); `_cluster/state` is not open to
`monitor`; `_search_shards`, `_eql` and the source of a `_reindex` answer 403 for an index without permission, where
Elasticsearch answers with an empty list or 404; there is no security by field or document
(use an alias with a filter).

### Roles and users of the API

With client authentication on, an administrator of the credentials file can keep roles and users in the database, with
the requests of Elasticsearch: `_security/role/{name}` and `_security/user/{name}` (`PUT`, `POST`, `GET`, `DELETE`),
`_security/user/{name}/_password`, `_enable`, `_disable`, `_security/_authenticate`,
`_security/user/_has_privileges` and `_privileges`, `_security/_query/role` and `_query/user`; `POST` and `DELETE
/_security/role` change many roles at once, each for itself. Applications such as
Kibana also keep their privileges (`_security/privilege`) and the profiles of their users (`_security/profile`) here.
Without client authentication these paths do not exist.

* Passwords are kept as PBKDF2-HMAC-SHA256 with 10,000 iterations and a salt of their own, are never returned or
  logged, and have at least 6 characters. Names of the credentials file cannot be taken.
* The privileges of a role are turned into the rights of this server (see above), with one exception never into more than
  Elasticsearch would allow (`write` together with `read` may create an index by writing to it, which takes
  `auto_configure` or `create_index` there): cluster `monitor` and up — monitoring, index `read` — reading, `write` together with `read` — reading and
  writing, `all` on indices — their administration, cluster `all` with index `all` on `*` (or the role `superuser`) —
  administration. A privilege with no right of its own here gives nothing: `write` without `read` is an example.
  `_has_privileges` answers by the privileges as they are written in the roles, with Elasticsearch's table of which
  privilege includes which, also for names of actions (`indices:data/read/search`) and for the privileges of
  applications. These give rights in the application only, never on this server.
* The reserved roles are `superuser` and `kibana_admin`. A role `kibana_admin` that was made before 1.4, when the name was
  free, keeps its rights: they are added to those of the reserved one, the log tells of it once, and `DELETE
  _security/role/kibana_admin` takes the old one away. The users of the credentials file have the roles of that file.
* A profile is made when an application signs a user in (`_security/profile/_activate`, for administrators); its data is
  at most 1 MB.
* An asynchronous search and its result belong to the user who sent it; for another they do not exist (404).
* Role mappings (`_security/role_mapping/{name}`) can be stored, and nothing reads them: they give roles to the users of
  outside realms (LDAP, SAML, Kerberos, PKI ..), which this server has not. A TLS client certificate lets a client
  connect and makes nobody a user. Give a user his roles with `_security/user`.
* `_security/role/{names}/_clear_cache` and those of `realm`, `privilege`, `api_key` and the tokens of service accounts
  answer as in Elasticsearch. There is nothing to clear: what is changed or deleted counts from the next request on.
* Refused: field and document level security, index names given as regular expressions, realms other than these users.
  Tokens (`_security/oauth2/token`) are answered as by an Elasticsearch where they are turned off. `run_as` is kept with
  a role and has no effect.

### API keys

A program can have a credential of its own instead of the password of a user: `POST /_security/api_key` makes a key, and
the program sends `Authorization: ApiKey <encoded>`. The requests are those of Elasticsearch: `_security/api_key`
(`POST`, `PUT`, `GET`, `DELETE`), `_security/api_key/{id}` (`PUT`), `_bulk_update`, `grant`, `clone`, `{ids}/_clear_cache`
and `_security/_query/api_key`.

```json
POST /_security/api_key
{"name": "shop", "expiration": "90d",
 "role_descriptors": {"shop": {"indices": [{"names": ["products*"], "privileges": ["read"]}]}}}
```

* A key may do what both its `role_descriptors` and its owner may, as the owner was when the key was made or changed last;
  without `role_descriptors`, what the owner may. It works on when the owner is disabled or deleted, as in Elasticsearch:
  invalidate the keys of who leaves (`DELETE /_security/api_key` with `username` and `realm_name`).
* The secret (128 random bits) is shown once. The server keeps its hash with SHA-256 and a salt of its own.
* An invalidated or expired key is refused from the next request on; in a cluster, on a node that is behind the others, a
  moment later. A node that is cut off from the masters goes on taking a key that was revoked meanwhile until it is
  connected again: shut off such a node when a key has leaked. A week after its end it is removed when another key is made, and earlier if that key needs the room.
* Every user of the credentials file and of the API can own keys. Who may manage which is decided by the cluster
  privileges `manage_own_api_key`, `manage_api_key`, `read_security`, `grant_api_key` and `clone_api_key`, as in
  Elasticsearch. An administrator of the credentials file has them all; the other roles of that file have none.
* All keys together take at most 64 MiB, or a tenth of the memory limit if that is less, those of one user three
  quarters of that; one takes at most 1 MiB.
* Refused: `restriction`, `remote_indices` and `remote_cluster` in `role_descriptors`, `run_as` of a grant, keys for
  other clusters (`_security/cross_cluster/api_key`, which need a paid licence in Elasticsearch).
* The Redis protocol does not take API keys; `/_kv` and `/_queue` take them, with the rights of the key.

### Service accounts

Kibana, the Fleet server and the other programs that belong to Elasticsearch can sign in as the service accounts it has
for them, without a user and a password: `elastic/kibana`, `elastic/fleet-server`, `elastic/fleet-server-remote`,
`elastic/auto-ops` (`GET /_security/service` tells all of them and their roles). An administrator makes a token,

```
POST /_security/service/elastic/kibana/credential/token/kibana-1
```

and the program sends it as `Authorization: Bearer <value>` (`elasticsearch.serviceAccountToken` in `kibana.yml`; not tried with Kibana itself yet).
`GET /_security/service/elastic/kibana/credential` names the tokens, `DELETE .../credential/token/{name}` ends one.

* The secret (128 random bits) is shown once. The server keeps its hash with SHA-256 and a salt of its own, and logs
  neither.
* A deleted token is refused from the next request on; in a cluster it is with it as with an API key that is invalidated
  (see above). A token does not expire. API keys the account has made stay good when its token is deleted.
* Tokens are made, named and deleted by administrators only.
* The role of an account is turned into rights as any role is (see above). Beyond these an account may use what its
  cluster privileges name one by one: templates of indices and components, pipelines, lifecycle policies, enrich policies,
  inference endpoints, stored scripts, `_tasks/_cancel`, profiles, and the privileges of the applications that its role
  names (`kibana-*`). Three are narrower than in Elasticsearch: a lifecycle policy that is in use is changed only by an
  account that has `all` on the indices that use it, an enrich policy is made only over indices the account may read, and
  transforms need the role `admin` to be changed (to see them `monitor` is enough).
* What two accounts have in Elasticsearch and not here: `elastic/fleet-server` and `elastic/fleet-server-remote` may write
  to `logs-*`, `metrics-*` and `traces-*` and not read them, and `write` without `read` gives nothing here, so a Fleet
  server cannot store its data with such a token; `elastic/auto-ops` may see the numbers of every index, which here takes
  the right to read it.
* An API key of an account has the rights its roles are turned into, without what the account may use beyond them.
* Privileges on what this server has not (Fleet secrets, connectors, other clusters) are told by `GET
  /_security/service` and `_privileges`, and have no effect.
* An account is not the user of the same name, if there is one: neither sees the searches or the keys of the other.

### Open endpoints

`GET /_health/live` and `GET /_health/ready` are always open — they carry no data and are what the Kubernetes
probes use. `/_prometheus/metrics` requires the `monitor` role when credentials are configured (it names all indices).
A Prometheus that finds the pods by their annotations sends no credentials: give it a scrape job of its own,

```yaml
- job_name: ryntar
  metrics_path: /_prometheus/metrics
  basic_auth: {username: prometheus, password_file: /etc/prometheus/ryntar-password}  # prometheus:monitor:<secret>
  kubernetes_sd_configs: [{role: pod}]
  relabel_configs:
    - {source_labels: [__meta_kubernetes_pod_label_app], regex: ryntar, action: keep}
    - {source_labels: [__meta_kubernetes_pod_container_port_name], regex: http, action: keep}
```

or, with the Prometheus Operator, `metrics.serviceMonitor=true` and `metrics.existingSecret` of the Helm chart.

`/_dashboard` requires the `monitor` role as well. The browser asks for the name and the password by itself. The page shows
the names of the indices and nodes, numbers and what is running, no documents and no queries, and it changes nothing. To
whoever may not see it the browser shows a page that says so, with a link to `/_dashboard/sign-in`, where it asks for another
name.

### Failed requests in the log

A request that fails with a 5xx status leaves a warning in the log: method, path (shortened), status, type and reason of the
error, at most one line in a second with the number of those left out. Names of indices and ids of documents may be in the
path, and the reason may name them; the body of the request is not written down.

### Calls from web pages

A browser sends requests to `localhost` for any page that asks it to. `/_mcp`, `/_kv` and `/_queue` therefore refuse
requests with an `Origin` that is not the server's own (403). `--allowed-origins` / `RYNTAR_ALLOWED_ORIGINS` names
others, comma-separated: `https://app.example`. A server that listens on `127.0.0.1` without
users also refuses them under a name that is not one of this machine (a page can point its own name there and read the
answer): behind a proxy that passes its public name on, name that site here. A server without users on any other address does not
check the name: whoever reaches it, a page in such a browser too, reads `/_kv` with `GET`, and the Elasticsearch API,
which like Elasticsearch itself looks at no name, on every address. Configure users where that matters. `/_mcp` takes `POST` with `content-type: application/json` only (415).

## Files named in analysis settings

`synonyms_path`, `user_dictionary` and the like read files of the directory given with `--path-conf` /
`RYNTAR_PATH_CONF` (`path_conf` of `Config` in a program that embeds the server), and nothing without it. Absolute paths, `..`, links that leave the directory and anything but
regular files are refused; a file is at most 5 MiB, the files of an index 10 MiB. Any client that may call
`_analyze` can learn words of these files, so the directory must hold word lists only, never credentials. See
"Files with words" in [compatibility.md](compatibility.md).

The same directory holds regex files of the `user_agent` processor (`ingest-user-agent/*.yml`) and databases of the
`geoip` and `ip_location` processors (`ingest-geoip/*.mmdb`, or those of `--geoip-dir` / `RYNTAR_GEOIP_DIR`). A pipeline names a
file by its name only, never by a path. Databases are read as data that may be damaged or hostile: each place is checked,
and a record has limits in values, bytes and depth. Whoever may write through a pipeline, or simulate one, can read what they say.

## Files in the processor `attachment`

PDF and office files come from people nobody knows, and reading them is much code. The server does not do it itself: each file goes
through a pipe to a process of its own, the same program started as `ryntar-server read-file`. It gets no environment, no
data directory, no secret and no argument from the document; it has a limit of memory and of time, and what it answers is
checked. A program that has the server as a library names such a program in `Config::read_files_with`; without it files are read in
its own process, where only the reading of a PDF ends when its time is over. The reading code is Rust without `unsafe` of its own.

## Policies of enrichment

Making, running and deleting a policy (`_enrich/policy`) needs `admin`. A run copies the match field and the fields the policy names,
of the documents its `query` finds, into the index `.enrich-<policy>-...`, as far as who runs it may read them; an alias with a filter
gives what the filter shows. From then on these fields are readable by whoever may write through a pipeline that uses the policy,
or simulate one, without a right on the source or on the index of the policy: name only fields that may be seen. The index
itself needs a right as every other.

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
itself is never sent. Bodies of `_snapshot`, `_security`, `_reindex`, `_ingest`, `_kv`, `_queue` and `_mcp` requests do
not go into the slow log.

For `gcs` the token is read from the file of `GCS_TOKEN_FILE` (again after 5 minutes), else from `GCS_TOKEN`, else asked of
the metadata server of the machine. `STORAGE_EMULATOR_HOST` names an emulator; it never gets a token.

**Other clusters** (`_reindex` with `source.remote`): a client that may write makes the server call another host, so the
operator names them: `--reindex-remote-whitelist` / `RYNTAR_REINDEX_REMOTE_WHITELIST` (`host:port`, comma-separated, `*` for
any characters; `Config::reindex_remote_whitelist`). None by default, and an entry that allows every address is refused at
the start. Every node that gets such requests needs it. Redirects are not followed, the address may hold nothing but scheme,
host, port and path, and an answer is limited in size. `--reindex-ssl-ca` / `RYNTAR_REINDEX_SSL_CA` names a PEM file with the
authorities that signed the certificates of these clusters (`http_ca.crt` of Elasticsearch); there is no way to leave the
check out. The file is read when the server starts: restart it after a change.
The credentials of the request are neither kept nor shown in tasks or errors. Over `http://` they
go unencrypted.

What a repository contains is treated as untrusted on restore: names, counts and sizes are checked before anything
is written, and every file against the CRC-32 recorded when it was copied. That finds damage, not forgery: whoever
can write into the repository can change what a restore brings back. Files are stored as they are, without
encryption by ryntar (`server_side_encryption` asks S3 to encrypt them).

## Inference services

An endpoint of `_inference` makes the server call an address that a request named, and send it the texts of documents. It calls only
hosts the operator names: `--inference-hosts` / `RYNTAR_INFERENCE_HOSTS` (`host:port`, comma-separated, `*` for any characters; `none` for no host, an empty value is an error);
`api.openai.com:443` by default, `none` for none. No redirect is followed, the answer is limited in size and checked, and at most half of
the requests the server works on may wait for services (the others get 429).

The `api_key` of an endpoint is never shown again. It is kept **in plain text** in the metadata of the server or the cluster, so
protect the data directory and the store; it is not in snapshots. Making, changing and asking an endpoint needs the role `admin`;
who may write to an index with a `semantic_text` field uses its endpoint without a right of their own, and so does who
searches with a `query_vector_builder`, as in Elasticsearch.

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

A client that sends `Expect: 100-continue` (libcurl does for bodies over 1 MiB) is asked to go on at once, or gets 413
before it has sent a body that is too large.

The HTTP parser is strict where leniency enables request smuggling behind a proxy: a header name followed by
whitespace, folded header lines, header and chunk lines that end with a bare LF, `Transfer-Encoding` other than
`chunked`, in HTTP/1.0 or together with `Content-Length`, and conflicting `Content-Length` values are rejected with 400 / 501.

A request with a long, chunked or compressed body is refused by its credentials before the body is read. At most 256
requests wait for the health of the cluster (`wait_for_status`) at a time; others get 429.
