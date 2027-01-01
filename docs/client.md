# Writing a site on Rust with `rdb-client`

`rdb-client` (`crates/rdb-client`) is a small client for sites and services written in Rust. It does not
contain the database: a site stays a separate program that sends ordinary search requests over HTTP. What the
client adds is a cheap way to read the answers.

```
browser ──HTTP──▶ your site ──rdb-client──▶ Ryntar
```

In a cluster the site talks to the client service, that is to nodes with the `coordinator` role. A coordinator
receives the request, sends it to the data nodes that hold the index and merges their answers. The site does
not need to know which node holds what.

## In five minutes

Start a server (or use a cluster), then from the repository root:

```
cargo run -p rdb-client --example seed_demo         -- http://127.0.0.1:9200
cargo run -p rdb-client --example report_cities     -- http://127.0.0.1:9200 DE
cargo run -p rdb-client --example report_population -- http://127.0.0.1:9200
cargo run -p rdb-client --example site              -- http://127.0.0.1:9200
curl -H 'x-user: admin' http://127.0.0.1:8080/cities/DE
curl -H 'x-user: anna'  http://127.0.0.1:8080/population
```

| Example | What it shows |
|---|---|
| `seed_demo.rs` | creates the index `demo-cities` with ten cities; only there to give the others data |
| `report_cities.rs` | a list of documents, read page by page |
| `report_population.rs` | totals computed by the server |
| `site.rs` | a web service with two pages built on the same two patterns; start a real site from this file |

## A page of a site, step by step

Add to the site's `Cargo.toml`:

```toml
rdb-client = { path = "../ryntar/crates/rdb-client" }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

1. **One client for the whole site.** It keeps the connections open; clone it freely.

   ```rust
   let ryntar = rdb_client::Client::new("http://ryntar:9200")?;
   // with credentials: .basic_auth("site", "secret")
   ```

2. **A struct for one row**, with exactly the fields the page uses.

   ```rust
   #[derive(Deserialize)]
   struct City<'a> {
       #[serde(borrow)]
       name: Cow<'a, str>,
       population: u64,
   }
   ```

3. **The request**, in the Elasticsearch query language. Name the fields you need in `_source`.

   ```rust
   let request = json!({
       "query": {"term": {"country": "DE"}},
       "_source": ["name", "population"],
       "sort": [{"population": "desc"}],
       "size": 100
   });
   ```

4. **Send it and read the rows.**

   ```rust
   let resp = ryntar.search("demo-cities", &request).await?;
   let page: Page<City> = resp.hits()?;
   for hit in &page.hits {
       // hit.source.name, hit.source.population
   }
   ```

`page` borrows from `resp`, so keep `resp` alive while you use the rows.

## Rules for every page: `before`, `after`, `with`

A rule of the site that must hold on every page is written once, as a function registered on the client. The
site, its rules and the client are one program: the functions work on the same request and the same response
bytes the page sees, nothing is copied or sent between services.

```rust
let ryntar = Client::new(url)?
    .before(only_own_tenant)   // every search request, before it is sent
    .after(log_search);        // every search response, before the page sees it

fn only_own_tenant(call: &Call<'_>, body: &mut serde_json::Value) -> Result<(), Error> {
    let user = call.get::<User>().ok_or_else(|| Error::Rejected("no user".into()))?;
    if let Some(part) = rdb_client::beside_query(body) {
        return Err(Error::Rejected(format!("[{part}] is not open to users")));
    }
    let query = body.get("query").cloned().unwrap_or_else(|| json!({"match_all": {}}));
    body["query"] = json!({"bool": {"must": [query], "filter": [{"term": {"tenant": user.tenant}}]}});
    Ok(())
}
```

In a page, attach who is asking; the functions read it with `call.get::<User>()`:

```rust
let ryntar = ryntar.with(user);          // cheap: shares the connections and the functions
let resp = ryntar.search("orders", &request).await?;
```

- **`before`** may change the request or refuse it (`Error::Rejected`). This is where access rules belong: a
  filter added here means the other documents are never sent and totals are computed without them. Hiding a
  field is also done here, by setting `_source`. A filter in the `query` does not reach every part of a search:
  `knn`, `retriever`, `suggest` and a `global` aggregation look past it, and `runtime_mappings` may give the field of
  the filter other values. `beside_query` names such a part, so that it can be refused. Where users write whole
  searches of their own, an alias with a filter and an account that may read only the alias are the safer way
  ([security](security.md)).
- **`after`** reads the response as received (log, counters, audit) and may refuse it. It does not change it.
- **`on_error`** is told of every search that fails: refused by a function, without an answer, answered with an error, or
  a page of a `scan` that lacks shards. `after` sees none of them, so a log of every search needs both.
- **Changing rows** is an ordinary function over `Page<T>`, called where the rows are read:
  `page.hits.retain(|h| ...)`, or a loop that fills a computed field.
- The functions run on `search` and `scan` (for `scan`, `before` runs once and `after` on every page). They do
  not run on `Client::send`: a request sent that way is not checked by the rules.
- A rule that needs a user should refuse when there is none, as above: a page that forgot `with(user)` then
  fails instead of showing everything.

`examples/site.rs` has such functions: countries allowed per user, a cap on `size`, a log line for a search that was
answered and one for a search that failed.

## Totals

Let the server add up. Ask for no documents (`"size": 0`) and describe the result with one field per
aggregation name:

```rust
#[derive(Deserialize)]
struct Totals<'a> {
    #[serde(borrow)]
    by_country: Buckets<Country<'a>>,
}
#[derive(Deserialize)]
struct Country<'a> {
    #[serde(borrow)]
    key: Cow<'a, str>,
    doc_count: u64,
    people: Metric,
}

let totals: Totals = resp.aggs()?;
```

`Buckets<B>` is the result of `terms` and other bucket aggregations; `Metric` is the result of `sum`, `avg`,
`min`, `max`, `value_count`.

## Long lists

`scan` reads all matches page by page, so memory is one page however long the list is:

```rust
let mut pages = ryntar.scan("orders", request, 1000)?;
while let Some(resp) = pages.next().await? {
    let page: Page<Order> = resp.hits()?;
    // ...
}
```

The request needs a `sort` that ends with a field unique per document (an order number, a numeric id).
Sorting by `_id` is refused by the server, as in Elasticsearch.

Every page of `scan` sees the index as it is at that moment: a document whose sort values change between two pages may be
missed or come twice. `scan_frozen("orders", request, 1000, "1m").await?` reads all pages at one point in time instead.
The server keeps that state for the time given after each page and lets it go after the last; call `close()` when you stop
before the end.

## Four rules that keep a page fast

1. **Ask for a sensible `size`.** A list of fields in `_source` makes the response smaller, but the server then
   has to take every document apart: on a page of 1000 documents of about 300 bytes it was slower than sending
   them whole. Name fields when documents are large or the network is slow;
   otherwise let the struct skip what it does not need.
2. **Totals are computed by the server** (`aggs`), not by adding up documents in the site.
3. **Read into structs, not into `serde_json::Value`.** Fields the struct does not name are skipped without
   being built.
4. **Do not parse what you only pass on.** Use `&RawValue` as the row type or as a field: the bytes go to the
   browser as they came.

## Strings: `Cow<'a, str>`, not `&'a str`

`Cow<'a, str>` with `#[serde(borrow)]` points into the response when the JSON string has no escape sequences
and copies it only when it has (`\"`, `\n`, `\u00e9`). A plain `&'a str` fails on such a string.

## Errors

| `Error` | Meaning |
|---|---|
| `Http` | no connection, timeout |
| `Server { status, kind, reason }` | the server refused: `kind` is the Elasticsearch error type; `reason` includes the root cause |
| `Parse` | the response does not match your struct (a field is missing or has another type) |
| `Usage` | the call cannot work as written, e.g. `scan` without a `sort` |
| `Rejected` | a `before` or `after` function refused the request |
| `TooLarge` | the response is larger than the limit (512 MiB, or what `max_response` says) |

Mark a field that may be absent in a document as `Option<T>` or `#[serde(default)]`.

Limits of a call: 10 s to connect, 120 s for the whole request; `Client::with_http` takes a `reqwest::Client` with others.
`scan` fails with `Server` (503, `partial_result`) when a page lacks shards or timed out, instead of leaving documents
out, and so does `aggs`: totals that are too small look like any others. `Page::failed_shards` and `Page::timed_out` tell
the same of the hits of a search. An empty index expression, `.` and
`..` are `Usage`; `/`, `?`, `#`, `%` and spaces in one are escaped.

## What the client does not do

- It does not embed the database and does not read its files: every call is an HTTP request.
- It makes no users and keys: give it a name and a secret (`basic_auth`) or an API key of the server (`api_key`).
- It has typed helpers only for search. Everything else (`_bulk`, index creation, `_count`) goes through
  `Client::send(method, path, body, content_type)`, which returns the response bytes; `seed_demo.rs` shows it. What comes from outside goes into the path through
  `path_part`: `format!("/orders/_doc/{}", path_part(id)?)`. Without it an `id` of `../../other/_doc/1` names a document
  of another index.
- It does not ask for gzip. On the network between a site and its database compression costs more server
  time than it saves; put the site and the database in one network.
- HTTPS needs the `tls` feature of the crate.

## Trying it on a local Kubernetes

The chart is a file of each release as well, `ryntar-VERSION.tgz`: give its path or address to `helm install` in place of
`deploy/helm/ryntar`, and no copy of the repository is needed.

A one-node cluster (OrbStack, Docker Desktop) runs the chart with one master, because the chart never puts two
masters on one Kubernetes node:

```
helm install ryntar deploy/helm/ryntar -n ryntar-demo --create-namespace \
  --set master.replicas=1 --set data.replicas=2 --set data.roles=data \
  --set data.podAntiAffinity=preferred --set coordinator.replicas=1 \
  --set service.type=NodePort --set networkPolicy.enabled=false --set slowlogMs=0 \
  --set gcsEmulator.enabled=true --set auth.disabled=true
```

The client API is then at `http://localhost:30920`. `kubectl -n ryntar-demo logs -f deploy/ryntar-coordinator`
shows every request the examples send (`slowlogMs=0` logs all of them). This layout is for looking around: with
one master it has no fault tolerance.
