#!/usr/bin/env python3
"""The same scenarios for Elasticsearch: scripts/compare/es_run.py <index> [--rows N] [--doubles 30] [--url ...]
Timing is measured client-side over a keep-alive connection (HTTP + JSON included: that is the real cost of a request to ES).
Cold: POST /<index>/_cache/clear before the request (query caches, fielddata; the OS page cache is left untouched)."""
import sys, json, time, http.client, threading, urllib.parse
index = sys.argv[1]
arg = lambda n, d: sys.argv[sys.argv.index(n) + 1] if n in sys.argv else d
ROWS, DOUBLES, CLIENTS = int(arg("--rows", 10_000_000)), int(arg("--doubles", 30)), int(arg("--clients", 10))
u = urllib.parse.urlparse(arg("--url", "http://localhost:9200"))
h = lambda i: (i * 2654435761 + 12345) % 4294967296
m = lambda i: f"m{h(i) % DOUBLES:04d}"
owner = lambda i: f"DO_{h(i) % 200:04d}"
group = lambda i: f"G{h(i ^ 77) % 300:04d}"
pairs = max(DOUBLES // 2, 1)
src = lambda i: ["group_id", "data_owner_id", m(i+1), m(i+2), m(i+3), m(i+4)]
def ratio(p):
    a, b = f"m{2*p:04d}", f"m{(2*p+1) % DOUBLES:04d}"
    return f"(doc['{a}'].size()==0||doc['{b}'].size()==0||doc['{b}'].value==0?0:doc['{a}'].value/doc['{b}'].value)"
script = "+".join(ratio(p) for p in range(pairs))
def topn(filt, i):
    q = {"size": 50, "track_total_hits": True, "_source": src(i), "sort": [{m(i): {"order": "desc", "missing": "_last"}}, {"doc_key": "asc"}]}
    if filt: q["query"] = {"bool": {"filter": [filt]}}
    return ("POST", f"/{index}/_search", q)
SC = [
    ("topn: owner = X → sort double → 50", lambda i: topn({"term": {"data_owner_id": owner(i)}}, i), 1),
    ("topn: group = X (sort key) → sort → 50", lambda i: topn({"term": {"group_id": group(i)}}, i), 1),
    ("topn: no filter → sort double → 50", lambda i: topn(None, i), 2),
    ("agg: stats(double), all rows", lambda i: ("POST", f"/{index}/_search", {"size": 0, "aggs": {"s": {"stats": {"field": m(i)}}}}), 2),
    ("agg: stats × 4, owner = X", lambda i: ("POST", f"/{index}/_search", {"size": 0, "query": {"bool": {"filter": [{"term": {"data_owner_id": owner(i)}}]}}, "aggs": {f"s{k}": {"stats": {"field": m(i+k)}} for k in range(4)}}), 1),
    ("agg: group by owner (200), sum × 2", lambda i: ("POST", f"/{index}/_search", {"size": 0, "aggs": {"g": {"terms": {"field": "data_owner_id", "size": 300}, "aggs": {"a": {"sum": {"field": m(i)}}, "b": {"sum": {"field": m(i+1)}}}}}}), 8),
    ("agg: count_distinct(pcp_id), group = X", lambda i: ("POST", f"/{index}/_search", {"size": 0, "query": {"bool": {"filter": [{"term": {"group_id": group(i)}}]}}, "aggs": {"c": {"cardinality": {"field": "pcp_id"}}}}), 2),
    (f"expr: sum over {pairs} a/b ratios ({DOUBLES} columns), all rows", lambda i: ("POST", f"/{index}/_search", {"size": 0, "aggs": {"s": {"sum": {"script": {"source": script}}}}}), 200),
    ("row: get(key), whole row", lambda i: ("GET", f"/{index}/_doc/doc-{h(i * 13) % ROWS:010d}", None), 2),
]
def conn():
    return http.client.HTTPConnection(u.hostname, u.port, timeout=600)
def call(c, req):
    method, path, body = req
    t = time.perf_counter()
    c.request(method, path, body=json.dumps(body) if body is not None else None, headers={"Content-Type": "application/json"})
    r = c.getresponse(); data = r.read()
    if r.status >= 300: raise RuntimeError(data[:300])
    return (time.perf_counter() - t) * 1000
def q(v, p):
    v = sorted(v); return v[min(int(len(v) * p), len(v) - 1)] if v else float("nan")
only = arg("--only", None)
if "--no-request-cache" in sys.argv:  # compute every time, do not take a ready answer from the results cache
    SC = [(n, (lambda f: lambda i: (f(i)[0], f(i)[1] + ("?request_cache=false" if f(i)[1].endswith("_search") else ""), f(i)[2]))(f), w) for n, f, w in SC]
for name, mk, weight in SC:
    if only and only not in name: continue
    c = conn()
    n_warm, n_cold = max(2000 // weight, 10), max(30 // weight, 3)
    params = min(200, n_warm)
    cold = []
    for i in range(n_cold):
        call(c, ("POST", f"/{index}/_cache/clear", None)); cold.append(call(c, mk(i + 5000)))
    for i in range(params): call(c, mk(i))
    t0 = time.perf_counter(); warm = [call(c, mk(i % params)) for i in range(n_warm)]; qps1 = n_warm / (time.perf_counter() - t0)
    lat, stop = [], time.perf_counter() + 3
    def client(k):
        cc, i, mine = conn(), k * 7919, []
        while time.perf_counter() < stop:
            mine.append(call(cc, mk(i % params))); i += 1
        lat.extend(mine)
    ts = [threading.Thread(target=client, args=(k,)) for k in range(CLIENTS)]
    t0 = time.perf_counter(); [t.start() for t in ts]; [t.join() for t in ts]
    qpsn = len(lat) / (time.perf_counter() - t0)
    print(f"| {name} | {q(cold,.5):.2f} | {q(cold,.99):.2f} | {q(warm,.5):.3f} | {q(warm,.99):.3f} | {q(warm,.999):.3f} | {qps1:.0f} | {qpsn:.0f} | {q(lat,.99):.2f} |", flush=True)
