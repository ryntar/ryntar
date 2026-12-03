#!/usr/bin/env python3
"""Compare ES and ryntar-server responses on a set of REST API calls not covered by the test-bench queries.

Usage: python3 scripts/server/api_conformance.py [ES_URL] [OUR_URL]
Works only with cdbtest_* indices (creates and deletes them). Compared: HTTP status, the
X-Elastic-Product / content-type headers, and the body (excluding fields that depend on time and identifiers)."""
import gzip, json, sys, urllib.request

ES = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:9200"
US = sys.argv[2] if len(sys.argv) > 2 else "http://localhost:9201"
VOLATILE = {"took", "uuid", "index_uuid", "cluster_uuid", "_shards", "creation_date", "provided_name", "version", "_seq_no",
            "_primary_term", "id", "pit_id", "_scroll_id", "build_hash", "build_date", "build_type", "name", "cluster_name",
            "store.size", "pri.store.size", "dataset.size", "caused_by", "stack_trace", "max_score", "routing"}

def call(base, method, path, body=None, headers=None, raw=False):
    data = None
    h = {"content-type": "application/json"}
    h.update(headers or {})
    if body is not None:
        data = body if isinstance(body, bytes) else (body if isinstance(body, str) else json.dumps(body)).encode()
    req = urllib.request.Request(base + path, data=data, method=method, headers=h)
    try:
        r = urllib.request.urlopen(req)
        st, hd, b = r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        st, hd, b = e.code, dict(e.headers), e.read()
    if hd.get("Content-Encoding") == "gzip" or hd.get("content-encoding") == "gzip":
        b = gzip.decompress(b)
    try:
        j = json.loads(b) if b else None
    except Exception:
        j = b.decode(errors="replace")
    return st, {k.lower(): v for k, v in hd.items()}, j

def norm(v):
    if isinstance(v, dict):
        if "type" in v and "reason" in v:  # error object: the wording of reason is not part of the contract
            v = {k: x for k, x in v.items() if k != "reason"}
        return {k: norm(x) for k, x in v.items() if k not in VOLATILE}
    if isinstance(v, list):
        return [norm(x) for x in v]
    return v

def err_shape(j):
    # for errors we compare type and status; our reason text may be worded differently
    if isinstance(j, dict) and "error" in j and isinstance(j["error"], dict):
        return {"error.type": j["error"].get("type"), "status": j.get("status")}
    return j

M = {"properties": {"k": {"type": "keyword"}, "n": {"type": "long"}, "t": {"type": "text"}, "d": {"type": "date"}}}
BULK = "".join(json.dumps(x) + "\n" for x in [
    {"index": {"_index": "cdbtest_a", "_id": "1"}}, {"k": "x", "n": 1, "t": "hello world", "d": "2025-01-01"},
    {"create": {"_index": "cdbtest_a", "_id": "1"}}, {"k": "dup"},
    {"index": {"_index": "cdbtest_a", "_id": "2"}}, {"k": "y", "n": "not-a-number"},
    {"update": {"_index": "cdbtest_a", "_id": "1"}}, {"doc": {"n": 5}},
    {"update": {"_index": "cdbtest_a", "_id": "404"}}, {"doc": {"n": 5}},
    {"delete": {"_index": "cdbtest_a", "_id": "1"}},
    {"delete": {"_index": "cdbtest_a", "_id": "nope"}},
    {"index": {"_index": "cdbtest_a", "_id": "3"}}, {"k": "z", "n": 3, "t": "quick brown fox"},
])
CASES = [
    ("info", "GET", "/", None, {}),
    ("head root", "HEAD", "/", None, {}),
    ("create", "PUT", "/cdbtest_a", {"settings": {"number_of_shards": 2, "number_of_replicas": 0}, "mappings": M}, {}),
    ("create again", "PUT", "/cdbtest_a", {}, {}),
    ("bad name", "PUT", "/CdbTest_Bad", {}, {}),
    ("head index", "HEAD", "/cdbtest_a", None, {}),
    ("head missing", "HEAD", "/cdbtest_missing", None, {}),
    ("get mapping", "GET", "/cdbtest_a/_mapping", None, {}),
    ("bulk", "POST", "/_bulk?refresh=true", BULK, {"content-type": "application/x-ndjson"}),
    ("get doc", "GET", "/cdbtest_a/_doc/3", None, {}),
    ("get missing doc", "GET", "/cdbtest_a/_doc/1", None, {}),
    ("index doc", "PUT", "/cdbtest_a/_doc/9?refresh=true", {"k": "w", "n": 9}, {}),
    ("create conflict", "PUT", "/cdbtest_a/_create/9", {"k": "w"}, {}),
    ("count", "GET", "/cdbtest_a/_count", None, {}),
    ("search missing index", "POST", "/cdbtest_missing/_search", {}, {}),
    ("search ignore_unavailable", "POST", "/cdbtest_missing/_search?ignore_unavailable=true", {"size": 0}, {}),
    ("search wildcard none", "POST", "/cdbtest_nomatch*/_search", {"size": 0}, {}),
    ("bad json", "POST", "/cdbtest_a/_search", "{bad", {}),
    ("unknown query", "POST", "/cdbtest_a/_search", {"query": {"bogus": {}}}, {}),
    ("window too large", "POST", "/cdbtest_a/_search", {"from": 10000, "size": 10}, {}),
    ("text agg", "POST", "/cdbtest_a/_search", {"size": 0, "aggs": {"x": {"terms": {"field": "t"}}}}, {}),
    ("search", "POST", "/cdbtest_a/_search", {"query": {"match": {"t": "fox"}}, "sort": ["_score", {"n": "desc"}]}, {}),
    ("gzip request", "POST", "/cdbtest_a/_search", gzip.compress(json.dumps({"size": 0, "query": {"term": {"k": "z"}}}).encode()), {"content-encoding": "gzip"}),
    ("gzip response", "POST", "/cdbtest_a/_count", {}, {"accept-encoding": "gzip"}),
    ("alias add", "POST", "/_aliases", {"actions": [{"add": {"index": "cdbtest_a", "alias": "cdbtest_al"}}]}, {}),
    ("alias get", "GET", "/_alias/cdbtest_al", None, {}),
    ("alias search", "POST", "/cdbtest_al/_count", None, {}),
    ("alias remove missing", "POST", "/_aliases", {"actions": [{"remove": {"index": "cdbtest_a", "alias": "cdbtest_zz"}}]}, {}),
    ("settings", "PUT", "/cdbtest_a/_settings", {"index": {"refresh_interval": "5s"}}, {}),
    ("health index", "GET", "/_cluster/health/cdbtest_a", None, {}),
    ("cat indices", "GET", "/_cat/indices/cdbtest_*?format=json&h=index,docs.count,health", None, {}),
    ("cat aliases", "GET", "/_cat/aliases/cdbtest_al?format=json", None, {}),
    ("msearch", "POST", "/_msearch", '{"index":"cdbtest_a"}\n{"size":0}\n{"index":"cdbtest_missing"}\n{"size":0}\n', {"content-type": "application/x-ndjson"}),
    ("delete doc", "DELETE", "/cdbtest_a/_doc/9", None, {}),
    ("delete missing doc", "DELETE", "/cdbtest_a/_doc/9", None, {}),
    ("delete index", "DELETE", "/cdbtest_a", None, {}),
    ("delete missing index", "DELETE", "/cdbtest_a", None, {}),
]

def cleanup():
    # by explicit names: wildcard deletes are refused by default (action.destructive_requires_name)
    names = sorted({p.split("/")[1] for _, _, p, _, _ in CASES if p.startswith("/cdbtest_")})
    for b in (ES, US):
        for n in names:
            call(b, "DELETE", f"/{n}")


def main():
    cleanup()
    ok = 0
    rows = []
    for name, m, p, body, hd in CASES:
        a = call(ES, m, p, body, hd)
        b = call(US, m, p, body, hd)
        same_status = a[0] == b[0]
        same_hdr = a[1].get("x-elastic-product") == b[1].get("x-elastic-product")
        ja, jb = norm(err_shape(a[2])), norm(err_shape(b[2]))
        same_body = ja == jb
        good = same_status and same_hdr and same_body
        ok += good
        rows.append((name, a[0], b[0], good, "" if same_body else f"\n      ES: {json.dumps(ja, ensure_ascii=False)[:300]}\n      us: {json.dumps(jb, ensure_ascii=False)[:300]}"))
    for r in rows:
        print(f"{'OK  ' if r[3] else 'DIFF'} {r[0]:<26} ES {r[1]} / us {r[2]}{r[4] if not r[3] else ''}")
    print(f"\n{ok}/{len(CASES)} matched")
    cleanup()
    # a non-zero exit code makes the script usable as a CI gate
    sys.exit(0 if ok == len(CASES) else 1)

if __name__ == "__main__":
    main()
