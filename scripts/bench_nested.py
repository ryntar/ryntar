#!/usr/bin/env python3
"""Nested benchmark: index N documents with nested objects, then time nested queries, aggregations and sorts.

usage: bench_nested.py [--url http://127.0.0.1:9200] [--docs 100000] [--items 5] [--queries 50] [--shards 1]
                       [--keep]

Run it against a release build. The index `nested_bench` is created, measured and deleted (`--keep` leaves it).
Every document has up to `--items` nested objects (`items`), each with up to three objects of a second level
(`items.parts`). Documents are sent in bulks of 1000, so the client stays small. The first request of each
kind is not timed (it builds the text indices and loads the columns of the nested tables).
"""
import argparse, json, random, time, urllib.request

WORDS = "red green blue fast slow small large round square metal wood glass soft hard cold warm".split()


def call(url, method, path, body=None, ndjson=False):
    data = body.encode() if isinstance(body, str) else (json.dumps(body).encode() if body is not None else None)
    headers = {"content-type": "application/x-ndjson" if ndjson else "application/json"}
    req = urllib.request.Request(url + path, data=data, method=method, headers=headers)
    with urllib.request.urlopen(req, timeout=600) as f:
        return json.loads(f.read())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:9200")
    ap.add_argument("--docs", type=int, default=100_000)
    ap.add_argument("--items", type=int, default=5)
    ap.add_argument("--queries", type=int, default=50)
    ap.add_argument("--shards", type=int, default=1)
    ap.add_argument("--keep", action="store_true")
    a = ap.parse_args()
    rnd = random.Random(1)
    text = lambda n: " ".join(rnd.choice(WORDS) for _ in range(n))
    try:
        call(a.url, "DELETE", "/nested_bench")
    except Exception:
        pass
    call(a.url, "PUT", "/nested_bench", {
        "settings": {"number_of_shards": a.shards, "number_of_replicas": 0, "refresh_interval": "-1"},
        "mappings": {"properties": {
            "tag": {"type": "keyword"}, "num": {"type": "integer"},
            "items": {"type": "nested", "properties": {
                "name": {"type": "text"}, "sku": {"type": "keyword"}, "qty": {"type": "integer"},
                "price": {"type": "float"},
                "parts": {"type": "nested", "properties": {"code": {"type": "keyword"}, "w": {"type": "long"}}}}}}}})

    def item():
        parts = [{"code": "c%d" % rnd.randint(0, 49), "w": rnd.randint(1, 1000)} for _ in range(rnd.randint(0, 3))]
        return {"name": text(rnd.randint(2, 6)), "sku": "s%d" % rnd.randint(0, 999), "qty": rnd.randint(1, 100),
                "price": round(rnd.uniform(1, 500), 2), "parts": parts}

    t0 = time.time()
    objects = 0
    for start in range(0, a.docs, 1000):
        lines = []
        for i in range(start, min(start + 1000, a.docs)):
            items = [item() for _ in range(rnd.randint(0, a.items))]
            objects += len(items) + sum(len(it["parts"]) for it in items)
            lines.append(json.dumps({"index": {"_id": str(i)}}))
            lines.append(json.dumps({"tag": "t%d" % rnd.randint(0, 19), "num": rnd.randint(0, 1000), "items": items}))
        r = call(a.url, "POST", "/nested_bench/_bulk", "\n".join(lines) + "\n", ndjson=True)
        if r.get("errors"):
            raise SystemExit("bulk errors: %s" % json.dumps(r)[:500])
    call(a.url, "POST", "/nested_bench/_refresh")
    indexed = time.time() - t0
    print(f"indexed {a.docs} documents with {objects} nested objects in {indexed:.1f}s "
          f"({a.docs / indexed:.0f} docs/s)")
    call(a.url, "POST", "/nested_bench/_forcemerge?max_num_segments=1")

    nested = lambda path, q, **kw: {"nested": dict({"path": path, "query": q}, **kw)}
    sku = lambda: "s%d" % rnd.randint(0, 999)
    cases = {
        "nested term (filter)": lambda: {"size": 10, "_source": False, "track_total_hits": True, "query": {"bool": {"filter": [
            nested("items", {"bool": {"must": [{"term": {"items.sku": sku()}}, {"range": {"items.qty": {"gte": 50}}}]}})]}}},
        "nested match (scored, avg)": lambda: {"size": 10, "_source": False, "query": nested("items", {"match": {"items.name": text(2)}})},
        "nested match (scored, max)": lambda: {"size": 10, "_source": False, "query": nested("items", {"match": {"items.name": text(2)}}, score_mode="max")},
        "nested in nested": lambda: {"size": 10, "_source": False, "query": nested("items", {"bool": {"must": [
            {"range": {"items.qty": {"gte": 30}}}, nested("items.parts", {"term": {"items.parts.code": "c%d" % rnd.randint(0, 49)}})]}})},
        "nested with inner_hits": lambda: {"size": 10, "_source": False, "query": nested("items", {"match": {"items.name": text(2)}}, inner_hits={"size": 3})},
        "must_not nested": lambda: {"size": 10, "_source": False, "track_total_hits": True, "query": {"bool": {"must_not": [nested("items", {"range": {"items.qty": {"lt": 90}}})]}}},
        "nested agg: terms + avg": lambda: {"size": 0, "aggs": {"n": {"nested": {"path": "items"}, "aggs": {
            "sku": {"terms": {"field": "items.sku", "size": 10}, "aggs": {"p": {"avg": {"field": "items.price"}}}}}}}},
        "nested agg: stats under tag": lambda: {"size": 0, "query": {"range": {"num": {"gte": rnd.randint(0, 500)}}}, "aggs": {"t": {"terms": {"field": "tag"}, "aggs": {
            "n": {"nested": {"path": "items"}, "aggs": {"q": {"stats": {"field": "items.qty"}}}}}}}},
        "nested agg: reverse_nested": lambda: {"size": 0, "aggs": {"n": {"nested": {"path": "items.parts"}, "aggs": {
            "code": {"terms": {"field": "items.parts.code", "size": 10}, "aggs": {"docs": {"reverse_nested": {}}}}}}}},
        "nested sort (min price)": lambda: {"size": 10, "_source": False, "query": {"term": {"tag": "t%d" % rnd.randint(0, 19)}},
                                             "sort": [{"items.price": {"order": "asc", "nested": {"path": "items"}}}]},
        "nested sort (filtered sum)": lambda: {"size": 10, "_source": False, "sort": [{"items.qty": {"order": "desc", "mode": "sum",
                                               "nested": {"path": "items", "filter": {"range": {"items.price": {"lt": 100}}}}}}]},
        "root query (no nested)": lambda: {"size": 10, "_source": False, "query": {"bool": {"filter": [{"term": {"tag": "t%d" % rnd.randint(0, 19)}}, {"range": {"num": {"gte": 500}}}]}},
                                           "aggs": {"t": {"terms": {"field": "tag"}}}},
    }
    print(f"{'request':32} {'median ms':>10} {'p90 ms':>10}")
    for name, make in cases.items():
        call(a.url, "POST", "/nested_bench/_search?request_cache=false", make())
        times = []
        for _ in range(a.queries):
            body = make()
            t = time.perf_counter()
            call(a.url, "POST", "/nested_bench/_search?request_cache=false", body)
            times.append((time.perf_counter() - t) * 1000)
        times.sort()
        print(f"{name:32} {times[len(times) // 2]:10.2f} {times[int(len(times) * 0.9)]:10.2f}")
    if not a.keep:
        call(a.url, "DELETE", "/nested_bench")


if __name__ == "__main__":
    main()
