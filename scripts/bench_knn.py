#!/usr/bin/env python3
"""kNN benchmark: index N random vectors, then time kNN searches (unfiltered, filtered, hybrid).

usage: bench_knn.py [--url http://127.0.0.1:9200] [--docs 100000] [--dims 128] [--queries 100] [--k 10]
                    [--shards 1] [--similarity cosine] [--keep]

Run it against a release build. The index `knn_bench` is created, measured and deleted (`--keep` leaves it).
Documents are sent in bulks of 1000, so the client stays small; the server holds docs x dims x 4 bytes of
vectors per field in its structure cache while they are searched.
"""
import argparse, json, random, time, urllib.request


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
    ap.add_argument("--dims", type=int, default=128)
    ap.add_argument("--queries", type=int, default=100)
    ap.add_argument("--k", type=int, default=10)
    ap.add_argument("--shards", type=int, default=1)
    ap.add_argument("--similarity", default="cosine")
    ap.add_argument("--keep", action="store_true")
    a = ap.parse_args()
    rnd = random.Random(1)
    vec = lambda: [round(rnd.uniform(-1, 1), 4) for _ in range(a.dims)]
    try:
        call(a.url, "DELETE", "/knn_bench")
    except Exception:
        pass
    call(a.url, "PUT", "/knn_bench", {
        "settings": {"number_of_shards": a.shards, "number_of_replicas": 0, "refresh_interval": "-1"},
        "mappings": {"properties": {
            "v": {"type": "dense_vector", "dims": a.dims, "similarity": a.similarity, "index_options": {"type": "hnsw"}},
            "g": {"type": "keyword"}, "t": {"type": "text"}}}})
    t0 = time.time()
    for start in range(0, a.docs, 1000):
        lines = []
        for i in range(start, min(start + 1000, a.docs)):
            lines.append(json.dumps({"index": {"_id": str(i)}}))
            lines.append(json.dumps({"v": vec(), "g": "g%d" % (i % 10), "t": "word%d common" % (i % 50)}))
        r = call(a.url, "POST", "/knn_bench/_bulk", "\n".join(lines) + "\n", ndjson=True)
        if r.get("errors"):
            raise SystemExit("bulk failed: " + json.dumps(r)[:500])
    call(a.url, "POST", "/knn_bench/_refresh")
    print("indexed %d x %d in %.1f s" % (a.docs, a.dims, time.time() - t0))
    t0 = time.time()
    call(a.url, "POST", "/knn_bench/_forcemerge?max_num_segments=1")
    print("force merge %.1f s" % (time.time() - t0))
    queries = [vec() for _ in range(a.queries)]
    cand = max(a.k, min(10_000, a.k * 10))
    shapes = {
        "knn section": lambda q: {"knn": {"field": "v", "query_vector": q, "k": a.k, "num_candidates": cand}, "_source": False},
        "knn + filter (10%)": lambda q: {"knn": {"field": "v", "query_vector": q, "k": a.k, "num_candidates": cand,
                                               "filter": {"term": {"g": "g3"}}}, "_source": False},
        "knn + match (hybrid)": lambda q: {"knn": {"field": "v", "query_vector": q, "k": a.k, "num_candidates": cand},
                                           "query": {"match": {"t": "word7"}}, "_source": False},
        "knn query": lambda q: {"query": {"knn": {"field": "v", "query_vector": q, "k": a.k, "num_candidates": cand}}, "_source": False},
        "script_score (cosineSimilarity)": lambda q: {"query": {"script_score": {"query": {"term": {"g": "g3"}}, "script": {
            "source": "cosineSimilarity(params.q, 'v') + 1.0", "params": {"q": q}}}}, "_source": False},
    }
    call(a.url, "POST", "/knn_bench/_search", shapes["knn section"](queries[0]))  # loads the vectors
    for name, make in shapes.items():
        times = []
        for q in queries:
            t = time.perf_counter()
            call(a.url, "POST", "/knn_bench/_search", make(q))
            times.append(time.perf_counter() - t)
        times.sort()
        print("%-34s %d queries: total %.3f s, median %.2f ms, p95 %.2f ms" % (
            name, len(times), sum(times), times[len(times) // 2] * 1e3, times[int(len(times) * 0.95) - 1] * 1e3))
    if not a.keep:
        call(a.url, "DELETE", "/knn_bench")


if __name__ == "__main__":
    main()
