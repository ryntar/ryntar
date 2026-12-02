#!/usr/bin/env python3
"""Overwrite soak: a fixed set of ids rewritten in random order while the segment count, the open file
descriptors and the memory of the server are sampled. At the end the index is checked against what was written
(document count, the sum of the last written versions, a sample of documents).

scripts/soak_overwrite.py --url http://127.0.0.1:9302 --pid <server pid> [--seconds 300] [--ids 200000]
                          [--rate 2000] [--shards 3]
"""
import argparse, json, random, subprocess, time, http.client, urllib.parse

a = argparse.ArgumentParser()
a.add_argument("--url", default="http://127.0.0.1:9302")
a.add_argument("--pid", type=int, required=True)
a.add_argument("--seconds", type=int, default=300)
a.add_argument("--ids", type=int, default=200000)
a.add_argument("--rate", type=int, default=2000, help="documents per second")
a.add_argument("--shards", type=int, default=3)
a.add_argument("--every", type=int, default=30, help="seconds between samples")
o = a.parse_args()
u = urllib.parse.urlparse(o.url)
conn = http.client.HTTPConnection(u.hostname, u.port, timeout=300)


def call(method, path, body=None, nd=False):
    data = None if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
    conn.request(method, path, body=data, headers={"Content-Type": "application/x-ndjson" if nd else "application/json"})
    r = conn.getresponse()
    return r.status, json.loads(r.read() or b"null")


def bulk(ids, version):
    lines = []
    for i in ids:
        lines.append('{"index":{"_id":"%d"}}' % i)
        lines.append(json.dumps({"n": i, "v": version, "tag": "t%d" % (i % 50), "text": "document %d version %d lorem ipsum" % (i, version)}))
    status, r = call("POST", "/soak/_bulk", ("\n".join(lines) + "\n").encode(), nd=True)
    assert status == 200 and not r["errors"], (status, str(r)[:300])


def sample(label):
    _, st = call("GET", "/soak/_stats")
    p = st["_all"]["primaries"]
    fds = int(subprocess.run("lsof -p %d | wc -l" % o.pid, shell=True, capture_output=True, text=True).stdout.strip() or 0)
    rss = int(subprocess.run(["ps", "-o", "rss=", "-p", str(o.pid)], capture_output=True, text=True).stdout.strip() or 0)
    t = time.perf_counter()
    _, c = call("POST", "/soak/_search", {"size": 0, "track_total_hits": True, "query": {"term": {"tag": "t7"}}})
    ms = (time.perf_counter() - t) * 1000
    print("| %s | %d | %d | %d | %d | %.0f | %.0f | %.1f |" % (label, p["segments"]["count"], fds, p["docs"]["count"], p["docs"]["deleted"], rss / 1024, p["store"]["size_in_bytes"] / 1e6, ms), flush=True)


call("DELETE", "/soak")
status, r = call("PUT", "/soak", {"settings": {"number_of_shards": o.shards, "number_of_replicas": 0}, "mappings": {"properties": {"n": {"type": "long"}, "v": {"type": "long"}, "tag": {"type": "keyword"}, "text": {"type": "text"}}}})
assert status == 200, r
last = [0] * o.ids
for start in range(0, o.ids, 5000):
    bulk(range(start, min(start + 5000, o.ids)), 0)
call("POST", "/soak/_refresh")
print("| time | segments | open files | docs | deleted | rss MiB | store MB | term query ms |\n|---|---|---|---|---|---|---|---|")
sample("start")
rnd = random.Random(1)
batch = max(1, o.rate // 4)
t0 = time.time()
version, written, next_sample = 0, 0, o.every
while time.time() - t0 < o.seconds:
    version += 1
    ids = rnd.sample(range(o.ids), batch)
    bulk(ids, version)
    for i in ids:
        last[i] = version
    written += batch
    # hold the rate: batches are spread evenly over the second
    ahead = written / o.rate - (time.time() - t0)
    if ahead > 0:
        time.sleep(ahead)
    if time.time() - t0 >= next_sample:
        sample("%d s" % next_sample)
        next_sample += o.every
call("POST", "/soak/_refresh")
sample("end")
# the index must hold exactly the last version of every id
_, r = call("POST", "/soak/_search", {"size": 0, "track_total_hits": True, "aggs": {"sum": {"sum": {"field": "v"}}, "ids": {"sum": {"field": "n"}}}})
ok = r["hits"]["total"]["value"] == o.ids and int(r["aggregations"]["sum"]["value"]) == sum(last) and int(r["aggregations"]["ids"]["value"]) == o.ids * (o.ids - 1) // 2
for i in rnd.sample(range(o.ids), 500):
    _, d = call("GET", "/soak/_doc/%d" % i)
    _, s = call("POST", "/soak/_search", {"query": {"term": {"n": i}}})
    ok &= d["_source"]["v"] == last[i] and [h["_source"]["v"] for h in s["hits"]["hits"]] == [last[i]]
print("written %d documents; contents %s (count %d, expected %d)" % (written, "CORRECT" if ok else "WRONG", r["hits"]["total"]["value"], o.ids))
