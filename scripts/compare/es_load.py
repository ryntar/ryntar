#!/usr/bin/env python3
"""Загрузка CSV-потока (coredb export --header) в Elasticsearch: scripts/compare/es_load.py <index> [url]
Индекс: 1 шард, без реплик, сортировка индекса по (group_id, data_owner_id), keyword-измерения, double-метрики."""
import sys, csv, json, urllib.request, concurrent.futures as cf, time
index, url = sys.argv[1], (sys.argv[2] if len(sys.argv) > 2 else "http://localhost:9200")

def call(method, path, body=None, ctype="application/json"):
    req = urllib.request.Request(url + path, data=body, method=method, headers={"Content-Type": ctype})
    try:
        return json.load(urllib.request.urlopen(req, timeout=600))
    except urllib.error.HTTPError as e:
        return {"error": e.read().decode()[:500]}

rd = csv.reader(sys.stdin)
header = next(rd)
props = {}
for h in header:
    props[h] = {"type": "keyword"} if not (h[0] in "mn" and h[1:].isdigit()) else {"type": "double" if h[0] == "m" else "long"}
call("DELETE", f"/{index}")
r = call("PUT", f"/{index}", json.dumps({
    "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "-1",
                 "index.sort.field": ["group_id", "data_owner_id"], "index.sort.order": ["asc", "asc"]},
    "mappings": {"properties": props}}).encode())
assert "error" not in r, r
num = [h[0] in "mn" and h[1:].isdigit() for h in header]

def send(lines):
    r = call("POST", f"/{index}/_bulk", "".join(lines).encode(), "application/x-ndjson")
    assert not r.get("errors") and "error" not in r, str(r)[:400]

t0, n, batch, futs = time.time(), 0, [], []
with cf.ThreadPoolExecutor(4) as ex:
    for row in rd:
        doc = {}
        for h, v, isnum in zip(header, row, num):
            if v == "\\N":
                continue
            doc[h] = (float(v) if "." in v or "e" in v else int(v)) if isnum else v
        batch.append('{"index":{"_id":%s}}\n%s\n' % (json.dumps(row[0]), json.dumps(doc, ensure_ascii=False)))
        n += 1
        if len(batch) == 5000:
            futs.append(ex.submit(send, batch)); batch = []
            if len(futs) > 8:
                futs.pop(0).result()
    if batch:
        futs.append(ex.submit(send, batch))
    for f in futs:
        f.result()
load = time.time() - t0
call("POST", f"/{index}/_refresh")
call("POST", f"/{index}/_forcemerge?max_num_segments=1")
call("POST", f"/{index}/_refresh")
st = call("GET", f"/{index}/_stats/store")
size = st["_all"]["primaries"]["store"]["size_in_bytes"]
print(f"elasticsearch: {n} docs, load {load:.1f} s, total with forcemerge {time.time()-t0:.1f} s, {size/1e6:.1f} MB = {size/max(n,1):.1f} bytes/doc")
