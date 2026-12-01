#!/usr/bin/env python3
"""Benchmark of coredb-server against Elasticsearch on test-bench queries.

  python3 scripts/server/bench_vs_es.py --stand .. --es http://localhost:9200 --ours http://localhost:9201 \
      --reps 5 --conc 1,4,16,32 --secs 15 --out docs/server-bench.json

Latency: each test-bench query (kind search/count) gets 1 warm-up and N measurements, alternating between servers.
Concurrency: C keep-alive threads run a mix of queries for D seconds: QPS, p50/p99, error rate.
Memory: ES via the container's `docker stats`, coredb-server via the process's physical footprint (vmmap).
Disk: ES is the sum of pri.store.size, coredb-server is the size of the data directory."""
import argparse, glob, http.client, json, os, statistics, subprocess, threading, time, urllib.parse


ES_SUFFIX = ""


def load_queries(stand):
    out = []
    for f in sorted(glob.glob(os.path.join(stand, "queries", "*.json"))):
        q = json.load(open(f))
        if q.get("kind") not in ("search", "count"):
            continue
        path = f"/{q['index']}/_search" if q["kind"] == "search" else f"/{q['index']}/_count"
        out.append((q["name"], path, json.dumps(q.get("body", {})).encode(), category(q)))
    return out


def category(q):
    s = json.dumps(q.get("body", {}))
    if any(k in s for k in ('"match"', '"match_phrase"', '"multi_match"')):
        return "text"
    if '"aggs"' in s or '"aggregations"' in s:
        return "aggs"
    return "filter"


ES_PORT = None


class Client:
    def __init__(self, url):
        u = urllib.parse.urlparse(url)
        self.host, self.port = u.hostname, u.port
        self.c = http.client.HTTPConnection(self.host, self.port, timeout=120)

    def post(self, path, body):
        if self.port == ES_PORT and ES_SUFFIX and path.endswith("/_search"):
            path = path + ("&" if "?" in path else "?") + ES_SUFFIX
        t = time.perf_counter()
        try:
            self.c.request("POST", path, body=body, headers={"content-type": "application/json"})
            r = self.c.getresponse()
            r.read()
            st = r.status
        except (http.client.HTTPException, OSError):
            self.c.close()
            self.c = http.client.HTTPConnection(self.host, self.port, timeout=120)
            st = 599
        return time.perf_counter() - t, st


def pct(xs, p):
    xs = sorted(xs)
    if not xs:
        return 0.0
    k = min(len(xs) - 1, max(0, int(round(p / 100 * (len(xs) - 1)))))
    return xs[k]


def latency(queries, urls, reps):
    res = {n: {"all": [], "text": [], "aggs": [], "filter": []} for n in urls}
    clients = {n: Client(u) for n, u in urls.items()}
    for name, path, body, cat in queries:
        for n in urls:  # warm-up
            clients[n].post(path, body)
        for _ in range(reps):
            for n in urls:
                dt, st = clients[n].post(path, body)
                if st < 300:
                    res[n]["all"].append(dt * 1000)
                    res[n][cat].append(dt * 1000)
    out = {}
    for n, d in res.items():
        out[n] = {c: {"n": len(v), "p50": pct(v, 50), "p95": pct(v, 95), "p99": pct(v, 99), "mean": statistics.fmean(v) if v else 0} for c, v in d.items()}
    return out


def mem_ours():
    pid = subprocess.run(["pgrep", "-f", "coredb-server"], capture_output=True, text=True).stdout.split()
    if not pid:
        return None
    out = subprocess.run(["vmmap", "--summary", pid[0]], capture_output=True, text=True).stdout
    for line in out.splitlines():
        if line.startswith("Physical footprint:"):
            return line.split(":", 1)[1].strip()
    return None


def mem_es(container):
    out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", container], capture_output=True, text=True).stdout.strip()
    return out.split("/")[0].strip() if out else None


def concurrency(queries, url, threads, secs):
    stop = time.time() + secs
    lat, errs, lock = [], [0], threading.Lock()

    def worker(i):
        c = Client(url)
        k = i
        mine = []
        e = 0
        while time.time() < stop:
            _, path, body, _ = queries[k % len(queries)]
            dt, st = c.post(path, body)
            k += threads
            if st >= 400:
                e += 1
            else:
                mine.append(dt * 1000)
        with lock:
            lat.extend(mine)
            errs[0] += e

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
    t0 = time.time()
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    el = time.time() - t0
    return {"threads": threads, "qps": len(lat) / el, "p50": pct(lat, 50), "p99": pct(lat, 99), "errors": errs[0], "requests": len(lat) + errs[0]}


def disk_es(url):
    c = Client(url)
    c.c.request("GET", "/_cat/indices?format=json&bytes=b&h=index,pri.store.size")
    rows = json.loads(c.c.getresponse().read())
    return sum(int(r["pri.store.size"]) for r in rows if not r["index"].startswith("."))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stand", default="..")
    ap.add_argument("--es", default="http://localhost:9200")
    ap.add_argument("--ours", default="http://localhost:9201")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--conc", default="1,4,16,32")
    ap.add_argument("--secs", type=int, default=15)
    ap.add_argument("--container", default="esbench-es")
    ap.add_argument("--data-dir", default="/tmp/cdbs/server")
    ap.add_argument("--out", default="docs/server-bench.json")
    ap.add_argument("--es-no-request-cache", action="store_true", help="add request_cache=false to ES requests")
    a = ap.parse_args()
    global ES_SUFFIX, ES_PORT
    ES_PORT = urllib.parse.urlparse(a.es).port
    ES_SUFFIX = "request_cache=false" if a.es_no_request_cache else ""
    qs = load_queries(a.stand)
    urls = {"es": a.es, "coredb": a.ours}
    report = {"queries": len(qs), "reps": a.reps, "es_request_cache": not a.es_no_request_cache}
    print(f"latency: {len(qs)} queries × {a.reps}")
    report["latency"] = latency(qs, urls, a.reps)
    report["memory_after_latency"] = {"es": mem_es(a.container), "coredb": mem_ours()}
    report["concurrency"] = {}
    for n, u in urls.items():
        report["concurrency"][n] = []
        for c in [int(x) for x in a.conc.split(",")]:
            r = concurrency(qs, u, c, a.secs)
            r["memory"] = mem_es(a.container) if n == "es" else mem_ours()
            print(n, r)
            report["concurrency"][n].append(r)
    du = subprocess.run(["du", "-sk", a.data_dir], capture_output=True, text=True).stdout.split()
    report["disk_bytes"] = {"es": disk_es(a.es), "coredb": int(du[0]) * 1024 if du else None}
    json.dump(report, open(a.out, "w"), indent=1, ensure_ascii=False)
    for n in urls:
        l = report["latency"][n]["all"]
        print(f"{n}: p50 {l['p50']:.2f} ms, p95 {l['p95']:.2f}, p99 {l['p99']:.2f}")
    print("disk:", report["disk_bytes"])


if __name__ == "__main__":
    main()
