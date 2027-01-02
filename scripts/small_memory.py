#!/usr/bin/env python3
"""Small containers: which scenarios a server survives at which memory limit, and what it costs.

Every scenario starts ryntar-server in a fresh container with a memory limit and no swap, loads data over HTTP as a
client with retries does (429 waits and sends again), searches, and checks that every document answered with success
is found. A probe container beside it samples the cgroup and the process (the server's container is not charged for
it). The result is a table; --json keeps the samples' peaks.

    scripts/small_memory.py --binary PATH [--memory 256,512] [--cpus 1] [--scenarios load,clients4,...] [--args "..."]

Scenarios:
  load      500,000 geonames documents, 1 client, bulks of 1,000; force merge to one segment; match and terms searches
  clients4  the same documents from 4 clients
  bulk10mb  the same documents in bulks of 10 MB, 2 clients
  wide      20,000 documents of 400 fields each (2 clients, bulks of 200)
  aggs      `load` with 2 clients while 2 more run a terms aggregation with sub-aggregations and a sort over all
            documents all the time
  indices20 500,000 documents into 20 indices at once (4 clients)
  big       documents of ten times the memory limit (2 clients), then a force merge to one segment
  vectors   100,000 vectors of 96 dimensions (int8_hnsw), 2 clients, force merge, kNN searches

Outcome: `ok`; `refused` - some searches or bulks were answered 429 to the end (no document lost, server alive);
`killed` - out of memory; `lost` - a document answered with success is missing; `failed` - anything else.

Needs docker on Linux or a Mac, an image with the glibc of the binary and python3 (--image), and the corpora
(--corpora): geonames/documents-2.json of Rally and, for `vectors`, vectors300k/documents.json. Timings mean something
only when nothing else runs on the machine; on a shared one take its locks around this script. The exit code is 1
when a scenario ended other than `ok` or `refused`. docs/memory.md has the recorded table.
"""
import argparse
import http.client
import itertools
import json
import os
import random
import subprocess
import sys
import threading
import time

PROBE = r"""
import os, sys, time
cid, pid = sys.argv[1], sys.argv[2]
cg = next(p for p, _, _ in os.walk('/cg') if cid in os.path.basename(p))
def stat():
    s = dict(l.split() for l in open(cg + '/memory.stat'))
    return [int(s[k]) >> 20 for k in ('anon', 'file', 'file_mapped', 'file_dirty', 'shmem', 'kernel')]
def rss():
    s = dict(l.split(':', 1) for l in open('/proc/%s/status' % pid))
    return [int(s[k].split()[0]) >> 10 for k in ('VmRSS', 'RssAnon', 'VmHWM')]
t0 = time.time()
while True:
    try:
        ev = dict(l.split() for l in open(cg + '/memory.events'))
        print('%.2f' % (time.time() - t0), int(open(cg + '/memory.current').read()) >> 20, *stat(), *rss(),
              ev['oom_kill'], flush=True)
    except Exception:
        break
    time.sleep(0.03)
"""
COLS = ("t", "current", "anon", "file", "mapped", "dirty", "shmem", "kernel", "rss", "rss_anon", "hwm", "oom")


def sh(*a, check=False):
    r = subprocess.run(a, capture_output=True, text=True)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(a)[:200]}: {r.stderr.strip()[-300:]}")
    return r.stdout.strip()


class Dead(Exception):
    """The server does not answer any more."""


class Server:
    def __init__(self, o, mb, label):
        self.o, self.mb = o, mb
        self.name = f"{o.prefix}-{o.port}"
        self.vol = f"{self.name}-data"
        self.samples, self.phases, self.probe = [], [], None
        self.remove()

    def start(self):
        o, mb = self.o, self.mb
        data = ["-v", f"{self.vol}:/data"] if o.data == "volume" else []
        sh("docker", "run", "-d", "--name", self.name, "--init", "--cpus", str(o.cpus), "--memory", f"{mb}m",
           "--memory-swap", f"{mb}m", "-p", f"127.0.0.1:{o.port}:9200", *data,
           "-v", f"{os.path.dirname(os.path.abspath(o.binary))}:/b:ro", *itertools.chain(*(("-e", e) for e in o.env)),
           o.image, f"/b/{os.path.basename(o.binary)}", "--http-addr", "0.0.0.0:9200", "--data-dir", "/data",
           *o.args.split(), check=True)
        cid = sh("docker", "inspect", "-f", "{{.Id}}", self.name)
        pid = ""
        for _ in range(100):
            top = sh("docker", "top", self.name, "-eo", "pid,args").splitlines()[1:]
            pid = next((x.split()[0] for x in top if f"/b/{os.path.basename(o.binary)}" in x and "-init" not in x), "")
            if pid:
                break
            time.sleep(0.05)
        self.probe = subprocess.Popen(
            ["docker", "run", "--rm", "--name", self.name + "-probe", "--pid", "host", "--cgroupns", "host",
             "--memory", "128m", "--memory-swap", "128m", "-v", "/sys/fs/cgroup:/cg:ro", o.image,
             "python3", "-u", "-c", PROBE, cid, pid], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        threading.Thread(target=self._read, daemon=True).start()
        end = time.time() + 60
        while True:
            try:
                self.rq("GET", "/_cluster/health")
                break
            except Exception:
                if time.time() > end or self.state()[:1] == ["false"]:
                    raise Dead("the server does not start")
                time.sleep(0.1)

    def _read(self):
        for line in self.probe.stdout:
            self.samples.append(dict(zip(COLS, map(float, line.split()))))

    def phase(self, name):
        self.phases.append((name, len(self.samples)))

    def peaks(self):
        """Per phase: the peak of anonymous memory, the peak RSS, and the sample at the peak of anonymous memory."""
        out = {}
        for (name, a), (_, b) in zip(self.phases, self.phases[1:] + [("", None)]):
            s = self.samples[a:b]
            if s:
                top = max(s, key=lambda x: x["anon"])
                out[name] = {"anon": top["anon"], "rss": max(x["rss"] for x in s),
                             "current": max(x["current"] for x in s), "at_anon_peak": top}
        return out

    def conn(self):
        return http.client.HTTPConnection("127.0.0.1", self.o.port, timeout=1800)

    def rq(self, method, path, body=None, conn=None, ctype="application/json"):
        """(status, parsed answer)"""
        c = conn or self.conn()
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode()
        c.request(method, path, body, {"Content-Type": ctype})
        r = c.getresponse()
        return r.status, json.loads(r.read() or b"null")

    def state(self):
        s = sh("docker", "inspect", "-f", "{{.State.Running}} {{.State.OOMKilled}} {{.State.ExitCode}}", self.name)
        return s.split()

    def remove(self):
        sh("docker", "rm", "-f", self.name, self.name + "-probe")
        sh("docker", "volume", "rm", "-f", self.vol)


def lines(path, count=None, limit_bytes=None):
    """Documents of a corpus file, from the start again when it ends."""
    n = size = 0
    while True:
        with open(path, "rb") as f:
            for l in f:
                if (count is not None and n >= count) or (limit_bytes is not None and size >= limit_bytes):
                    return
                n += 1
                size += len(l)
                yield l if l.endswith(b"\n") else l + b"\n"


def bulks(docs, target, per=None, size=None):
    """(documents, body) of bulk requests of `per` documents or about `size` bytes."""
    n, buf, b = 0, [], 0
    for i, d in enumerate(docs):
        buf.append(b'{"index":{"_index":"%s"}}\n' % target(i).encode())
        buf.append(d)
        n += 1
        b += len(d)
        if (per and n >= per) or (size and b >= size):
            yield n, b"".join(buf)
            n, buf, b = 0, [], 0
    if n:
        yield n, b"".join(buf)


class Load:
    """Bulk clients over one stream of requests. A 429, of the request or of an item, is waited out and sent again."""

    def __init__(self, srv, stream, clients, tries=200):
        self.srv, self.stream, self.tries = srv, stream, tries
        self.lock = threading.Lock()
        self.acked = self.refused = self.given_up = 0
        self.errors = []
        self.threads = [threading.Thread(target=self._run) for _ in range(clients)]
        for t in self.threads:
            t.start()

    def _run(self):
        c = self.srv.conn()
        while not self.errors:
            try:
                with self.lock:
                    job = next(self.stream, None)
            except Exception as e:
                self.errors.append(f"the documents: {e!r}")
                return
            if job is None:
                return
            n, body = job
            for attempt in range(self.tries):
                try:
                    st, r = self.srv.rq("POST", "/_bulk", body, c, "application/x-ndjson")
                except Exception as e:
                    self.errors.append(f"connection: {e!r}")
                    return
                items = [x["index"] for x in r["items"]] if st == 200 else []
                bad = [x for x in items if x["status"] >= 300]
                with self.lock:
                    self.acked += len(items) - len(bad)
                if st == 200 and not bad:
                    break
                if st != 429 and any(x["status"] != 429 for x in bad) or st not in (200, 429):
                    self.errors.append(f"bulk: {st} {json.dumps(bad[:1] or r)[:300]}")
                    return
                with self.lock:
                    self.refused += 1
                if bad:
                    l = body.split(b"\n")
                    body = b"".join(l[2 * i] + b"\n" + l[2 * i + 1] + b"\n"
                                    for i, x in enumerate(items) if x["status"] >= 300)
                time.sleep(min(0.05 * 2 ** min(attempt, 6), 2) * random.uniform(0.5, 1))
            else:
                with self.lock:
                    self.given_up += 1

    def join(self):
        for t in self.threads:
            t.join()
        if self.errors:
            raise Dead(self.errors[0])


HEAVY = [
    {"size": 0, "aggs": {"t": {"terms": {"field": "name.keyword", "size": 1000}, "aggs": {
        "c": {"terms": {"field": "country_code.keyword"}}, "p": {"avg": {"field": "population"}},
        "f": {"cardinality": {"field": "feature_code.keyword"}}}}}},
    {"size": 100, "query": {"match_all": {}}, "sort": [{"population": "desc"}, {"name.keyword": "asc"}]},
    {"size": 0, "aggs": {"t": {"terms": {"field": "feature_code.keyword", "size": 500}, "aggs": {
        "a": {"terms": {"field": "admin1_code.keyword", "size": 100}, "aggs": {"s": {"stats": {"field": "population"}}}}}}}},
]
SEARCHES = [
    {"query": {"match": {"name": "lake"}}},
    {"size": 0, "aggs": {"c": {"terms": {"field": "country_code.keyword"}}}},
] + HEAVY


class Searches:
    """Clients that repeat searches until stopped."""

    def __init__(self, srv, bodies, clients):
        self.srv, self.bodies = srv, bodies
        self.done = self.refused = 0
        self.errors = []
        self.stop = False
        self.threads = [threading.Thread(target=self._run, args=(i,)) for i in range(clients)]
        for t in self.threads:
            t.start()

    def _run(self, i):
        c = self.srv.conn()
        for b in itertools.islice(itertools.cycle(self.bodies), i, None):
            if self.stop:
                return
            try:
                st, r = self.srv.rq("POST", "/g/_search", b, c)
            except Exception as e:
                self.errors.append(f"connection: {e!r}")
                return
            if st == 200 and not r["_shards"]["failed"]:
                self.done += 1
            elif st == 429 or "circuit_breaking" in json.dumps(r):
                self.refused += 1
                time.sleep(0.2)
            else:
                self.errors.append(f"search: {st} {json.dumps(r)[:300]}")
                return

    def join(self):
        self.stop = True
        for t in self.threads:
            t.join()
        if self.errors:
            raise Dead(self.errors[0])


def wide_docs(count, fields):
    rnd = random.Random(7)
    words = [f"w{rnd.randrange(50_000)}" for _ in range(5000)]
    for i in range(count):
        d = {"id": i}
        for k in range(fields):
            j = k % 4
            d[f"f{k}"] = (rnd.randrange(1_000_000) if j == 0 else rnd.random() * 1e4 if j == 1 else
                          rnd.choice(words) if j == 2 else " ".join(rnd.choices(words, k=5)))
        yield json.dumps(d).encode() + b"\n"


def scenario(o, srv, name, out):
    geo = os.path.join(o.corpora, "geonames", "documents-2.json")
    g = lambda _: "g"
    indices = ["g"]
    clients, searches, bg = 1, SEARCHES, None
    # (some names of geonames look like dates)
    settings = {"settings": {"number_of_replicas": 0}, "mappings": {"date_detection": False}}
    if name == "load":
        stream = bulks(lines(geo, o.docs), g, per=1000)
    elif name == "clients4":
        clients, stream = 4, bulks(lines(geo, o.docs), g, per=1000)
    elif name == "bulk10mb":
        clients, stream = 2, bulks(lines(geo, o.docs), g, size=10 << 20)
    elif name == "wide":
        clients, stream = 2, bulks(wide_docs(20_000, 400), g, per=200)
        settings["settings"]["mapping.total_fields.limit"] = 5000
        searches = [{"query": {"match": {"f3": "w17 w4711"}}},
                    {"size": 0, "aggs": {"a": {"terms": {"field": "f2.keyword"}, "aggs": {"b": {"avg": {"field": "f1"}}}}}}]
    elif name == "aggs":
        clients, stream = 2, bulks(lines(geo, o.docs), g, per=1000)
    elif name == "indices20":
        indices = [f"g{i}" for i in range(20)]
        clients, stream = 4, bulks(lines(geo, o.docs), lambda i: indices[i % 20], per=1000)
        searches = []
    elif name == "big":
        clients, stream = 2, bulks(lines(geo, limit_bytes=10 * srv.mb << 20), g, per=2000)
    elif name == "vectors":
        stream = bulks(lines(os.path.join(o.corpora, "vectors300k", "documents.json"), 100_000), g, per=500)
        clients = 2
        settings["mappings"] = {"properties": {"vector": {
            "type": "dense_vector", "dims": 96, "index": True, "similarity": "dot_product",
            "index_options": {"type": "int8_hnsw", "m": 32, "ef_construction": 100}}}}
        v = json.loads(next(lines(os.path.join(o.corpora, "vectors300k", "documents.json"), 1)))["vector"]
        searches = [{"knn": {"field": "vector", "query_vector": v, "k": 10, "num_candidates": 100}}]
    else:
        raise SystemExit(f"unknown scenario {name}")
    for i in indices:
        assert srv.rq("PUT", "/" + i, settings)[0] == 200, f"the index {i} is not made"
    srv.phase("load")
    t = time.time()
    load = Load(srv, stream, clients)
    if name == "aggs":
        while not load.acked and any(t.is_alive() for t in load.threads):
            time.sleep(0.05)
        assert srv.rq("POST", "/g/_refresh")[0] == 200, "the refresh is refused"
        bg = Searches(srv, HEAVY, 2)
    try:
        load.join()
    finally:
        out.update(acked=load.acked, bulk_429=load.refused, given_up=load.given_up, load_s=round(time.time() - t, 1))
        if bg:
            bg.stop = True
    if not load.acked:
        raise RuntimeError("no document was taken")
    if bg:
        bg.join()
        out.update(bg_searches=bg.done, search_429=bg.refused)
    srv.phase("merge")
    t = time.time()
    st, r = srv.rq("POST", "/_forcemerge?max_num_segments=1")
    out["merge_s"] = round(time.time() - t, 1)
    if st != 200 or r["_shards"]["failed"]:
        out["merge_refused"] = json.dumps(r)[:300]
    assert srv.rq("POST", "/_refresh")[0] == 200, "the refresh is refused"
    srv.phase("search")
    refused = out.get("search_429", 0)
    for b in searches:
        for _ in range(3):
            st, r = srv.rq("POST", "/g/_search", b)
            if st == 429 or st == 200 and r["_shards"]["failed"]:
                refused += 1
            elif st != 200:
                raise RuntimeError(f"search: {st} {json.dumps(r)[:300]}")
    out["search_429"] = refused
    _, r = srv.rq("POST", "/_all/_count")
    out["count"] = r["count"]
    _, r = srv.rq("GET", "/_stats/store,segments")
    out["store_mb"] = r["_all"]["primaries"]["store"]["size_in_bytes"] >> 20
    out["segments"] = r["_all"]["primaries"].get("segments", {}).get("count")


def run(o, mb, name):
    out = {"scenario": name, "memory": mb, "cpus": o.cpus}
    srv = Server(o, mb, name)
    try:
        try:
            srv.start()
            time.sleep(0.2)
            out["idle_rss"] = srv.samples[-1]["rss"] if srv.samples else None
            scenario(o, srv, name, out)
            lost = out["acked"] - out["count"]
            out["outcome"] = "lost" if lost > 0 else (
                "refused" if out["given_up"] or out["search_429"] or out.get("merge_refused") else "ok")
        except Exception as e:
            time.sleep(0.5)
            run_, oom, code = (srv.state() + ["?"] * 3)[:3]
            killed = oom == "true" or (srv.samples and srv.samples[-1]["oom"] > 0)
            out["outcome"] = "killed" if killed else "failed"
            out["error"] = f"{str(e)[:300]}; running={run_} exit={code}"
        out["peaks"] = srv.peaks()
        out["log"] = [l for l in (sh("sh", "-c", f"docker logs {srv.name} 2>&1") + "\n").splitlines()][-5:]
        if out["outcome"] == "killed":
            out["last"] = srv.samples[-5:]
    finally:
        srv.remove()
    return out


def row(r):
    p = r["peaks"]
    cell = lambda k: f"{p[k]['anon']:.0f}/{p[k]['rss']:.0f}" if k in p else "-"
    return [r["scenario"], str(r["memory"]), str(r["cpus"]), r["outcome"], str(r.get("load_s", "-")),
            str(r.get("merge_s", "-")), cell("load"), cell("merge"), cell("search"), str(r.get("acked", "-")),
            str(r.get("bulk_429", "-")), str(r.get("search_429", "-"))]


HEAD = ["scenario", "MB", "cpus", "outcome", "load s", "merge s", "load anon/rss", "merge anon/rss", "search anon/rss",
        "docs", "bulk 429", "search 429"]


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--binary", required=True)
    a.add_argument("--memory", default="256,512")
    a.add_argument("--cpus", default="1")
    a.add_argument("--scenarios", default="load,clients4,bulk10mb,wide,aggs,indices20,big,vectors")
    a.add_argument("--docs", type=int, default=500_000)
    a.add_argument("--args", default="", help="further arguments of the server")
    a.add_argument("--env", action="append", default=[])
    a.add_argument("--data", choices=("volume", "overlay"), default="volume", help="where the data directory is")
    a.add_argument("--image", default="python:3-slim")
    a.add_argument("--corpora", default=os.path.expanduser("~/.rally/benchmarks/data"))
    a.add_argument("--prefix", default="mem")
    a.add_argument("--port", type=int, default=9493)
    a.add_argument("--json", help="append the results to this file, one per line")
    o = a.parse_args()
    cpus, ok = o.cpus, True
    print("| " + " | ".join(HEAD) + " |\n|" + "---|" * len(HEAD), flush=True)
    for c in cpus.split(","):
        o.cpus = c
        for name in o.scenarios.split(","):
            for mb in map(int, o.memory.split(",")):
                r = run(o, mb, name)
                ok &= r["outcome"] in ("ok", "refused")
                print("| " + " | ".join(row(r)) + " |", flush=True)
                if "error" in r:
                    print("  ", r["error"], file=sys.stderr, flush=True)
                if o.json:
                    with open(o.json, "a") as f:
                        f.write(json.dumps(r) + "\n")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
