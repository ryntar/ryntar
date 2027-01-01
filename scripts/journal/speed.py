#!/usr/bin/env python3
"""Writes per second of two servers, base against candidate, one after the other in turns.

speed.py NAME=BINARY[,SETTING=VALUE...] NAME=BINARY... NAME=:PORT... [--rounds N] [--data DIR] [--docs FILE]

A side that is a port is a server that runs already (Elasticsearch).
FILE has a document a line (documents-2.json of geonames, say). DIR is emptied before each start: it has to be new, or of an
earlier run. A write that is refused ends the measurement: the rate would be that of refusals."""
import http.client, itertools, json, signal, statistics, subprocess, sys, threading, time

from own import emptied

args = sys.argv[1:]
opt = lambda name, d: args.pop(args.index(name) + 1) if name in args else d
rounds, data = int(opt("--rounds", 5)), opt("--data", "/tmp/journal-speed")
docs_of = opt("--docs", None)
sides = []
for a in (a for a in args if not a.startswith("--")):
    name, rest = a.split("=", 1)
    binary, *settings = rest.split(",")
    sides.append((name, binary, dict(s.split("=") for s in settings)))
PORT = 19378
DOC = json.dumps({"name": "a place with a name", "country": "KG", "population": 12345, "location": [74.6, 42.9], "text": "some words " * 12})
DOCS = [x.rstrip("\n") for x in itertools.islice(open(docs_of), 200000)] if docs_of else [DOC]
# (what, clients, documents a request, seconds)
LOADS = [("one document, 1 client", 1, 1, 2), ("one document, 16 clients", 16, 1, 2), ("bulk of 100, 4 clients", 4, 100, 2), ("bulk of 5000, 4 clients", 4, 5000, 4)]


def call(c, method, path, body=None):
    c.request(method, path, body.encode() if body else None, {"Content-Type": "application/json"})
    r = c.getresponse()
    b = r.read()
    assert r.status < 300, (r.status, b[:300])
    # (a bulk is answered with 200 whatever became of its documents; the field comes before them)
    assert not path.endswith("/_bulk") or b'"errors":false' in b[:200], b[:600]


def one(binary, settings):
    port = int(binary[1:]) if binary[0] == ":" else PORT
    if port == PORT:
        emptied(data)
    p = None if port != PORT else subprocess.Popen([binary, "--data-dir", data, "--http-addr", f"127.0.0.1:{PORT}", "--memory-limit", "2GB"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    new = lambda: http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    for _ in range(500):
        try:
            call(new(), "GET", "/_cluster/health")
            break
        except OSError:
            time.sleep(0.02)
    out = {}
    for n, (what, clients, docs, seconds) in enumerate(LOADS):
        call(new(), "PUT", f"/i{n}", json.dumps({"settings": settings}))
        most = max(1, len(DOCS) // docs)
        of = lambda i: [DOCS[(i % most * docs + k) % len(DOCS)] for k in range(docs)]
        texts = [of(i)[0] if docs == 1 else "".join('{"index":{}}\n' + d + "\n" for d in of(i)) for i in range(min(most, 200))]
        turn = itertools.count()
        took, wrong, end = [], [], time.time() + seconds

        def run():
            try:
                c = new()
                while time.time() < end and not wrong:
                    t = time.perf_counter()
                    call(c, "POST", f"/i{n}/_doc" if docs == 1 else f"/i{n}/_bulk", texts[next(turn) % len(texts)])
                    took.append(time.perf_counter() - t)
            except Exception as e:
                wrong.append(e)

        t = time.time()
        ts = [threading.Thread(target=run) for _ in range(clients)]
        [x.start() for x in ts]
        [x.join() for x in ts]
        if wrong or not took:
            if p:
                p.kill()
            sys.exit(f"{what}: {wrong[0]!r}" if wrong else f"{what}: nothing was written")
        took.sort()
        out[what] = (len(took) * docs / (time.time() - t), took[len(took) // 2] * 1000, took[int(len(took) * 0.99)] * 1000)
    if p:
        p.send_signal(signal.SIGTERM)
        p.wait()
    else:
        [call(new(), "DELETE", f"/i{n}") for n in range(len(LOADS))]
    return out


runs = {s[0]: [] for s in sides}
for r in range(rounds):
    for name, binary, settings in sides if r % 2 == 0 else sides[::-1]:
        runs[name].append(one(binary, settings))
for what, *_ in LOADS:
    print(what)
    for name, *_ in sides:
        rate, p50, p99 = (statistics.median(x[what][i] for x in runs[name]) for i in range(3))
        print(f"  {name:12} {rate:10.0f} documents/s   p50 {p50:8.2f} ms   p99 {p99:8.2f} ms")
