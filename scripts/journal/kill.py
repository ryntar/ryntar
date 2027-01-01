#!/usr/bin/env python3
"""Kills a server at random moments of a load and checks that every acknowledged write is there after its restart.

kill.py SERVER_BINARY DATA_DIR [ROUNDS] [PORT]

Each client owns its documents, so the last acknowledged write of a document is what must be read back. A write that got no
answer before the kill may be there or not. DATA_DIR is emptied at the start: it has to be new, or of an earlier run."""
import http.client, json, os, random, signal, subprocess, sys, threading, time

from own import emptied

binary, data = sys.argv[1], sys.argv[2]
rounds = int(sys.argv[3]) if len(sys.argv) > 3 else 12
port = int(sys.argv[4]) if len(sys.argv) > 4 else 19377
CLIENTS = 8


def start():
    log = open(data + ".log", "ab")
    p = subprocess.Popen([binary, "--data-dir", data, "--http-addr", f"127.0.0.1:{port}", "--memory-limit", os.environ.get("MEMORY", "1GB")], stdout=log, stderr=log)
    t = time.time()
    while True:
        try:
            if call(connect(), "GET", "/_cluster/health")[0] == 200:
                return p, time.time() - t
        except OSError:
            pass
        if p.poll() is not None or time.time() - t > 120:
            sys.exit(f"the server does not start, see {data}.log")
        time.sleep(0.02)


def connect():
    return http.client.HTTPConnection("127.0.0.1", port, timeout=60)


def call(c, method, path, body=None):
    if isinstance(body, dict):
        body = json.dumps(body)
    c.request(method, path, body, {"Content-Type": "application/json"})
    r = c.getresponse()
    return r.status, json.loads(r.read() or b"{}")


class Client(threading.Thread):
    """`known`: id -> the source as of the last acknowledged write, None once deleted; `open`: id -> what a
    write without answer may have left there, one after the other (a bulk may have a document twice)"""

    def __init__(self, n, known, stop, seed):
        super().__init__()
        self.n, self.known, self.stop, self.r = n, known, stop, random.Random(seed)
        self.open, self.acked, self.wrong = {}, 0, []

    def run(self):
        c, r = connect(), self.r
        try:
            while not self.stop.is_set():
                index = r.choice(["a", "b", f"new{r.randrange(40)}"])
                kind = r.random()
                key = lambda: (index, f"{self.n}-{r.randrange(400)}")
                doc = lambda: {"v": r.randrange(1 << 40), "t": "some words of a text", f"f{r.randrange(30)}": r.randrange(9)}
                if kind < 0.35:
                    k = key()
                    d = doc()
                    self.open = {k: [d]}
                    s, a = call(c, "PUT", f"/{index}/_doc/{k[1]}", d)
                    self.done(s in (200, 201), s, a)
                elif kind < 0.45:
                    k = key()
                    self.open = {k: [None]}
                    s, a = call(c, "DELETE", f"/{index}/_doc/{k[1]}")
                    self.done(s in (200, 404), s, a)
                elif kind < 0.5:
                    s, a = call(c, "POST", f"/{index}/_refresh")
                else:
                    ops, lines = {}, []
                    for _ in range(r.choice([5, 50, 300])):
                        k = key()
                        if r.random() < 0.1:
                            ops.setdefault(k, []).append(None)
                            lines.append(json.dumps({"delete": {"_id": k[1]}}))
                        else:
                            d = doc()
                            ops.setdefault(k, []).append(d)
                            lines += [json.dumps({"index": {"_id": k[1]}}), json.dumps(d)]
                    self.open = ops
                    s, a = call(c, "POST", f"/{index}/_bulk", "\n".join(lines) + "\n")
                    good = s == 200 and all(next(iter(i.values()))["status"] in (200, 201, 404) for i in a["items"])
                    self.done(good, s, a)
        except (OSError, http.client.HTTPException, ValueError):
            if not self.stop.is_set():
                self.wrong.append("the connection broke before the kill")
        except Exception as e:
            self.wrong.append(f"the client ended: {e!r}")

    def done(self, good, status, answer):
        if good:
            self.known.update({k: v[-1] for k, v in self.open.items()})
            self.acked += len(self.open)
        else:
            self.wrong.append(f"{status} {json.dumps(answer)[:300]}")
        self.open = {}


emptied(data)
known = [{} for _ in range(CLIENTS)]
server, _ = start()
total = lost = 0
for n in range(rounds):
    stop = threading.Event()
    clients = [Client(i, known[i], stop, n * 100 + i) for i in range(CLIENTS)]
    [c.start() for c in clients]
    time.sleep(random.Random(n).uniform(0.2, 3))
    stop.set()
    server.send_signal(signal.SIGKILL)
    server.wait()
    [c.join() for c in clients]
    server, took = start()
    c = connect()
    bad, before = [], [set(cl.known) for cl in clients]
    for cl in clients:
        bad += cl.wrong
        by = {}
        for (index, i), d in cl.known.items():
            by.setdefault(index, []).append((i, d))
        for index, docs in by.items():
            s, a = call(c, "POST", f"/{index}/_mget", {"ids": [i for i, _ in docs]})
            for (i, d), got in zip(docs, a.get("docs") or [{}] * len(docs)):
                now = got.get("_source")
                if now in cl.open.get((index, i), []):
                    d = cl.known[(index, i)] = now
                if now != d:
                    # (counted once, not in every round from here on)
                    cl.known[(index, i)] = now
                    bad.append(f"[{index}/{i}] (in a write without answer: {(index, i) in cl.open}) is {str(got)[:200]}, acknowledged was {d}")
        # (what had no answer is known from here on by what is there)
        for (index, i), left in cl.open.items():
            s, a = call(c, "GET", f"/{index}/_doc/{i}")
            cl.known[(index, i)] = now = a.get("_source")
            if now is not None and now not in left and (index, i) not in before[cl.n]:
                bad.append(f"[{index}/{i}] is {now}, which nobody wrote")
    acked = sum(cl.acked for cl in clients)
    total += acked
    lost += len(bad)
    print(f"round {n + 1}: {acked} acknowledged, start {took:.2f} s, wrong {len(bad)}", *bad[:5], sep="\n  " if bad else "", flush=True)
server.kill()
server.wait()
print(f"{total} acknowledged operations, {rounds} kills, {lost} wrong")
sys.exit(lost > 0)
