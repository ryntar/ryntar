#!/usr/bin/env python3
"""A data directory that goes from a version without a journal to one with it, and back: upgrade.py OLD NEW DATA_DIR

DATA_DIR is emptied at the start: it has to be new, or of an earlier run."""
import http.client, json, os, signal, subprocess, sys, time

from own import emptied

old, new, data = sys.argv[1:4]
PORT = 19379


def call(method, path, body=None):
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60)
    c.request(method, path, body and json.dumps(body), {"Content-Type": "application/json"})
    r = c.getresponse()
    return r.status, json.loads(r.read() or b"{}")


class Server:
    def __init__(self, binary):
        self.p = subprocess.Popen([binary, "--data-dir", data, "--http-addr", f"127.0.0.1:{PORT}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(500):
            try:
                if call("GET", "/_cluster/health")[0] == 200:
                    return
            except OSError:
                pass
            time.sleep(0.02)
        self.p.kill()
        sys.exit("the server does not start")

    def put(self, i, v):
        s, r = call("PUT", f"/t/_doc/{i}", {"v": v})
        assert s in (200, 201), r

    def has(self, **want):
        for i, v in want.items():
            s, r = call("GET", f"/t/_doc/{i}")
            assert (r.get("_source") or {}).get("v") == v, (i, v, r)
        call("POST", "/t/_refresh")
        n = call("GET", "/t/_count")[1]["count"]
        assert n == len(want), (n, want)

    def end(self, how):
        self.p.send_signal(how)
        self.p.wait()


stop, kill = signal.SIGTERM, signal.SIGKILL
emptied(data)
s = Server(old)
s.put("a", 1)
s.end(stop)
s = Server(new)
s.has(a=1)
s.put("a", 2)
s.put("b", 1)
s.end(kill)
s = Server(new)
s.has(a=2, b=1)
s.put("c", 1)
s.end(stop)
# an orderly stop leaves nothing in the journal: the old version has everything
s = Server(old)
s.has(a=2, b=1, c=1)
s.put("d", 1)
s.end(stop)
s = Server(new)
s.has(a=2, b=1, c=1, d=1)
s.put("a", 3)
s.end(kill)
# after a crash the old version does not see the journal, and writes on without it: that is what counts afterwards
s = Server(old)
s.has(a=2, b=1, c=1, d=1)
s.put("a", 4)
s.end(stop)
s = Server(new)
s.has(a=4, b=1, c=1, d=1)
s.end(stop)
left = [f for _, _, fs in os.walk(data) for f in fs if f.startswith("journal-")]
print("upgrade, crash, back, and again: every document as expected; set aside:", left)
