#!/usr/bin/env python3
"""Kill -9 under load: no write acknowledged in `always` mode may be lost.

    kv-kill.py HOST:PORT KILL_CMD START_CMD [SECONDS]

Writers INCR their own counters and XADD to a stream, remembering what was acknowledged; KILL_CMD kills the
server (kill -9), START_CMD starts it again on the same data; then every counter must be at least its last
acknowledged value and every acknowledged stream id must be there.
"""
import socket
import subprocess
import sys
import threading
import time


def conn(addr):
    h, p = addr.rsplit(":", 1)
    s = socket.create_connection((h, int(p)), timeout=5)
    return s, s.makefile("rb")


def call(s, f, *args):
    out = b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in (x.encode() for x in args))
    s.sendall(out)
    l = f.readline()
    if l[:1] == b"$":
        n = int(l[1:-2])
        return None if n < 0 else f.read(n + 2)[:-2].decode()
    if l[:1] == b":":
        return int(l[1:-2])
    if l[:1] == b"-":
        raise RuntimeError(l.decode())
    return l.decode().strip()


def main():
    addr, kill, start = sys.argv[1], sys.argv[2], sys.argv[3]
    secs = float(sys.argv[4]) if len(sys.argv) > 4 else 3
    acked = {}
    ids = []
    lock = threading.Lock()
    stop = time.time() + secs

    def writer(i):
        try:
            s, f = conn(addr)
            while time.time() < stop + 10:
                v = call(s, f, "INCR", f"c:{i}")
                if not isinstance(v, int):
                    raise RuntimeError(f"INCR replied {v!r}")
                acked[i] = v  # (at once: the kill may come before the next reply; the key is of this thread alone)
                x = call(s, f, "XADD", "log", "*", "w", str(i), "v", str(v))
                if not x:
                    raise RuntimeError("XADD got no reply")
                with lock:
                    ids.append(x)
        except Exception as e:
            errs.append(repr(e))

    errs = []
    ts = [threading.Thread(target=writer, args=(i,)) for i in range(16)]
    for t in ts:
        t.start()
    # with REWRITE=1 the journal is rewritten (a snapshot is written) in the middle of the load
    import os
    if os.environ.get("REWRITE"):
        for _ in range(3):
            time.sleep(secs / 4)
            r, rf = conn(addr)
            print("BGREWRITEAOF:", call(r, rf, "BGREWRITEAOF"))
        time.sleep(secs / 4)
    else:
        time.sleep(secs)
    subprocess.run(kill, shell=True, check=True)
    for t in ts:
        t.join()
    if len(errs) < len(ts):
        print("a writer went on after the kill: the server was not killed")
        sys.exit(2)
    subprocess.run(start, shell=True, check=True)
    for _ in range(100):
        try:
            s, f = conn(addr)
            call(s, f, "PING")
            break
        except Exception:
            time.sleep(0.2)
    lost = 0
    for i, v in acked.items():
        now = int(call(s, f, "GET", f"c:{i}") or 0)
        if now < v:
            lost += 1
            print(f"counter c:{i}: acknowledged {v}, after restart {now}")
    have = set()
    cur = "-"
    while True:
        s.sendall(b"*6\r\n$6\r\nXRANGE\r\n$3\r\nlog\r\n$%d\r\n%s\r\n$1\r\n+\r\n$5\r\nCOUNT\r\n$5\r\n10000\r\n" % (len(cur), cur.encode()))
        n = int(f.readline()[1:-2])
        if n <= 0:
            break
        last = None
        for _ in range(n):
            f.readline()
            l = f.readline()
            idn = f.read(int(l[1:-2]) + 2)[:-2].decode()
            m = int(f.readline()[1:-2])
            for _ in range(m):
                l = f.readline()
                f.read(int(l[1:-2]) + 2)
            have.add(idn)
            last = idn
        if n < 10000:
            break
        cur = "(" + last
    print("writers ended with:", sorted(set(e[:60] for e in errs))[:4])
    missing = [x for x in ids if x not in have]
    print(f"writes acknowledged: {sum(acked.values())} counters, {len(ids)} stream entries; "
          f"counters behind: {lost}, stream entries missing: {len(missing)}")
    if not acked or not ids:
        print("nothing was acknowledged: this shows nothing")
        sys.exit(2)
    sys.exit(1 if lost or missing else 0)


if __name__ == "__main__":
    main()
