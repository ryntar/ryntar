#!/usr/bin/env python3
"""Fan-out of PUBLISH: N subscribers on one channel, the delay from PUBLISH to each delivery.

    kv-fanout.py HOST:PORT [SUBSCRIBERS] [MESSAGES] [RATE] [PROCESSES]

SUBSCRIBERS connections (default 10000) subscribe to one channel, spread over PROCESSES worker processes
(default 4). A publisher then sends MESSAGES messages (default 200) at RATE per second (default 20), each
carrying the time it was sent. Prints one JSON line: deliveries, messages lost, and the delay from PUBLISH to
delivery (p50, p99, max, ms) over all deliveries; with RATE 0 the messages go as fast as possible and the
line gives the deliveries per second instead.
"""
import asyncio
import json
import multiprocessing as mp
import socket
import sys
import time


def enc(*args):
    out = b"*%d\r\n" % len(args)
    for a in args:
        a = a if isinstance(a, bytes) else str(a).encode()
        out += b"$%d\r\n%s\r\n" % (len(a), a)
    return out


async def subscriber(host, port, ready, out, n_msgs, deadline):
    r, w = await asyncio.open_connection(host, port, limit=1 << 20)
    w.write(enc("SUBSCRIBE", "fan"))
    await w.drain()
    # *3 $9 subscribe $3 fan :1
    for _ in range(6):
        await r.readline()
    ready.release()
    got = 0
    try:
        while got < n_msgs:
            left = deadline[0] - time.time()
            if left <= 0:
                break
            line = await asyncio.wait_for(r.readline(), left)  # *3
            if not line:
                break
            for _ in range(4):  # $7 message $3 fan
                await r.readline()
            await r.readline()  # $len
            payload = await r.readline()
            now = time.time_ns()
            out.append((now - int(payload[:-2])) / 1e6)
            got += 1
    except (asyncio.TimeoutError, ConnectionError):
        pass
    w.close()


def worker(host, port, n, n_msgs, q_ready, q_go, q_out):
    async def main():
        ready = asyncio.Semaphore(0)
        out = []
        deadline = [time.time() + 3600]
        tasks = []
        for i in range(n):
            tasks.append(asyncio.create_task(subscriber(host, port, ready, out, n_msgs, deadline)))
            if i % 200 == 199:
                await asyncio.sleep(0.01)
        for _ in range(n):
            await ready.acquire()
        q_ready.put(n)
        # the publisher says when the last message went out; wait a little more for deliveries
        end = await asyncio.get_running_loop().run_in_executor(None, q_go.get)
        deadline[0] = end + 10
        await asyncio.gather(*tasks)
        q_out.put(out)

    asyncio.run(main())


def pct(v, p):
    if not v:
        return None
    return round(v[min(len(v) - 1, int(len(v) * p))], 3)


def main():
    host, port = sys.argv[1].rsplit(":", 1)
    port = int(port)
    subs = int(sys.argv[2]) if len(sys.argv) > 2 else 10000
    msgs = int(sys.argv[3]) if len(sys.argv) > 3 else 200
    rate = float(sys.argv[4]) if len(sys.argv) > 4 else 20
    procs = int(sys.argv[5]) if len(sys.argv) > 5 else 4
    q_ready, q_out = mp.Queue(), mp.Queue()
    gos = [mp.Queue() for _ in range(procs)]
    ps = []
    for i in range(procs):
        n = subs // procs + (1 if i < subs % procs else 0)
        p = mp.Process(target=worker, args=(host, port, n, msgs, q_ready, gos[i], q_out))
        p.start()
        ps.append(p)
    for _ in range(procs):
        q_ready.get()
    pub = socket.create_connection((host, port))
    f = pub.makefile("rb")
    t0 = time.time()
    receivers = []
    for i in range(msgs):
        if rate > 0:
            wait = t0 + i / rate - time.time()
            if wait > 0:
                time.sleep(wait)
        pub.sendall(enc("PUBLISH", "fan", time.time_ns()))
        receivers.append(int(f.readline()[1:]))
    t1 = time.time()
    for g in gos:
        g.put(time.time())
    delays = []
    for _ in range(procs):
        delays.extend(q_out.get())
    t2 = time.time()
    for p in ps:
        p.join()
    delays.sort()
    expect = subs * msgs
    res = {
        "subscribers": subs,
        "messages": msgs,
        "rate": rate,
        "receivers_min": min(receivers),
        "deliveries": len(delays),
        "lost": expect - len(delays),
        "p50_ms": pct(delays, 0.50),
        "p99_ms": pct(delays, 0.99),
        "max_ms": round(delays[-1], 3) if delays else None,
    }
    if rate == 0:
        # deliveries per second: until the last delivery (the largest delay after the last publish)
        span = (t1 - t0) + (delays[-1] / 1000 if delays else 0)
        res["deliveries_per_s"] = round(len(delays) / span) if span > 0 else None
    print(json.dumps(res))


if __name__ == "__main__":
    main()
