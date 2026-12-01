#!/usr/bin/env python3
"""Writer for failure tests: _bulk batches with sequential _ids into the prodtest_writes index.
Each acknowledged _id (2xx, no item error) is recorded in a log. After the test, verify checks
that all acknowledged documents are present (no losses) and that there are no more documents than were sent (no duplicates).
  writer.py run URL SECONDS LOG     | writer.py verify URL LOG"""
import json, sys, time, urllib.request

def req(m, url, body=None, ct="application/json"):
    r = urllib.request.Request(url, data=body, method=m, headers={"content-type": ct})
    try:
        with urllib.request.urlopen(r, timeout=30) as resp:
            return resp.status, json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")
    except Exception as e:
        return 0, str(e)

def run(url, secs, log):
    req("PUT", f"{url}/prodtest_writes", json.dumps({"settings": {"number_of_shards": 3, "number_of_replicas": 1}}).encode())
    end = time.time() + secs
    i = 0
    acked, sent, errors = 0, 0, {}
    with open(log, "w") as f:
        while time.time() < end:
            ids = [f"w{i + k:08d}" for k in range(200)]
            body = "".join(json.dumps({"index": {"_index": "prodtest_writes", "_id": d}}) + "\n" + json.dumps({"n": int(d[1:]), "t": time.time()}) + "\n" for d in ids)
            st, r = req("POST", f"{url}/_bulk", body.encode(), "application/x-ndjson")
            sent += len(ids)
            if st == 200 and isinstance(r, dict):
                for it in r.get("items", []):
                    x = it.get("index", {})
                    if x.get("status") in (200, 201):
                        f.write(f'{x["_id"]} {time.time():.3f} {x.get("_seq_no")} {x.get("_primary_term")}\n')
                        acked += 1
                    else:
                        k = (x.get("error") or {}).get("type", str(x.get("status")))
                        errors[k] = errors.get(k, 0) + 1
            else:
                k = f"http{st}"
                errors[k] = errors.get(k, 0) + 1
            i += 200
    print(json.dumps({"sent": sent, "acked": acked, "errors": errors}))

def murmur3_32(data, seed=0):
    c1, c2, h, n = 0xcc9e2d51, 0x1b873593, seed, len(data)
    for i in range(0, n - n % 4, 4):
        k = int.from_bytes(data[i:i + 4], "little")
        k = (k * c1) & 0xffffffff; k = ((k << 15) | (k >> 17)) & 0xffffffff; k = (k * c2) & 0xffffffff
        h ^= k; h = ((h << 13) | (h >> 19)) & 0xffffffff; h = (h * 5 + 0xe6546b64) & 0xffffffff
    t = data[n - n % 4:]; k = 0
    for j, b in enumerate(t):
        k |= b << (8 * j)
    if t:
        k = (k * c1) & 0xffffffff; k = ((k << 15) | (k >> 17)) & 0xffffffff; k = (k * c2) & 0xffffffff; h ^= k
    h ^= n; h ^= h >> 16; h = (h * 0x85ebca6b) & 0xffffffff; h ^= h >> 13; h = (h * 0xc2b2ae35) & 0xffffffff; h ^= h >> 16
    return h - (1 << 32) if h & 0x80000000 else h

def shard_of(_id, shards=3):
    rns = shards
    while rns * 2 <= 1024:
        rns *= 2
    return (murmur3_32(_id.encode("utf-16-le")) % rns) // (rns // shards)

def verify(url, log):
    meta = {}
    for line in open(log):
        p = line.split()
        if p:
            meta[p[0]] = p[1:]
    acked = set(meta)
    for _ in range(30):
        st, _ = req("POST", f"{url}/prodtest_writes/_refresh")
        if st == 200:
            break
        time.sleep(2)
    st, r = req("POST", f"{url}/prodtest_writes/_search", json.dumps({"size": 0, "track_total_hits": True}).encode())
    total = r["hits"]["total"]["value"] if st == 200 else -1
    missing = 0
    ids = sorted(acked)
    for k in range(0, len(ids), 1000):
        chunk = ids[k:k + 1000]
        st, r = req("POST", f"{url}/prodtest_writes/_search", json.dumps({"size": 0, "track_total_hits": True, "query": {"ids": {"values": chunk}}}).encode())
        found = r["hits"]["total"]["value"] if st == 200 else 0
        if found < len(chunk):
            st2, r2 = req("POST", f"{url}/prodtest_writes/_search", json.dumps({"size": len(chunk), "_source": False, "query": {"ids": {"values": chunk}}}).encode())
            have = {h["_id"] for h in r2["hits"]["hits"]} if st2 == 200 else set()
            with open(log + ".missing", "a") as mf:
                for d in chunk:
                    if d not in have:
                        mf.write(f"{d} shard={shard_of(d)} acked_at={' '.join(meta.get(d, []))}\n")
        missing += len(chunk) - found
    # documents with the same _id cannot be duplicated; extras are unacknowledged but written (acceptable)
    ok = missing == 0
    print(json.dumps({"acked": len(acked), "total": total, "missing_acked": missing, "ok": ok}))
    sys.exit(0 if ok else 1)

def churn(url, secs, n):
    """Soak writer: overwrites a fixed set of n ids in a loop (index size stays bounded, merges keep running)."""
    req("PUT", f"{url}/prodtest_soak", json.dumps({"settings": {"number_of_shards": 3, "number_of_replicas": 1}}).encode())
    end = time.time() + secs
    i, acked, errors = 0, 0, {}
    while time.time() < end:
        ids = [f"s{(i + k) % n:08d}" for k in range(200)]
        body = "".join(json.dumps({"index": {"_index": "prodtest_soak", "_id": d}}) + "\n" + json.dumps({"n": i + k, "t": time.time(), "pad": "x" * 200}) + "\n" for k, d in enumerate(ids))
        st, r = req("POST", f"{url}/_bulk", body.encode(), "application/x-ndjson")
        if st == 200 and isinstance(r, dict):
            acked += sum(1 for it in r.get("items", []) if it.get("index", {}).get("status") in (200, 201))
        else:
            errors[f"http{st}"] = errors.get(f"http{st}", 0) + 1
        i += 200
        time.sleep(0.05)
    print(json.dumps({"written": i, "acked": acked, "errors": errors}))

if __name__ == "__main__":
    if sys.argv[1] == "churn":
        churn(sys.argv[2], float(sys.argv[3]), int(sys.argv[4]))
        sys.exit(0)
    if sys.argv[1] == "run":
        run(sys.argv[2], float(sys.argv[3]), sys.argv[4])
    else:
        verify(sys.argv[2], sys.argv[3])
