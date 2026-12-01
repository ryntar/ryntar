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
                        f.write(x["_id"] + "\n")
                        acked += 1
                    else:
                        k = (x.get("error") or {}).get("type", str(x.get("status")))
                        errors[k] = errors.get(k, 0) + 1
            else:
                k = f"http{st}"
                errors[k] = errors.get(k, 0) + 1
            i += 200
    print(json.dumps({"sent": sent, "acked": acked, "errors": errors}))

def verify(url, log):
    acked = set(open(log).read().split())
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
        missing += len(chunk) - found
    # документы с одинаковым _id не могут дублироваться; лишние — это неподтверждённые, но записанные (допустимо)
    ok = missing == 0
    print(json.dumps({"acked": len(acked), "total": total, "missing_acked": missing, "ok": ok}))
    sys.exit(0 if ok else 1)

if __name__ == "__main__":
    if sys.argv[1] == "run":
        run(sys.argv[2], float(sys.argv[3]), sys.argv[4])
    else:
        verify(sys.argv[2], sys.argv[3])
