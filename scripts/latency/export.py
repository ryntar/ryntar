import json, http.client
c=http.client.HTTPConnection("localhost",9211); IDX="hedis_scorecard_2025_20250115083000"
after=None; n=0; out=open("hedis.ndjson","w")
while True:
    b={"size":5000,"sort":[{"doc_id":"asc"}]}
    if after: b["search_after"]=after
    c.request("POST",f"/{IDX}/_search",json.dumps(b),{"content-type":"application/json"})
    h=json.loads(c.getresponse().read())["hits"]["hits"]
    if not h: break
    for d in h: out.write(json.dumps(d["_source"])+"\n")
    n+=len(h); after=h[-1]["sort"]
print(n)
