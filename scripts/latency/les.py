import json, sys, time, http.client, statistics as st
IDX="hedis_scorecard_2025_20250115083000"
Q=json.loads(open("q.json").read())
c=http.client.HTTPConnection("localhost",9200)
def req(body,cache):
    t=time.perf_counter()
    c.request("POST",f"/{IDX}/_search?request_cache={cache}",json.dumps(body).encode(),{"content-type":"application/json"})
    r=json.loads(c.getresponse().read()); return (time.perf_counter()-t)*1e3, r
def prof(r):
    sh=r["profile"]["shards"]
    q=max(sum(x["time_in_nanos"] for x in s["searches"][0]["query"])+sum(x["time_in_nanos"] for x in s["searches"][0]["collector"])+s["searches"][0].get("rewrite_time",0) + sum(a["time_in_nanos"] for a in s.get("aggregations",[])) for s in sh)/1e6
    f=max(s.get("fetch",{}).get("time_in_nanos",0) for s in sh)/1e6
    return q,f
mode,reps,cache=sys.argv[1],int(sys.argv[2]),sys.argv[3]
res={}
for n,b in Q.items():
    tots=[];tk=[]
    pq=[];pf=[]
    if mode=="coldprof":
        _,r=req(dict(b,profile=True),"false"); q,f=prof(r); res[n]=dict(shard_query=q,fetch=f); continue
    for _ in range(reps):
        t,r=req(b,cache); tots.append(t); tk.append(r["took"])
    if mode.startswith("cold"):
        res[n]=dict(client=st.median(tots),took=st.median(tk)); continue
    for _ in range(reps):
        _,r=req(dict(b,profile=True),"false"); q,f=prof(r); pq.append(q); pf.append(f)
    res[n]=dict(client=st.median(tots),took=st.median(tk),shard_query=st.median(pq),fetch=st.median(pf))
print(json.dumps({mode:res}))
