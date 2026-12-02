import json, sys, time, http.client, subprocess, statistics as st
IDX="hedis_scorecard_2025_20250115083000"
Q={
 "text_hits10": {"size":10,"query":{"match":{"desc_en":"diabetes wellness"}}},
 "filter_sort": {"size":10,"query":{"bool":{"filter":[{"term":{"payer_id":"P34"}},{"range":{"rate":{"gte":0.5}}}]}},"sort":[{"rate":"desc"}]},
 "agg_size0":   {"size":0,"query":{"term":{"year":"2025"}},"aggs":{"m":{"terms":{"field":"measure_code","size":20},"aggs":{"r":{"avg":{"field":"rate"}}}}}},
}
c=http.client.HTTPConnection("localhost",9211)
def run(name,cache):
    b=json.dumps(Q[name]).encode()
    t=time.perf_counter()
    c.request("POST",f"/{IDX}/_search?request_cache={cache}",b,{"content-type":"application/json"})
    r=c.getresponse(); body=r.read()
    tot=(time.perf_counter()-t)*1e3
    return tot,len(body)
def logs(n):
    out=subprocess.run(["docker","logs","--tail",str(n),"coredb-rally"],capture_output=True,text=True).stderr.splitlines()
    return [json.loads(l) for l in out if '"slowlog"' in l]
def stages(s):
    q=max([x["ms"] for x in s["stages"] if x["name"]=="shard.query"] or [0])
    f=sum(x["ms"] for x in s["stages"] if x["name"]=="fetch")
    rd=sum(x["ms"] for x in s["stages"] if x["name"]=="reduce")
    return q,f,rd
mode=sys.argv[1]; reps=int(sys.argv[2]); cache=sys.argv[3]
res={}
for name in Q:
    tots=[];sz=0
    for _ in range(reps):
        tt,sz=run(name,cache); tots.append(tt)
    L=logs(reps*3)[-reps:]
    ks=[(s["took_ms"],)+stages(s) for s in L]
    med=lambda i: st.median(k[i] for k in ks)
    res[name]=dict(client=st.median(tots),took=med(0),shard_query=med(1),fetch=med(2),reduce=med(3),bytes=sz,n=reps)
print(json.dumps({mode:res}))
