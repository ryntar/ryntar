import json, sys, time, http.client, statistics as st, uuid, urllib.parse
Q={
 "text_hits10":"SELECT * FROM hedis WHERE hasAnyTokens(desc_en, ['diabetes','wellness']) LIMIT 10 FORMAT JSONEachRow",
 "filter_sort":"SELECT * FROM hedis WHERE payer_id='P34' AND rate>=0.5 ORDER BY rate DESC LIMIT 10 FORMAT JSONEachRow",
 "agg_size0":"SELECT measure_code, count() c, avg(rate) r FROM hedis WHERE year='2025' GROUP BY measure_code ORDER BY c DESC LIMIT 20 FORMAT JSON",
}
c=http.client.HTTPConnection("localhost",8123)
def req(sql,params=""):
    t=time.perf_counter()
    c.request("POST","/?wait_end_of_query=1"+params,sql.encode())
    r=c.getresponse(); b=r.read(); tot=(time.perf_counter()-t)*1e3
    return tot, r.getheader("X-ClickHouse-Summary"), b
mode,reps,cache=sys.argv[1],int(sys.argv[2]),sys.argv[3]
res={}
EV=["QueryParseMicroseconds","QueryAnalysisMicroseconds","QueryPlanBuildMicroseconds","QueryPlanOptimizeMicroseconds","QueryPipelineBuildMicroseconds","DiskReadElapsedMicroseconds","TextIndexReaderTotalMicroseconds","NetworkSendElapsedMicroseconds"]
tag=uuid.uuid4().hex[:8]
for n,sql in Q.items():
    tots=[];el=[]
    for i in range(reps):
        t,s,_=req(sql,f"&use_query_cache={1 if cache=='true' else 0}&query_id={tag}-{n}-{i}"); tots.append(t); el.append(int(json.loads(s)["elapsed_ns"])/1e6)
    res[n]=dict(client=st.median(tots),server=st.median(el))
req("SYSTEM FLUSH LOGS")
for n in Q:
    cols=",".join(f"median(ProfileEvents['{e}'])/1000" for e in EV)
    _,_,b=req(f"SELECT {cols}, median(query_duration_ms) FROM system.query_log WHERE type='QueryFinish' AND query_id LIKE '{tag}-{n}-%' FORMAT TSV")
    v=[float(x) for x in b.decode().split()]
    res[n].update(parse=v[0],plan=sum(v[1:5]),disk=v[5],textidx=v[6],netsend=v[7])
print(json.dumps({mode:res}))
