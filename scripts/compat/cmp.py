# Compares the responses of a reference Elasticsearch (REF_PORT, default 9203) and ryntar (PORT, default
# 9302) to the requests of a file.
# cmp.py <file of requests>: lines "METHOD PATH [json body]"; "#" comments; "!" prefix = setup (status only);
# "SLEEP <seconds>" waits (for background work such as ILM)
import http.client,json,sys,re,os,time
def call(port,m,p,b):
    c=http.client.HTTPConnection("localhost",port,timeout=120)
    c.request(m,p,b.encode() if b else b,{"Content-Type":"application/x-ndjson" if "_bulk" in p else "application/json"})
    r=c.getresponse(); d=r.read()
    try: return r.status,json.loads(d)
    except Exception: return r.status,d.decode(errors='replace')
DROP={"took","uuid","creation_date","index_uuid","_shards","cluster_uuid","node","_primary_term",
      # ES|QL execution statistics and clock times
      "cpu_nanos","completion_time_in_millis","start_time_in_millis","expiration_time_in_millis","documents_found","values_loaded","rows_emitted","bytes_read","read_nanos"}
def norm(x):
    if isinstance(x,dict): return {k:norm(v) for k,v in x.items() if k not in DROP and k!="timestamp"}
    if isinstance(x,list): return [norm(v) for v in x]
    return x
ok=bad=0
for line in open(sys.argv[1]):
    line=line.rstrip('\n')
    if not line.strip() or line.startswith('#'): continue
    if line.startswith('SLEEP '): time.sleep(float(line[6:])); continue
    setup=line.startswith('!'); line=line.lstrip('!')
    parts=line.split(' ',2); m,p=parts[0],parts[1]; b=parts[2].replace('\\n','\n') if len(parts)>2 else None
    a=call(int(os.environ.get("REF_PORT","9203")),m,p,b); r=call(int(os.environ.get("PORT","9302")),m,p,b)
    if setup:
        if a[0]//100!=r[0]//100: print("SETUP DIFF",m,p,a[0],r[0],str(r[1])[:300])
        continue
    if a[0]==r[0] and norm(a[1])==norm(r[1]): ok+=1; continue
    bad+=1; print("DIFF",m,p,a[0],r[0]); print("  es    ",json.dumps(norm(a[1]),sort_keys=True)[:700]); print("  ryntar",json.dumps(norm(r[1]),sort_keys=True)[:700])
print(f"{ok} same, {bad} differ")
