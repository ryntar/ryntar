# run.sh <container> <script> <port>
C=$1; S=$2; P=$3
up(){ until curl -fs localhost:$P/_cluster/health >/dev/null 2>&1; do sleep 0.5; done; sleep 2; }
drop(){ docker run --rm --privileged alpine sh -c 'sync; echo 3 > /proc/sys/vm/drop_caches'; }
restart(){ docker restart $C >/dev/null; drop; up; }
for i in 1 2 3 4 5; do restart; python3 $S cold 1 false; done > $C-restart.jsonl
[ $S = les.py ] && for i in 1 2 3 4 5; do restart; python3 $S coldprof 1 false; done > $C-restartprof.jsonl
python3 $S warm 30 false >/dev/null
for i in 1 2 3 4 5; do drop; python3 $S coldpage 1 false; done > $C-pagecache.jsonl
python3 $S warm 30 false >/dev/null; python3 $S warm 100 false > $C-warm.json
python3 $S c 1 true >/dev/null; python3 $S cached 100 true > $C-cached.json
