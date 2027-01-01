#!/bin/sh
# Runs units of the test suite of Redis against the kv module.
#
#   scripts/kv-redis-tests.sh REDIS_SRC KV_BINARY [UNIT...]
#
# REDIS_SRC: an unpacked source tree of Redis 7.4 (its tests/ are used, nothing is built). KV_BINARY: an
# x86-64/arm64 Linux build of examples/kv-server. Units default to the data types. Tests that need what kv does
# not have (MIGRATE, MONITOR, ACL, DEBUG, values dumped by a Redis...) are skipped by name, listed with the reasons in
# crates/rdb-kv/tests/redis-suite/skip.txt; when a unit stops on such a command, add the test there
# with the reason and run the unit again.
set -e
SRC=$1; BIN=$2; shift 2
[ -x "$SRC/runtest" ] || { echo "$SRC: no runtest here (give the unpacked tree, e.g. .../redis-7.4.2)" >&2; exit 2; }
UNITS=${*:-type/incr type/string type/hash type/set type/zset type/list type/list-2 type/list-3 type/stream type/stream-cgroups}
HERE=$(cd "$(dirname "$0")/.." && pwd)
SKIP=$HERE/crates/rdb-kv/tests/redis-suite/skip.txt
docker network create kvt >/dev/null 2>&1 || true
docker rm -f kvsuite kvsuite-tcl >/dev/null 2>&1 || true
trap 'docker rm -f kvsuite kvsuite-tcl >/dev/null 2>&1 || true' EXIT
docker run -d --rm --name kvsuite --network kvt -m 1g -v "$BIN":/kv:ro debian:bookworm-slim /kv 0.0.0.0:6379 >/dev/null
docker run -d --rm --name kvsuite-tcl --network kvt -m 512m -v "$SRC":/src:ro -v "$SKIP":/skip.txt:ro \
  debian:bookworm-slim sleep infinity >/dev/null
bad=0
docker exec kvsuite-tcl sh -c 'apt-get -qq update >/dev/null && apt-get -qq install -y tcl procps >/dev/null && cp -r /src /r'
for u in $UNITS; do
  log=/tmp/$(echo "$u" | tr / _).log
  docker exec kvsuite-tcl sh -c "cd /r && grep -v '^#' /skip.txt | grep -v '^\s*\$' | sed 's/ *#.*//' > /tmp/skip && \
    timeout 900 ./runtest --host kvsuite --port 6379 --singledb --single unit/$u --skipfile /tmp/skip \
      --tags -needs:debug --tags -needs:repl --tags -needs:config-maxmemory --tags -needs:save --timeout 30 \
      > $log 2>&1 || echo '[exception] runtest failed or was stopped' >> $log
    printf '%-22s ok %4s  err %3s  exception %s\n' $u \$(grep -c '^\[ok\]' $log) \$(grep -c '^\[err\]' $log) \$(grep -c '^\[exception\]' $log)
    grep -E '^\[err\]|^\[exception\]' -A2 $log | head -20
    grep -q '^\[ok\]' $log && ! grep -qE '^\[err\]|^\[exception\]' $log" || bad=1
done
docker rm -f kvsuite kvsuite-tcl >/dev/null
[ $bad = 0 ] || echo "some units failed, or ran no test" >&2
exit $bad
