#!/bin/bash
# Starts an image of ryntar as README.md says and looks whether it works: the version, a write, a restart on the same
# volume, options and variables, the check of its health. For a release, before it is published.
# Usage: scripts/try_image.sh IMAGE VERSION      (PORT: a free port, default 19200)
set -euo pipefail
IMAGE=$1 VERSION=$2
PORT=${PORT:-19200}
NAME=ryntar-try-$$
AT=http://127.0.0.1:$PORT
fail() { echo "FAILED: $*" >&2; docker logs "$NAME" 2>&1 | tail -n 30 >&2 || true; exit 1; }
gone() { docker rm -f "$NAME" > /dev/null 2>&1 || true; }
trap 'gone; docker volume rm "$NAME" > /dev/null 2>&1 || true' EXIT
up() { # the URL, in 60 s
  for _ in $(seq 60); do
    curl -sf -o /dev/null "$1/_cluster/health" && return
    sleep 1
  done
  fail "no answer at $1"
}

[ "$(docker run --rm "$IMAGE" --version)" = "ryntar-server $VERSION" ] || fail "another version"

docker run -d --name "$NAME" -p "127.0.0.1:$PORT:9200" -v "$NAME:/data" "$IMAGE" > /dev/null
up "$AT"
curl -sf -o /dev/null -XPUT "$AT/a/_doc/1?refresh=true" -H 'content-type: application/json' -d '{"t":"one word"}' ||
  fail "a write"
docker restart -t 130 "$NAME" > /dev/null
up "$AT"
curl -sf "$AT/a/_count?q=t:word" | grep -q '"count":1' || fail "what was written is gone after a restart"
for _ in $(seq 100); do
  health=$(docker inspect -f '{{.State.Health.Status}}' "$NAME")
  [ "$health" = starting ] || break
  sleep 1
done
[ "$health" = healthy ] || fail "the health is $health"
gone

# an option does not take the address and the directory away, and a variable takes the place of one
again() { # WHAT, arguments of docker run...
  local what=$1; shift
  docker run -d --name "$NAME" -v "$NAME:/data" "$@" > /dev/null
  up "$AT"
  curl -sf "$AT/a/_count?q=t:word" | grep -q '"count":1' || fail "the data directory is another one with $what"
  gone
}
again "an option" -p "127.0.0.1:$PORT:9200" "$IMAGE" --log-level warn
again "a variable" -p "127.0.0.1:$PORT:9300" -e RYNTAR_HTTP_ADDR=0.0.0.0:9300 "$IMAGE"
echo "$IMAGE: good"
