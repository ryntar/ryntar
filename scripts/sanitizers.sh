#!/bin/bash
# Sanitizers and miri (requires nightly: rustup toolchain install nightly --component miri,rust-src).
# Usage: scripts/sanitizers.sh [miri|miri-codec|miri-common|miri-format|asan|tsan|all]   (logs go to $SAN_LOG_DIR, default target/san-logs)
# Exit status: 0 only if every step built and passed; non-zero if any step failed (CI relies on it).
set -u
cd "$(dirname "$0")/.."
WHAT="${1:-all}"
# (the toolchain with the components: CI installs one of a fixed date)
NIGHTLY="${NIGHTLY:-nightly}"
LOG="${SAN_LOG_DIR:-target/san-logs}"
mkdir -p "$LOG"
HOST=$(rustc -vV | sed -n 's/host: //p')
export PROPTEST_CASES="${PROPTEST_CASES:-16}"
export RDB_FUZZ_ITERS="${RDB_FUZZ_ITERS:-300}"
export RDB_SOAK_CYCLES="${RDB_SOAK_CYCLES:-60}"
export RDB_STRESS_ROUNDS="${RDB_STRESS_ROUNDS:-8}"
# (the limits of time of the tests: a program under a sanitizer is that many times as slow)
export RDB_TEST_SLOW="${RDB_TEST_SLOW:-10}"
FAILED=0
run() { # name, command...
  local name=$1; shift
  echo "== $name"
  if "$@" > "$LOG/$name.log" 2>&1; then
    echo "   OK"
  else
    echo "   FAILED (see $LOG/$name.log)"
    # (the last lines are of the last test only)
    grep -aE 'panicked at|ERROR: |WARNING: Thread|SUMMARY: |\.\.\. FAILED|signal: ' "$LOG/$name.log" | sort -u | head -n 60 | sed 's/^/   > /'
    tail -n 40 "$LOG/$name.log" | sed 's/^/   | /'
    FAILED=$((FAILED + 1))
  fi
  grep -E "^test result" "$LOG/$name.log" | awk '{p+=$4; f+=$6} END {print "   passed:", p+0, "failed:", f+0}'
}
wants() { [ "$2" = "$1" ] || [ "$2" = all ]; }
# miri does not run external functions (zstd, sysctl, mmap, flock), so such tests are skipped.
# miri: the unsafe code of rdb-codec, rdb-common and rdb-format (codecs, bitmaps, memory accounting, logger, cache). That of
# rdb-kv and rdb-server is not run under it: their tests call C code (Lua, QuickJS, zstd) or start servers.
if wants miri "$WHAT" || [ "$WHAT" = miri-codec ]; then
  MIRIFLAGS="-Zmiri-disable-isolation" PROPTEST_CASES=2 run miri-codec cargo "+$NIGHTLY" miri test --locked -p rdb-codec --lib -- --skip presence_modes_and_sizes --skip alp_is_compact --skip accuracy --skip compress::tests
fi
if wants miri "$WHAT" || [ "$WHAT" = miri-common ]; then
  MIRIFLAGS="-Zmiri-disable-isolation" run miri-common cargo "+$NIGHTLY" miri test --locked -p rdb-common --lib -- --skip concurrent_never_exceeds --skip config:: --skip sysinfo::
fi
if wants miri "$WHAT" || [ "$WHAT" = miri-format ]; then
  MIRIFLAGS="-Zmiri-disable-isolation" PROPTEST_CASES=2 run miri-format cargo "+$NIGHTLY" miri test --locked -p rdb-format --lib -- --skip all_backends --skip concurrent
fi
# rdb-server is in neither of the two: its tests start whole servers that watch the memory of the process, which a sanitizer
# multiplies, and hold them to limits of time. Its unsafe code is seen by its own tests only.
if [ "$WHAT" = asan ] || [ "$WHAT" = all ]; then
  RUSTFLAGS="-Zsanitizer=address" CARGO_TARGET_DIR=target/asan run asan cargo "+$NIGHTLY" test --locked -Zbuild-std --target "$HOST" -p rdb-common -p rdb-codec -p rdb-format -p rdb-engine -p rdb-kv --lib --tests --no-fail-fast
fi
if [ "$WHAT" = tsan ] || [ "$WHAT" = all ]; then
  RUSTFLAGS="-Zsanitizer=thread" CARGO_TARGET_DIR=target/tsan run tsan cargo "+$NIGHTLY" test --locked -Zbuild-std --target "$HOST" -p rdb-common -p rdb-codec -p rdb-format -p rdb-engine -p rdb-kv --lib --tests --no-fail-fast
fi
case "$WHAT" in
  miri | miri-codec | miri-common | miri-format | asan | tsan | all) ;;
  *) echo "unknown mode: $WHAT (expected miri|miri-codec|miri-common|miri-format|asan|tsan|all)" >&2; exit 2 ;;
esac
if [ "$FAILED" -gt 0 ]; then
  echo "== $FAILED step(s) FAILED"
  exit 1
fi
