#!/bin/bash
# Санитайзеры и miri (нужен nightly: rustup toolchain install nightly --component miri,rust-src).
# Использование: scripts/sanitizers.sh [miri|asan|tsan|all]   (логи — в $SAN_LOG_DIR, по умолчанию target/san-logs)
set -u
cd "$(dirname "$0")/.."
WHAT="${1:-all}"
LOG="${SAN_LOG_DIR:-target/san-logs}"
mkdir -p "$LOG"
HOST=$(rustc -vV | sed -n 's/host: //p')
export PROPTEST_CASES="${PROPTEST_CASES:-16}"
export CDB_FUZZ_ITERS="${CDB_FUZZ_ITERS:-300}"
export CDB_SOAK_CYCLES="${CDB_SOAK_CYCLES:-60}"
export CDB_STRESS_ROUNDS="${CDB_STRESS_ROUNDS:-8}"
run() { # имя, команда...
  local name=$1; shift
  echo "== $name"
  if "$@" > "$LOG/$name.log" 2>&1; then echo "   OK"; else echo "   FAILED (см. $LOG/$name.log)"; fi
  grep -E "^test result" "$LOG/$name.log" | awk '{p+=$4; f+=$6} END {print "   passed:", p+0, "failed:", f+0}'
}
if [ "$WHAT" = miri ] || [ "$WHAT" = all ]; then
  # Внешние функции (zstd, sysctl, mmap, flock) miri не исполняет — такие тесты пропускаются.
  # miri: весь unsafe, доступный интерпретатору (кодеки, битовые карты, учёт памяти, логгер, кэш, выражения)
  MIRIFLAGS="-Zmiri-disable-isolation" PROPTEST_CASES=2 run miri-codec cargo +nightly miri test -p cdb-codec --lib -- --skip presence_modes_and_sizes --skip alp_is_compact --skip accuracy --skip compress::tests
  MIRIFLAGS="-Zmiri-disable-isolation" run miri-common cargo +nightly miri test -p cdb-common --lib -- --skip concurrent_never_exceeds --skip config:: --skip sysinfo::
  MIRIFLAGS="-Zmiri-disable-isolation" PROPTEST_CASES=2 run miri-format cargo +nightly miri test -p cdb-format --lib -- --skip all_backends --skip concurrent
fi
if [ "$WHAT" = asan ] || [ "$WHAT" = all ]; then
  RUSTFLAGS="-Zsanitizer=address" CARGO_TARGET_DIR=target/asan run asan cargo +nightly test -Zbuild-std --target "$HOST" -p cdb-codec -p cdb-format -p cdb-engine --lib --tests
fi
if [ "$WHAT" = tsan ] || [ "$WHAT" = all ]; then
  RUSTFLAGS="-Zsanitizer=thread" CARGO_TARGET_DIR=target/tsan run tsan cargo +nightly test -Zbuild-std --target "$HOST" -p cdb-common -p cdb-format -p cdb-engine --lib --tests
fi
