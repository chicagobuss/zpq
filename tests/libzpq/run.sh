#!/usr/bin/env bash
# Build libzpq and run its C ABI test, plain and under AddressSanitizer, then the Python binding and service tests, and
# the differential corpus through libzpq, the CLI and the Lambda (byte-identical answers and files).
# Run from the repo root. LOOP sets the RSS check's call count (default 10000; the ASan run uses a tenth); CYCLES the
# open/run/close cycles both runs make (default 1000), which LeakSanitizer checks where it exists. JOBS is zig's -j.
set -euo pipefail
LOOP=${LOOP:-10000}
CYCLES=${CYCLES:-1000}
PY=${PYTHON:-python3}
ZIG=${ZIG:-zig} # may be a command with a prefix, e.g. "zpq-heavy zig"
OPT=${OPTIMIZE:-ReleaseSafe}
JOBS=${JOBS:-$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 4)}
STRIP_ARGS=()
case "${ZIG_STRIP:-}" in
  true|1) STRIP_ARGS=(-Dstrip=true) ;;
esac
MAXRSS_ARGS=()
if [ -x tools/check/run_tier.sh ]; then
  maxrss=$(tools/check/run_tier.sh --print-maxrss || true)
  if [ -n "$maxrss" ]; then
    MAXRSS_ARGS=(--maxrss "$maxrss")
  fi
fi
# -Dengine-switch lets sql_differential.py and arrow_differential.py ask both engines of the same programs (ZPQ_ENGINE).
# Prepend --maxrss and guard empty arrays for bash <=4.3 (macOS /bin/bash 3.2) under `set -u`.
# Safe in full tier because libzpq is the final stage (no concurrent outer compiles).
$ZIG build ${MAXRSS_ARGS[@]+"${MAXRSS_ARGS[@]}"} libzpq -Dengine-switch -Doptimize="$OPT" ${STRIP_ARGS[@]+"${STRIP_ARGS[@]}"} -j"$JOBS"
$ZIG build ${MAXRSS_ARGS[@]+"${MAXRSS_ARGS[@]}"} -Dengine-switch -Doptimize="$OPT" ${STRIP_ARGS[@]+"${STRIP_ARGS[@]}"} -j"$JOBS" # the CLI and the Lambda the differential compares with
lib=$PWD/zig-out/lib
# LeakSanitizer is part of Linux's ASan only: macOS's refuses detect_leaks=1 and aborts. There the ASan run still
# checks every access; leaks are checked on Linux.
case $(uname -s) in
  Darwin) so=$lib/libzpq.dylib leaks=0 ;;
  *) so=$lib/libzpq.so leaks=1 ;;
esac
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
$ZIG cc -O1 -g -o "$out/test_abi" tests/libzpq/test_abi.c -Izig-out/include -L"$lib" -lzpq -lpthread -Wl,-rpath,"$lib"
"$out/test_abi" "$LOOP" "$CYCLES"
# zig cc carries no sanitizer runtime: the system compiler's. use_sigaltstack=0: every thread zpq starts installs
# Zig's own signal stack, which ASan would otherwise try to unmap as its own when the thread exits.
${CC:-gcc} -O1 -g -fsanitize=address -fno-omit-frame-pointer -o "$out/test_abi_asan" tests/libzpq/test_abi.c \
  -Izig-out/include -L"$lib" -lzpq -lpthread -Wl,-rpath,"$lib"
ASAN_OPTIONS=detect_leaks=$leaks:abort_on_error=1:use_sigaltstack=0 "$out/test_abi_asan" $((LOOP / 10)) "$CYCLES"
ZPQ_LIB="$so" "$PY" tests/libzpq/test_python.py
# Arrow batches in Python, then who frees what in C, over the file that the Python check wrote.
ZPQ_LIB="$so" PYTHONPATH=python "$PY" python/check_arrow.py --out "$out/arrow"
$ZIG cc -O1 -g -o "$out/test_arrow" src/libzpq/test_arrow.c -Izig-out/include -L"$lib" -lzpq -Wl,-rpath,"$lib"
"$out/test_arrow" "$out/arrow/all_types.parquet"
${CC:-gcc} -O1 -g -fsanitize=address -fno-omit-frame-pointer -o "$out/test_arrow_asan" src/libzpq/test_arrow.c \
  -Izig-out/include -L"$lib" -lzpq -Wl,-rpath,"$lib"
ASAN_OPTIONS=detect_leaks=$leaks:abort_on_error=1:use_sigaltstack=0 "$out/test_arrow_asan" "$out/arrow/all_types.parquet"
ZPQ_LIB="$so" "$PY" tests/libzpq/write_publication.py
ZPQ_LIB="$so" "$PY" tests/libzpq/finalize_failure.py
# Opening and closing libzpq leaves a host's SIGPIPE disposition as it was, and a closed peer kills nothing.
"$PY" tests/libzpq/sigpipe.py "$so" x
# The differential corpus needs DuckDB and pyarrow (tests/libzpq/corpus.py), as the repository's own gate does.
ZPQ_LIB="$so" "$PY" tests/libzpq/differential.py

ZPQ_LIB="$so" "$PY" tests/libzpq/sql_differential.py
ZPQ_LIB="$so" "$PY" tests/libzpq/arrow_differential.py
