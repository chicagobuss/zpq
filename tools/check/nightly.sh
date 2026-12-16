#!/usr/bin/env bash
# Inside the pinned runner container. Use one cache per architecture.
set -euo pipefail
[[ $(git rev-parse HEAD) == "$EXPECT_SHA" && $GITHUB_SHA == "$EXPECT_SHA" ]]
case $MODE in full|fuzz|smoke) ;; *) exit 2;; esac
export PATH=/opt/zig:/opt/duckdb:$PATH
export ZIG_LOCAL_CACHE_DIR=$HOME/.cache/nightly-local
export ZPQ_TEST_PARQUET_DIR=$HOME/.cache/nightly-tests
mkdir -p "$ZPQ_TEST_PARQUET_DIR" zig-out/nightly
jobs=10
[[ $(uname -m) != aarch64 ]] || jobs=4
case $1 in
  prepare)
    [[ $(uname -m) == "$2" && $(zig version) == 0.17.1 ]]
    mkdir -p ~/.cache/zpq-duckdb2
    ln -sfnT /opt/duckdb ~/.cache/zpq-duckdb2/bin-2.0.1
    [[ $(duckdb --version) == v2.0.1* ]]
    [[ $(find -L /opt/clickbench/sub16 -type f -readable -name '*.parquet' | wc -l) == 16 ]]
    test -r /opt/clickbench/sub1/hits_0.parquet
    group=${3:-}
    if [[ $MODE == full && -d /opt/fleet/$EXPECT_SHA && ( -z $group || $group == night-units ) ]]; then
      cp -r "/opt/fleet/$EXPECT_SHA" zig-out/nightly/fleet
    fi
    # A fuzz-only dispatch still needs the pinned Python environment.
    PYTHON=.venv/bin/python bash tools/check/fixtures.sh
    echo "$EXPECT_SHA $MODE $2${group:+ $group} $(command -v zig) $(zig version) $(duckdb --version)" | tee zig-out/nightly/build.txt
    ;;
  binary)
    zig build check-binaries -Dtier=full -j"$jobs" --maxrss 12884901888
    ;;
  full)
    zig build check -Dtier=full -Dclickbench=/opt/clickbench -j"$jobs" --maxrss 12884901888
    ;;
  shard)
    group=${2:?missing shard group}
    zig build check -Dtier=full -Dshard="$group" -Dclickbench=/opt/clickbench -j"$jobs" --maxrss 12884901888
    ;;
  *) exit 2 ;;
esac
