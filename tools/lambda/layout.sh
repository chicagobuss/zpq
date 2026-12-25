#!/usr/bin/env bash
# Regenerate src/lambda/layout.ld, the order of zpq-lambda's code (docs/lambda_capabilities.md).
#
#   tools/lambda/layout.sh <lineitem.parquet> [s3://bucket/folder]
#   tools/lambda/layout.sh trace <arch> <lineitem.parquet> [s3://...]   the same in parts: the long one for x86_64 and
#   tools/lambda/layout.sh list                                         for aarch64, at the same time if you like, then this
#
# Builds zpq-lambda as it is shipped, runs it under qemu-user (qemu-x86_64, qemu-aarch64) to its first /next, and then in
# a new process through each request that `requests` lists; then lists the code that ran, first and in that order. Any
# lineitem slice of ~100k rows will do. The folder on S3 has a copy of it as lineitem.parquet, and full_match.parquet from
# ci/fixtures/parquet; the AWS_* credentials are those in the environment. With S3_ENDPOINT_URL it may be on a stand-in.
# The start still connects to the region's host with TLS, which works with any keys, since it sends no request.
# Run it on the last code before a release: a stale list costs no correctness, but time in every cold start.
set -euo pipefail
cd "$(dirname "$0")/../.."
work=zig-out/lambda-layout

# <name> <event>, one on a line. What a cold start is most often asked for comes first: its code then lies together,
# whatever the later ones add. A file that comes whole with its footer takes a way of its own.
requests() {
  local q1='"filter":"l_shipdate <= DATE '"'"'1998-09-02'"'"'","group_by":"l_returnflag,l_linestatus","aggregate":"sum(l_quantity),sum(l_extendedprice*(1-l_discount)),avg(l_discount),count(*)"'
  local large=${s3:+$s3/lineitem.parquet} small=${s3:-$PWD/ci/fixtures/parquet}/full_match.parquet
  echo "count {\"inputs\":[\"${large:-$input}\"],\"aggregate\":\"count(*) as c\"}"
  echo "small {\"inputs\":[\"$small\"],\"aggregate\":\"count(*) as c\"}"
  echo "sum {\"inputs\":[\"${large:-$input}\"],\"aggregate\":\"sum(l_quantity) as s\"}"
  echo "smallsum {\"inputs\":[\"$small\"],\"aggregate\":\"sum(n) as s\"}"
  echo "groups {\"inputs\":[\"${large:-$input}\"],$q1}"
  echo "top {\"sql\":\"SELECT l_orderkey, l_extendedprice FROM '${large:-$input}' ORDER BY l_extendedprice DESC LIMIT 5\"}"
  if [ -n "$s3" ]; then echo "local {\"inputs\":[\"$input\"],$q1}"; fi
}

trace() { # <arch>
  local arch=$1 out=$work/$1 name event
  rm -rf "$out"; mkdir -p "$out"
  cp src/lambda/layout.ld "$out/seed.ld"; echo "/* $(date +%s) */" >> "$out/seed.ld"  # a new script relinks
  zig build lambda -Doptimize=ReleaseFast -Dstrip=true -Dcpu=baseline -Dtarget="$arch-linux-musl" -Dlambda-layout="$out/seed.ld" \
    --verbose-link --prefix "$out" 2> "$out/build" || { cat "$out/build"; exit 1; }
  # The same link once more, for the map of what lies where. With an empty cache there are others before it.
  grep -o 'ld\.lld .* -o [^ ]*/zpq-lambda .*' "$out/build" > "$out/link"
  local -a link; read -ra link < "$out/link"
  zig "${link[@]}" -Map="$out/map" -o "$out/linked"
  cmp "$out/linked" "$out/bin/zpq-lambda"
  env -u S3_ENDPOINT_URL python3 tools/lambda/trace.py "qemu-$arch" "$out/bin/zpq-lambda" "$out/0-start.log"
  local n=0
  # A request's date pads each of its numbers below 10, with code that runs for nothing else: be early in a minute.
  while [ "$(date +%-S)" -gt 5 ]; do sleep 1; done
  while read -r name event; do
    n=$((n + 1)); echo "$event" > "$out/$name.json"
    python3 tools/lambda/trace.py "qemu-$arch" "$out/bin/zpq-lambda" "$out/$n-$name.log" "$out/$name.json"
  done < <(requests)
}

list() {
  python3 tools/lambda/layout.py --out src/lambda/layout.ld \
    --program "$work/x86_64/map" "$work"/x86_64/[0-9]-*.log --program "$work/aarch64/map" "$work"/aarch64/[0-9]-*.log
}

case $1 in
  list) list ;;
  trace) input=$(realpath "$3"); s3=${4:-}; s3=${s3%/}; trace "$2" ;;
  *) input=$(realpath "$1"); s3=${2:-}; s3=${s3%/}; trace x86_64; trace aarch64; list ;;
esac
