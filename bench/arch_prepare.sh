#!/bin/bash
# Run once beside existing study/PDS-H/ClickBench inputs, then copy the sealed set.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
duckdb= study= lineitem= clickbench= output=
while [ $# -gt 0 ]; do
    case "$1" in
        --duckdb) duckdb=$2; shift 2 ;;
        --study) study=$2; shift 2 ;;
        --lineitem) lineitem=$2; shift 2 ;;
        --clickbench) clickbench=$2; shift 2 ;;
        --out) output=$2; shift 2 ;;
        *) echo 'expected --duckdb --study --lineitem --clickbench --out' >&2; exit 2 ;;
    esac
done
[ -x "$duckdb" ] && [ -d "$study" ] && [ -f "$lineitem" ] && [ -f "$clickbench" ] && [ -n "$output" ] || exit 2
duck_ver=$(jq -r .version "$here/arch_duckdb.json")
"$duckdb" -no-agent --version | grep -qF "v$duck_ver" || { echo "DuckDB $duck_ver required" >&2; exit 2; }
if [ -f "$output/manifest.json" ]; then echo 'sealed set already exists' >&2; exit 2; fi
case "$output" in /*) ;; *) echo "explicit absolute output root required" >&2; exit 2 ;; esac
mkdir -p "$output"
hash_file() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi
}
sql_quote() { printf '%s' "$1" | sed "s/'/''/g"; }
copy_subset() {
    local source=$1 name=$2 count=$3
    local source_sql sink_sql query
    source_sql=$(sql_quote "$source")
    sink_sql=$(sql_quote "$output/$name.parquet")
    query="SET threads=1; COPY (SELECT * FROM '$source_sql' LIMIT $count) TO '$sink_sql'"
    query+=" (FORMAT PARQUET, COMPRESSION SNAPPY, ROW_GROUP_SIZE 65536);"
    "$duckdb" -no-agent -init /dev/null -c "$query"
}
for name in card100k comp100k lstr100k; do copy_subset "$study/$name.parquet" "$name" 250000; done
copy_subset "$lineitem" lineitem 500000
copy_subset "$clickbench" clickbench 100000
preparation='first 250k study /500k PDS-H SF1 /100k ClickBench sub1 rows; '
preparation+='DuckDB 2.0 CLI single-thread COPY once, Snappy 64k row groups'
jq --arg preparation "$preparation" '. + {files:{}, preparation:$preparation}' \
    "$here/arch_cases.json" > "$output/manifest.tmp"
for file in "$output"/*.parquet; do
    digest=$(hash_file "$file" | cut -d' ' -f1)
    bytes=$(wc -c < "$file")
    jq --arg file "$(basename "$file")" --arg sha "$digest" --argjson bytes "$bytes" \
        '.files[$file] = {sha256:$sha, bytes:$bytes}' "$output/manifest.tmp" > "$output/manifest.next"
    mv "$output/manifest.next" "$output/manifest.tmp"
done
mv "$output/manifest.tmp" "$output/manifest.json"
hash_file "$output/manifest.json"
