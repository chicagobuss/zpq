#!/bin/sh
# Regenerates the SQL parser from its grammar, or checks that the committed parser is what the grammar makes.
#
#     tools/grammar.sh regen [ZIG]    rewrite vendor/liteparser/parse.c and parse.h
#     tools/grammar.sh check [ZIG]    fail unless they already are what the grammar makes
#
# Lemon is vendor/lemon/lemon.c, SQLite 3.52.0's tool/lemon.c (the first release that reads the grammar's `%realloc`,
# `%free` and `%stack_size_limit`), pinned by digest below and built with `ZIG cc` (default `zig`).
set -eu
mode=${1:?usage: grammar.sh regen|check [zig]}
zig=${2:-zig}
root=$(cd "$(dirname "$0")/.." && pwd)
pin=4d754e12d4693a12c2ca2e02dd132dd251e6329ff2d8ae5874bf0d0fa58face6

if command -v sha256sum >/dev/null 2>&1; then sum=$(sha256sum "$root/vendor/lemon/lemon.c"); else sum=$(shasum -a 256 "$root/vendor/lemon/lemon.c"); fi
[ "${sum%% *}" = "$pin" ] || { echo "grammar: vendor/lemon/lemon.c is not the pinned lemon.c (sha256 $pin)" >&2; exit 1; }

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cp "$root/vendor/liteparser/lp_parse.y" "$root/vendor/liteparser/lp_lempar.c" "$tmp/"
# shellcheck disable=SC2086
$zig cc -O1 -w -o "$tmp/lemon" "$root/vendor/lemon/lemon.c"
(cd "$tmp" && ./lemon -Tlp_lempar.c lp_parse.y) >"$tmp/lemon.log" 2>&1 || { cat "$tmp/lemon.log" >&2; exit 1; }
if grep -q "conflict" "$tmp/lemon.log"; then cat "$tmp/lemon.log" >&2; echo "grammar: the grammar has parsing conflicts" >&2; exit 1; fi

case $mode in
regen)
    cp "$tmp/lp_parse.c" "$root/vendor/liteparser/parse.c"
    cp "$tmp/lp_parse.h" "$root/vendor/liteparser/parse.h"
    ;;
check)
    cmp -s "$tmp/lp_parse.c" "$root/vendor/liteparser/parse.c" && cmp -s "$tmp/lp_parse.h" "$root/vendor/liteparser/parse.h" ||
        { echo "grammar: vendor/liteparser/parse.c or parse.h is not what lp_parse.y makes; run tools/grammar.sh regen" >&2; exit 1; }
    ;;
*) echo "grammar.sh: unknown mode $mode" >&2; exit 2 ;;
esac
