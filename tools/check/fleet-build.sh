#!/bin/sh
# A builder's side of tools/check/fleet.sh: in the synced source tree, one target's bundle from a warm Zig cache.
#
#   fleet-build.sh TARGET ZIG_VERSION OUT COMPILE_GB STEP:OPTIMIZE...
#
# Every builder uses the pinned Zig and caches at the same paths under ~/.cache/zpq-fleet (the Zig is fetched once):
# the toolchain's path is in the binary, so two builders agree byte for byte only from the same paths. The caches
# stay between pushes, so a push rebuilds only what changed.
set -eu
t=$1 v=$2 out=$3 gb=$4
shift 4
base=$HOME/.cache/zpq-fleet
mkdir -p "$base"
z=$base/zig-$v/zig
if [ ! -x "$z" ] && [ -x "$base/zig-$v-$(uname -m)-linux/zig" ]; then z=$base/zig-$v-$(uname -m)-linux/zig; fi
if [ ! -x "$z" ] && [ -x "$HOME/.zvm/$v/zig" ]; then z=$HOME/.zvm/$v/zig; fi
if [ ! -x "$z" ]; then  # two builds on one host may fetch at once: each unpacks privately, the first rename wins
  tmp=$(mktemp -d "$base/zig-fetch.XXXXXX")
  curl -sfL "https://ziglang.org/download/$v/zig-$(uname -m)-linux-$v.tar.xz" | tar -xJ --strip-components=1 -C "$tmp"
  mv -T "$tmp" "$base/zig-$v" 2>/dev/null || rm -rf "$tmp"
fi
export ZIG_GLOBAL_CACHE_DIR=$base/zig-global ZIG_LOCAL_CACHE_DIR=$base/zig-local
# Never stop another build. Each builder serializes its own invocations.
rm -rf "$out" && mkdir -p "$out"
# Each compile is capped where the user manager allows, at fleet.sh's compile_gb (which its placement budgets for):
# a runaway build fails alone, the host never OOMs.
cap=""
[ -n "${XDG_RUNTIME_DIR:-}" ] || [ ! -d "/run/user/$(id -u)" ] || export XDG_RUNTIME_DIR="/run/user/$(id -u)"
if command -v systemd-run >/dev/null && systemd-run --user --scope --quiet true 2>/dev/null; then
  cap="systemd-run --user --scope --quiet -p MemoryMax=${gb}G -p MemorySwapMax=0"
fi

for s in "$@"; do
  $cap nice -n 10 "$z" build -Dstrip=true "${s%%:*}" -Dtarget="$t" -Doptimize="${s##*:}" --prefix "$out/${s%%:*}" \
    -j8 --maxrss "$((gb * 1073741824))" > "$out/${s%%:*}.log" 2>&1 || { tail -30 "$out/${s%%:*}.log"; exit 1; }
done
