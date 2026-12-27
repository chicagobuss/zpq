#!/usr/bin/env bash
# Release pre-flight: runs .github/workflows/release.yml as a dry run on Forgejo against one exact commit, so the
# GitHub run on the tag only repeats a build already known to be green.
#
#   tools/release/preflight.sh <ref> [--tag vX.Y.Z]
#
# <ref> is a branch or tag of the Forgejo repo. Its workflow file is the one that runs, and the run builds the
# commit <ref> names when the script starts. --tag defaults to v + that commit's build.zig.zon version; the tag
# itself need not exist (nothing is published on Forgejo).
#
# Run it on the release candidate before main moves: besides the release's builds and smokes, the run takes the
# candidate's core suite on the Linux ARM and Apple silicon runners (release.yml's core job), which hosted runners
# can only see once the commit is public.
#
# The extra runners (one per platform the release smokes on) are registered to the repo once, by hand. None has a
# service of its own: this script starts each one for the run and stops it on every exit, Ctrl-C included, by its
# exact systemd unit or pid. Hosts, paths and credentials come from ${ZPQ_PREFLIGHT_CONFIG:-~/.config/zpq/preflight.json},
# outside the repo:
#   forgejo: {url, repo, auth_file (a shell file exporting the next two), user_var, password_var}
#   ssh_auth_sock (optional), timeout_minutes (the run's limit, and every runner's outer timeout)
#   runners: [{name, ssh, start: "systemd" | "pidfile", dir (bin/forgejo-runner, config.yml, .runner), cache
#             (its XDG_CACHE_HOME: action clones, host-job workdirs, tool and actions caches), cap_gb (the cache is
#             cleared when over it), min_free_gb ({mount: GB} that must be free to start), path (pidfile hosts:
#             dirs put first on the runner's PATH, which host jobs inherit)}]
set -euo pipefail

usage() { echo "usage: $0 <ref> [--tag vX.Y.Z]" >&2; exit 2; }
ref= tag=
while (($#)); do
  case $1 in
    --tag) tag=${2:?--tag needs a value}; shift 2 ;;
    -*) usage ;;
    *) [[ -z $ref ]] || usage; ref=$1; shift ;;
  esac
done
[[ -n $ref ]] || usage
workflow=release.yml
unit=zpq-preflight-runner
# shellcheck source=tools/release/forgejo.sh
source "$(dirname "$0")/forgejo.sh"

remote() { local i=$1; shift; ssh -o BatchMode=yes -o ConnectTimeout=15 "${R_ssh[i]}" "$@"; }

# Each runner host's side, as scripts run there by `bash -s` (POSIX sh constructs: the Mac's bash is 3.2).
prepare='set -eu
dir=$1 cache=$2 cap_gb=$3; shift 3
[ -x "$dir/bin/forgejo-runner" ] && [ -s "$dir/.runner" ] || { echo "not registered: $dir has no bin/forgejo-runner or .runner" >&2; exit 1; }
mkdir -p "$cache"
used_kb() { du -sk "$cache" | cut -f1; }
if [ "$(used_kb)" -gt $((cap_gb * 1048576)) ]; then
  echo "cache over $cap_gb GB, clearing it"
  rm -rf "$cache/act" "$cache/actions-cache" "$cache/zig"
fi
for spec in "$@"; do
  mnt=${spec%=*} want=${spec#*=}
  free=$(df -Pk "$mnt" | awk "NR == 2 { print \$4 }")
  [ "$free" -ge $((want * 1048576)) ] || { echo "$mnt has $((free / 1048576)) GB free, the run needs $want" >&2; exit 1; }
done
echo "cache $(( $(used_kb) / 1024 )) MB (cap $cap_gb GB)"'
# The runner leads its own process group (perl setpgrp, then exec, so the pid file names the group), and a stop
# reaches the host jobs it started; GNU timeout is the outer bound if this script never gets to stop it. It runs in
# the foreground of an ssh session this script holds open for the run: macOS denies local-network connections to a
# process whose ssh session has ended, so a detached runner cannot reach the forge.
start_pidfile='set -eu
dir=$1 cache=$2 secs=$3 path=$4
cd "$dir"
if [ -s runner.pid ] && kill -0 -- "-$(cat runner.pid)" 2>/dev/null; then echo "a runner is already running (group $(cat runner.pid))" >&2; exit 1; fi
export PATH="$path:$PATH" XDG_CACHE_HOME="$cache"
timeout --version 2>/dev/null | grep -q GNU || { echo "no GNU timeout on $path:\$PATH" >&2; exit 1; }
: >runner.log
echo $$ >runner.pid
exec perl -e "setpgrp(0, 0); exec @ARGV or die" timeout -k 60 "$secs" \
  "$dir/bin/forgejo-runner" --config "$dir/config.yml" daemon >runner.log 2>&1 </dev/null'
# A pidfile runner is up once it has declared itself to the forge.
declared='dir=$1
for _ in $(seq 30); do grep -q "declared successfully" "$dir/runner.log" 2>/dev/null && exit 0; sleep 1; done
tail -3 "$dir/runner.log" >&2; exit 1'
stop_pidfile='dir=$1
cd "$dir" 2>/dev/null && [ -s runner.pid ] || exit 0
pg=$(cat runner.pid)
kill -TERM -- "-$pg" 2>/dev/null || true
for _ in $(seq 90); do kill -0 -- "-$pg" 2>/dev/null || break; sleep 1; done
kill -KILL -- "-$pg" 2>/dev/null || true
rm -f runner.pid'
# What is left of a runner: its unit, its processes (by exact binary path), and on Docker hosts its job containers.
leftovers='dir=$1 unit=$2
if command -v systemctl >/dev/null; then systemctl --user is-active -q "$unit" && echo "unit $unit active"; fi
pgrep -fl "$dir/bin/forgejo-runner" || true
if [ -r "$dir/.runner" ] && command -v docker >/dev/null; then docker ps --format "{{.Names}}" | grep "^FORGEJO-ACTIONS-TASK-" || true; fi'

started=() R_session=()
stop_runners() {
  local i out
  for i in "${started[@]}"; do
    if [[ ${R_start[i]} == systemd ]]; then remote "$i" bash -s -- "$unit" <<<"$stop_systemd" || true
    else remote "$i" bash -s -- "${R_dir[i]}" <<<"$stop_pidfile" || true; fi
    if [[ -n ${R_session[i]:-} ]]; then  # The held session ends with its runner; give it 10 s, then end it.
      for _ in {1..10}; do kill -0 "${R_session[i]}" 2>/dev/null || break; sleep 1; done
      kill "${R_session[i]}" 2>/dev/null; wait "${R_session[i]}" 2>/dev/null
    fi
  done
  for i in "${started[@]}"; do
    out=$(remote "$i" bash -s -- "${R_dir[i]}" "$unit" <<<"$leftovers" 2>&1) || out="could not check: $out"
    if [[ -n $out ]]; then echo "preflight: ${R_name[i]} still has: $out" >&2; else echo "stopped ${R_name[i]}"; fi
  done
}
sha=$(api "$base/api/v1/repos/$repo/commits?sha=$ref&limit=1&stat=false&verification=false&files=false" |
  python3 -c 'import json, sys; print(json.load(sys.stdin)[0]["sha"])')
if [[ -z $tag ]]; then
  tag=v$(api "$base/api/v1/repos/$repo/raw/build.zig.zon?ref=$sha" | grep -m1 -oP '\.version = "\K[^"]+')
fi
echo "pre-flight of $ref = $sha as $tag on $base/$repo"

for i in "${!R_name[@]}"; do
  # shellcheck disable=SC2086  # R_free is a list of mount=GB words
  echo "${R_name[i]}: $(remote "$i" bash -s -- "${R_dir[i]}" "${R_cache[i]}" "${R_cap_gb[i]}" ${R_free[i]} <<<"$prepare")"
done
for i in "${!R_name[@]}"; do
  started+=("$i")
  if [[ ${R_start[i]} == systemd ]]; then
    remote "$i" bash -s -- "${R_dir[i]}" "${R_cache[i]}" "$secs" "$unit" <<<"$start_systemd"
  else
    remote "$i" bash -s -- "${R_dir[i]}" "${R_cache[i]}" "$secs" "${R_path[i]}" <<<"$start_pidfile" \
      >"$work/session-$i.log" 2>&1 &
    R_session[i]=$!
    sleep 2
    remote "$i" bash -s -- "${R_dir[i]}" <<<"$declared" ||
      { echo "preflight: ${R_name[i]} did not start: $(cat "$work/session-$i.log")" >&2; exit 1; }
  fi
  echo "started ${R_name[i]}"
done

web_login
before=$(latest_run)
inputs=$(python3 -c 'import json, sys; print(json.dumps({"ref": sys.argv[1], "inputs": {"tag": sys.argv[2], "dry_run": "true", "ref": sys.argv[3]}}))' "$ref" "$tag" "$sha")
api -o /dev/null -X POST -H 'Content-Type: application/json' -d "$inputs" "$base/api/v1/repos/$repo/actions/workflows/$workflow/dispatches"
start=$(date +%s)
for _ in $(seq 60); do
  r=$(latest_run)
  if ((r > before)); then run=$r; break; fi
  sleep 2
done
[[ -n $run ]] || { echo "preflight: the dispatch made no run" >&2; exit 1; }
view "$run" | python3 -c 'import json, sys; c = json.load(sys.stdin)["state"]["run"]["commit"]; sys.exit(not c["link"].endswith(sys.argv[1]))' "$sha" ||
  { echo "preflight: run $run is not of $sha (a concurrent dispatch?)" >&2; exit 1; }
echo "run $base/$repo/actions/runs/$run"

wait_run
