#!/usr/bin/env bash
# Run from the timer, or use --smoke REF / --release REF from the checked-out commit.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
source "${ZPQ_ANSWERS_CONFIG:-$HOME/.config/zpq/answers.conf}"
unset SLOT_LAND
arm() { ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=30 -o ServerAliveCountMax=3 "$night_arm" "$@"; }
note() { echo "$*" > "$record/status"; }

if [[ ${1:-} != --worker ]]; then
  kind=night ref=integ/0.7.0
  case "${1:-}" in
    --smoke|--release) kind=${1#--}; ref=${2:?missing ref};;
    '') ;;
    *) exit 2;;
  esac
  git check-ref-format "refs/heads/$ref"
  mkdir -p "$night_dir/runs"
  record=$(mktemp -d "$night_dir/runs/$(date +%F).XXXXXX")
  note "did not run (controller or slot busy)"
  if [[ $kind == night ]]; then
    # The parent reports even if a timeout kills the worker or the slot never opens.
    trap 'rc=$?; python3 "$here/nightly_report.py" "$record" "$rc" "$tracker_url" "$tracker_actor"' EXIT
  else
    git rev-parse HEAD > "$record/expected"
  fi
  export SLOT_WAIT=90
  systemd-run --user --quiet --scope -p MemoryMax=14G -p MemorySwapMax=0 \
    timeout -k 150 11h flock -n -o "$night_dir/night.lock" "$build_slot" taskset -c "$cpus" \
    bash "$here/nightly.sh" --worker "$kind" "$ref" "$record"
  exit
fi

kind=$2 ref=$3 record=$4
for lock in "${night_timing_locks[@]}"; do
  exec {fd}<>"$lock"
  flock -sn "$fd" || { note "did not run (timing lock held)"; exit 1; }
done
note "could not fetch $ref"
cd "$night_dir/src"
timeout 120 git fetch --no-tags forgejo "$ref"
sha=$(git rev-parse 'FETCH_HEAD^{commit}')
echo "$sha" > "$record/sha"
if [[ -e $record/expected && $(<"$record/expected") != "$sha" ]]; then
  note "remote ref differs from HEAD"
  exit 1
fi
git checkout -q --detach "$sha"
if ! git cat-file -e "$sha:.github/workflows/nightly.yml" 2>/dev/null; then
  note "did not run (workflow absent on tip)"
  exit 1
fi
mode=full
if [[ $kind == smoke ]]; then mode=smoke
elif [[ $kind == night && -s $night_dir/last-full && $(<"$night_dir/last-full") == "$sha" ]]; then mode=fuzz
fi

x86=false remote=false
unit=zpq-nightly-runner
stop_runners() {
  local cleanup_rc=0
  if $x86; then
    bash -s -- "$unit" <<<"$stop_systemd" || cleanup_rc=1
    x86=false
    bash -s -- "$night_dir/ci-cache" <<<"$check_containers" || cleanup_rc=1
  fi
  if $remote; then
    arm bash -s -- "$unit" <<<"$stop_systemd" || cleanup_rc=1
    remote=false
    arm bash -s -- "$night_arm_dir/ci-cache" <<<"$check_containers" || cleanup_rc=1
  fi
  return "$cleanup_rc"
}
source "$here/forgejo.sh"
workflow=nightly.yml event=workflow_dispatch
timeout_min=570 secs=34200
sweep=skipped rc=0
if [[ $mode == full && $kind == night ]]; then
  note "fleet sweep interrupted"
  # Use a separate checkout and venv, with no concurrent fleet transfers.
  runner_cache=$night_dir/runner-cache
  if (fleet_fixtures &&
      timeout 4500 bash tools/check/fleet.sh --inventory "$night_inventory" --sweep
     ) >"$record/fleet.log" 2>&1; then
    sweep=passed
  else
    sweep=failed
    rc=1
  fi
  echo "fleet $sweep"
  evidence="$night_dir/fleet-evidence/$sha"
  mkdir -p "$evidence"
  cp "$record/fleet.log" "$evidence/"
  if [[ -d zig-out/receipts ]]; then cp -r zig-out/receipts "$evidence/"; fi
  chmod -R a+rX "$evidence"
fi

note "fleet $sweep, could not start runners"
if [[ $mode != fuzz ]]; then
  # The lock processes live in the transient runner unit, not the SSH session.
  if arm bash -s -- "$night_arm_dir/ci-cache" <<<"$check_containers" &&
     arm bash -s -- "$night_arm_dir/runner" "$night_arm_dir/runner-cache" "$secs" "$unit" \
      flock -n "$night_arm_build" flock -sn "$night_arm_timing" <<<"$start_systemd"; then
    remote=true
  fi
  sleep 2
  if ! $remote || ! arm systemctl --user is-active -q "$unit"; then
    note "ARM unavailable"
    [[ $kind == night ]] || exit 1
    mode=fuzz rc=1
  fi
fi
bash -s -- "$night_dir/ci-cache" <<<"$check_containers"
bash -s -- "$night_dir/runner" "$night_dir/runner-cache" "$secs" "$unit" <<<"$start_systemd"
x86=true
runners_alive() {
  systemctl --user is-active -q "$unit" || return 1
  [[ $mode == fuzz ]] || arm systemctl --user is-active -q "$unit"
}
note "fleet $sweep, dispatch failed ($mode)"
web_login
before=$(latest_run)
start=$(date +%s)
inputs=$(jq -nc --arg r "$ref" --arg s "$sha" --arg m "$mode" '{ref:$r,inputs:{sha:$s,mode:$m}}')
api -o /dev/null -X POST -H 'Content-Type: application/json' -d "$inputs" \
  "$base/api/v1/repos/$repo/actions/workflows/$workflow/dispatches"
find_run
echo "[$run]($base/$repo/actions/runs/$run)" > "$record/run"
note "fleet $sweep, $mode run interrupted"
wait_run inspect
[[ $status == "success done" ]] || rc=1
stop_runners
for i in $(jq -r '.state.run.jobs | to_entries[] | select(.value.status != "skipped") | .key' "$work/view.json"); do
  view "$run" "$i" | jq -e --arg sha "$sha" '.state | select(.run.commit.link | endswith($sha)) |
    .currentJob.steps | map({summary,status})' > "$record/job-$i.json"
done
passed() { jq -es --arg step "$1" --argjson count "${2:-1}" \
  '[.[][] | select(.summary==$step and .status=="success")] | length == $count' "$record"/job-*.json >/dev/null; }
if [[ $mode == full ]]; then
  if passed 'Full x86' && passed 'Full ARM' && [[ $sweep != failed ]]; then
    if [[ $kind == night ]]; then echo "$sha" > "$night_dir/last-full"; fi
  else rc=1; fi
fi
n=2
if [[ $mode == fuzz ]]; then n=1; fi
if [[ $mode != smoke ]]; then passed 'Long fuzzers' || rc=1; fi
passed Prepare "$n" && passed Evidence "$n" || rc=1
bad=$(jq -rs '[.[][] | select(.status=="failure") | .summary] | unique | join(", ")' "$record"/job-*.json)
if [[ $mode == fuzz && $sweep != skipped ]]; then bad="ARM unavailable ${bad}"; fi
note "fleet $sweep, $mode${bad:+ failed steps $bad}"
cat "$record/status"
exit "$rc"
