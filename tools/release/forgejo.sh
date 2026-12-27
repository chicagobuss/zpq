#!/usr/bin/env bash
# Sourced by preflight.sh, land.sh and nightly.sh. The caller supplies stop_runners, workflow and unit.
set +x
run= done=false
config=${ZPQ_PREFLIGHT_CONFIG:-$HOME/.config/zpq/preflight.json}
[[ -r $config ]] || { echo "preflight: no config at $config" >&2; exit 1; }

# The config as shell variables; runner i is R_name[i], R_ssh[i], and so on.
eval "$(python3 - "$config" <<'PY'
import json, os, shlex, sys
c = json.load(open(sys.argv[1]))
f = c["forgejo"]
def var(k, v): print(f"{k}={shlex.quote(str(v))}")
def arr(k, vs): print(f"{k}=(" + " ".join(shlex.quote(str(v)) for v in vs) + ")")
var("base", f["url"].rstrip("/")); var("repo", f["repo"]); var("auth_file", os.path.expanduser(f["auth_file"]))
var("user_var", f["user_var"]); var("password_var", f["password_var"])
var("ssh_sock", c.get("ssh_auth_sock", "")); var("timeout_min", int(c.get("timeout_minutes", 150)))
rs = c["runners"]
for k in ("name", "ssh", "start", "dir", "cache", "cap_gb"):
    arr(f"R_{k}", (r[k] for r in rs))
arr("R_path", (":".join(r.get("path", [])) for r in rs))
arr("R_free", (" ".join(f"{m}={g}" for m, g in r.get("min_free_gb", {}).items()) for r in rs))
PY
)"
# shellcheck disable=SC1090
source "$auth_file"
export -n "$user_var" "$password_var"
[[ -z $ssh_sock ]] || export SSH_AUTH_SOCK=$ssh_sock
secs=$((timeout_min * 60))

# Stream credentials to curl. Keep them out of argv, child environments and temporary files.
work=$(mktemp -d)
host=${base#*://}; host=${host%%/*}; host=${host%%:*}
api() {
  curl --max-time 60 -fsS --netrc-file <(printf 'machine %s login %s password %s\n' "$host" "${!user_var:?}" "${!password_var:?}") "$@"
}
web() { curl --max-time 60 -fsS -b "$work/jar" -c "$work/jar" "$@"; }
csrf=
web_login() {  # The run and job views (and cancel) are web-only on Forgejo 9; they need a session.
  local t
  t=$(web "$base/user/login" | grep -oP 'name="_csrf" value="\K[^"]+')
  printf %s "${!password_var}" | web -o /dev/null --data-urlencode "_csrf=$t" --data-urlencode "user_name@/dev/fd/3" \
    --data-urlencode "password@-" "$base/user/login" 3< <(printf %s "${!user_var}")
  csrf=$(web "$base/$repo/actions" | grep -oP "csrfToken: '\K[^']+") || { echo "preflight: web login failed" >&2; return 1; }
}
view() { web -X POST -H "X-Csrf-Token: $csrf" -H 'Content-Type: application/json' -d '{"logCursors":[]}' \
  "$base/$repo/actions/runs/$1/jobs/${2:-0}"; }
latest_run() { web "$base/$repo/actions?workflow=$workflow" | { grep -oP "/$repo/actions/runs/\K\d+" || echo 0; } | sort -n | tail -1; }

# Only the answers runners have a dedicated bind mount. Check it before
# starting and after stopping. Never touch another runner's containers.
check_containers='set -eu
cache=$1
ids=$(docker ps -q --filter name=FORGEJO-ACTIONS-TASK- --filter "volume=$cache")
if [ -n "$ids" ]; then
  echo "answer job containers still active: $ids" >&2
  exit 1
fi'
start_systemd='set -eu
dir=$1 cache=$2 secs=$3 unit=$4
if systemctl --user is-active -q "$unit"; then echo "$unit is already active: another pre-flight?" >&2; exit 1; fi
systemctl --user reset-failed "$unit" 2>/dev/null || true
systemd-run --user -q --collect --unit="$unit" --working-directory="$dir" -p RuntimeMaxSec="$secs" \
  -p MemoryMax=2G -p TimeoutStopSec=90 --setenv=XDG_CACHE_HOME="$cache" \
  "${@:5}" "$dir/bin/forgejo-runner" --config "$dir/config.yml" daemon'
stop_systemd='unit=$1
systemctl --user stop "$unit" 2>/dev/null || true
systemctl --user reset-failed "$unit" 2>/dev/null || true'
cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  set +e  # Nothing here may cut the stops short.
  if [[ -n $run && $done != true ]]; then  # Forgejo 9 can 500 on a cancel that races a job's pickup; retry.
    local n=0
    until web -o /dev/null -X POST -H "X-Csrf-Token: $csrf" "$base/$repo/actions/runs/$run/cancel" 2>/dev/null; do
      ((++n < 3)) || break
      sleep 3; web_login
    done
    ((n < 3)) && echo "cancelled run $run" || echo "preflight: could not cancel run $run" >&2
  fi
  stop_runners || rc=1
  rm -rf "$work"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Poll until the run is done: print each job's status as it changes, then the table.
report_py=$(cat <<'PY'
import json, sys
view, last_path, base, repo, run, final = sys.argv[1:]
r = json.load(open(view))["state"]["run"]
try:
    last = json.load(open(last_path))
except FileNotFoundError:
    last = {}
now = {str(j["id"]): j["status"] for j in r["jobs"]}
if final == "0":
    for j in r["jobs"]:
        if last.get(str(j["id"])) != j["status"]:
            print(f"  {j['name']}: {j['status']}", flush=True)
    json.dump(now, open(last_path, "w"))
else:
    w = max(len(j["name"]) for j in r["jobs"])
    for n, j in enumerate(r["jobs"]):
        print(f"{j['name']:<{w}}  {j['status']:<9} {j['duration']:>8}  {base}/{repo}/actions/runs/{run}/jobs/{n}")
open(last_path + ".status", "w").write(r["status"] + (" done" if r["done"] else ""))
PY
)
report() { python3 -c "$report_py" "$work/view.json" "$work/last" "$base" "$repo" "$run" "$1"; }
wait_run() {
  local misses=0
  while :; do
    if ! view "$run" >"$work/view.json" || ! report 0; then
      ((++misses < 3)) || { echo "three consecutive failures reading run $run" >&2; return 1; }
      web_login || true
      sleep 3
      continue
    fi
    misses=0
    [[ $(<"$work/last.status") == *" done" ]] && { done=true; break; }
    if declare -F runners_alive >/dev/null; then runners_alive || { echo "runner died during run $run" >&2; return 1; }; fi
    (($(date +%s) - start < secs)) || { echo "preflight: run $run passed ${timeout_min} min" >&2; exit 1; }
    sleep 20
  done
  wall=$(($(date +%s) - start))
  status=$(<"$work/last.status")
  echo
  report 1
  echo "run $run: ${status% done} in $((wall / 60))m$((wall % 60))s wall ($base/$repo/actions/runs/$run)"
  [[ ${1:-} == inspect || $status == "success done" ]]
}

find_run() {
  for _ in {1..60}; do
    candidate=$(api "$base/api/v1/repos/$repo/actions/tasks" |
      jq -r --arg sha "$sha" --arg ref "$ref" --arg workflow "$workflow" --arg event "$event" --argjson before "$before" '
        [.workflow_runs[] | select(.run_number > $before and .head_sha == $sha and .head_branch == $ref
           and .workflow_id == $workflow and .event == $event) | .run_number] | max // empty')
    if [[ -n $candidate ]]; then
      run=$candidate
      view "$candidate" | jq -e --arg sha "$sha" '.state.run.commit.link | endswith($sha)' >/dev/null
      break
    fi
    if declare -F runners_alive >/dev/null; then runners_alive || { echo "runner failed to start" >&2; return 1; }; fi
    sleep 3
  done
  [[ -n $run ]] || { echo "no fresh $workflow run for $ref at $sha" >&2; exit 1; }
  echo "run $base/$repo/actions/runs/$run"
}

fleet_fixtures() {
  export PYTHON=$runner_cache/fleet-venv/bin/python
  if [[ ! -x $PYTHON ]]; then
    timeout 120 uv venv -q "$runner_cache/fleet-venv" || return 1
  fi
  timeout 300 uv pip install -q -p "$PYTHON" -r tools/check/requirements.txt || return 1
  timeout 600 bash tools/check/fixtures.sh
}
