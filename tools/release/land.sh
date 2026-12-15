#!/usr/bin/env bash
# Run from the clean landing commit on the build host. Only land/* may be rewritten.
# A release checks an existing remote ref without updating any branch.
set -euo pipefail
cd "$(dirname "$0")/../.."
original=("$@")
event=push release=()
case ${1:-} in
  --release) event=workflow_dispatch; release=(--release); shift ;;
  --retry) event=workflow_dispatch; shift ;;
esac
[[ $# == 1 && ( $1 == integ/* || ${#release[@]} == 1 ) ]] && git check-ref-format "refs/heads/$1" ||
  { echo "usage: $0 integ/BRANCH | --retry integ/BRANCH | --release REF" >&2; exit 2; }
target=$1
ref=$target
if ((! ${#release[@]})); then ref=land/${target#integ/}; fi
# shellcheck disable=SC1090
source "${ZPQ_ANSWERS_CONFIG:-$HOME/.config/zpq/answers.conf}"
if [[ -z ${ZPQ_LANDING_SCOPE:-} ]]; then
  echo "waiting for build slot"
  export ZPQ_LANDING_START=$(date +%s)
  exec systemd-run --user --scope --quiet -p MemoryMax=14G -p MemorySwapMax=0 \
    timeout -k 120 5h flock -n -o "$runner_dir/answers.lock" "$build_slot" taskset -c "$cpus" \
    env ZPQ_LANDING_SCOPE=1 bash tools/release/land.sh "${original[@]}"
fi
echo "build slot wait $(( $(date +%s) - ZPQ_LANDING_START ))s"
[[ -z $(git status --porcelain --untracked-files=no) ]] || { echo "land: dirty tree" >&2; exit 1; }
sha=$(git rev-parse HEAD)
remote_tip() {
  git ls-remote --exit-code forgejo "refs/heads/$1" | cut -f1
}
if ((! ${#release[@]})); then
  old=$(remote_tip "$target") || { echo "land: cannot read $target" >&2; exit 1; }
  if [[ $event == workflow_dispatch && $(remote_tip "$ref") != "$sha" ]]; then
    echo "land: retry requires $ref at $sha" >&2
    exit 1
  fi
fi
workflow=answers.yml unit=zpq-answers-runner started=false
stop_runners() {
  if [[ $started == true ]]; then
    bash -s -- "$unit" <<<"$stop_systemd"
    started=false
    echo "stopped $unit"
    bash -s -- "$runner_volume" <<<"$check_containers"
  fi
}
# shellcheck source=tools/release/forgejo.sh
source tools/release/forgejo.sh
runners_alive() { systemctl --user is-active -q "$unit"; }
if runners_alive; then echo "$unit already active" >&2; exit 1; fi
bash -s -- "$runner_volume" <<<"$check_containers"
if [[ $event == workflow_dispatch ]]; then
  remote_sha=$(api -G --data-urlencode "sha=$ref" -d 'limit=1&stat=false&verification=false&files=false' \
    "$base/api/v1/repos/$repo/commits" | jq -er '.[0].sha')
  [[ $remote_sha == "$sha" ]] || { echo "land: $ref is not at $sha" >&2; exit 1; }
fi
web_login
before=$(latest_run)
start=$(date +%s)
if [[ $event == push ]]; then
  git push forgejo "+$sha:refs/heads/$ref"
else
  api -o /dev/null -X POST -H 'Content-Type: application/json' -d "$(jq -nc --arg ref "$ref" '{ref:$ref}')" \
    "$base/api/v1/repos/$repo/actions/workflows/$workflow/dispatches"
fi
mkdir -p "$runner_cache"
bash -s -- "$runner_dir" "$runner_cache" "$secs" "$unit" <<<"$start_systemd"
started=true
echo "started $unit for $ref at $sha"
find_run
rc=0
wait_run inspect
[[ $status == "success done" ]] || rc=1
stop_runners
jq -r '.state.currentJob.steps[] | select(.status != "success" and .status != "skipped") |
       "  \(.summary)  \(.status)"' "$work/view.json"
mixed=success
if git show "$sha:.github/workflows/answers.yml" | grep -x "  MIXED_FILES: 'off'" >/dev/null; then
  mixed=skipped
  echo "Mixed files disabled in this revision"
fi
jq -e --arg sha "$sha" --arg mixed "$mixed" '.state |
  (.run.commit.link | endswith($sha)) and (.run.jobs | length == 1 and all(.status == "success")) and
  (any(.currentJob.steps[]; .summary=="Mixed files" and .status==$mixed)) and
  (all(.currentJob.steps[]; .status=="success" or
    (.status=="skipped" and (.summary=="mlugg/setup-zig@v2" or (.summary=="Mixed files" and $mixed=="skipped"))))) and
  (["Set up job","actions/checkout@v4","Toolchain","Oracle","Commit tier","TPC answers","Complete job"] - [.currentJob.steps[] | select(.status=="success") | .summary] == [])' \
  "$work/view.json" >/dev/null || rc=1
if ((rc)); then
  web "$base/$repo/actions/runs/$run/jobs/0/logs" |
    grep -oE '[[:alnum:]_-]+: FAIL \([0-9]+s[^)]*\)|FAIL [[:alnum:]_:-]+ ' | sort -u | head -40 || true
  echo "FAIL answers $sha"
  exit 1
fi

# Use the operator's SSH inventory outside the disposable job. Never expose
# host credentials or the SSH agent to a checkout inside a CI container.
[[ $(git rev-parse HEAD) == "$sha" ]] || exit 1
# The fleet's Python belongs to this runner. A checkout may have a
# symlink to a contributor's venv, which fixtures.sh would update.
fleet_fixtures
timeout 3600 bash tools/check/fleet.sh --inventory "$fleet_inventory" --landing "${release[@]}" ||
  { echo "FAIL fleet $sha"; exit 1; }
jq -e --arg sha "$sha" '.sha == $sha' zig-out/receipts/fleet.json >/dev/null
echo "PASS answers and fleet $sha (Forgejo run $run)"
if ((! ${#release[@]})); then
  [[ $(git rev-parse HEAD) == "$sha" && $(remote_tip "$ref") == "$sha" ]] ||
    { echo "land: HEAD or $ref changed during checks" >&2; exit 1; }
  [[ $(remote_tip "$target") == "$old" ]] ||
    { echo "land: $target moved during checks from $old, stopping" >&2; exit 1; }
  git merge-base --is-ancestor "$old" "$sha" ||
    { echo "land: $target at $old is not an ancestor of $sha" >&2; exit 1; }
  git push forgejo "$sha:refs/heads/$target" ||
    { echo "land: fast-forward rejected, check whether $target moved" >&2; exit 1; }
  echo "land: $target now at $sha"
fi
