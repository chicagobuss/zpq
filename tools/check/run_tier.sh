#!/usr/bin/env bash
# Wrapper for `zig build` tier invocations that derives `--maxrss` from the
# active Linux cgroup memory limit (when scoped below MemTotal) minus 3 GiB of
# headroom so Zig's scheduler prevents multi-compile OOM inside bounded scopes.
set -euo pipefail

headroom_bytes=${ZPQ_MAXRSS_HEADROOM_BYTES:-3221225472}

detect_cgroup_maxrss() {
    [[ $(uname -s) == Linux ]] || return 0
    local min_limit=""

    if [[ -r /proc/self/cgroup ]]; then
        local cg_path
        cg_path=$(awk -F: '$1 == "0" { print $3; exit }' /proc/self/cgroup)
        if [[ -n $cg_path ]]; then
            local p="/sys/fs/cgroup${cg_path}"
            while true; do
                if [[ -r "$p/memory.max" ]]; then
                    local val
                    val=$(<"$p/memory.max")
                    if [[ $val =~ ^[0-9]+$ ]]; then
                        if [[ -z $min_limit || $val -lt $min_limit ]]; then
                            min_limit=$val
                        fi
                    fi
                fi
                [[ $p == "/sys/fs/cgroup" || $p == "/" ]] && break
                p=$(dirname "$p")
            done
        fi
    fi

    if [[ -z $min_limit && -r /proc/self/cgroup ]]; then
        local v1_path
        v1_path=$(awk -F: '$2 ~ /(^|,)memory(,|$)/ { print $3; exit }' /proc/self/cgroup)
        if [[ -n $v1_path ]]; then
            local p="/sys/fs/cgroup/memory${v1_path}"
            while true; do
                if [[ -r "$p/memory.limit_in_bytes" ]]; then
                    local val
                    val=$(<"$p/memory.limit_in_bytes")
                    if [[ $val =~ ^[0-9]+$ ]]; then
                        if [[ -z $min_limit || $val -lt $min_limit ]]; then
                            min_limit=$val
                        fi
                    fi
                fi
                [[ $p == "/sys/fs/cgroup/memory" || $p == "/" ]] && break
                p=$(dirname "$p")
            done
        fi
    fi

    if [[ -z $min_limit && -r /sys/fs/cgroup/memory/memory.limit_in_bytes ]]; then
        local val
        val=$(</sys/fs/cgroup/memory/memory.limit_in_bytes)
        if [[ $val =~ ^[0-9]+$ ]]; then
            min_limit=$val
        fi
    fi

    [[ -n $min_limit ]] || return 0

    local mem_total_kb=0
    if [[ -r /proc/meminfo ]]; then
        mem_total_kb=$(awk '/^MemTotal:/ { print $2; exit }' /proc/meminfo)
    fi
    local mem_total_bytes=$(( mem_total_kb * 1024 ))
    if [[ $mem_total_bytes -gt 0 && $min_limit -ge $mem_total_bytes ]]; then
        return 0
    fi

    local derived
    local half=$(( min_limit / 2 ))
    if (( min_limit > headroom_bytes )); then
        derived=$(( min_limit - headroom_bytes ))
        (( derived >= half )) || derived=$half
    else
        derived=$half
    fi
    if (( derived > 0 )); then
        echo "$derived"
    fi
}

if [[ ${1:-} == "--print-maxrss" ]]; then
    detect_cgroup_maxrss
    exit 0
fi

has_maxrss=0
for arg in "$@"; do
    case "$arg" in
        --) break ;;
        --maxrss|--maxrss=*) has_maxrss=1; break ;;
    esac
done

extra_args=()
if (( ! has_maxrss )); then
    derived=$(detect_cgroup_maxrss || true)
    if [[ -n $derived ]]; then
        extra_args=(--maxrss "$derived")
    fi
fi

# Run tiers under the standard user umask (022) so restrictive host umasks
# (e.g. 077) cannot mask scratch-directory permission bugs.
umask 022

# Unquoted ZIG matches tests/libzpq/run.sh (allows a prefix such as "zpq-heavy zig").
# Prepend --maxrss before "$@" so `run -- args` never swallows it; bash <=4.3-safe empty-array expansion.
# shellcheck disable=SC2086
exec ${ZIG:-zig} build ${extra_args[@]+"${extra_args[@]}"} "$@"
