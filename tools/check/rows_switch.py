"""Plain-row ORDER BY routes: what the run route may change and what it may not (ROWS-070 section 9).

The legacy route is what the default selects with the run forced off (`ZPQ_ROWS_RUN=0`): `row_gather` through keep
65,536, then `row_heap`, and `row_full` with no LIMIT. The candidate is the run route (`ZPQ_ROWS_RUN=1`), or the default
once the switch is on (`--candidate-env none`). It may change one outcome only: a refusal for memory becoming an answer
at the identical budget. A legacy answer never becomes a refusal, and every answer is the legacy bytes.

    python tools/check/rows_switch.py --binary zpq --workdir DIR [--candidate-env ZPQ_ROWS_RUN=1|none]
"""
import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROWS = 120_000
FULL = "SELECT id, k, s FROM '{path}' ORDER BY k"
SELECT = "SELECT id, k FROM '{path}' ORDER BY k LIMIT 3000"
HEAP = "SELECT id, k FROM '{path}' ORDER BY k LIMIT 300 OFFSET 5"
MODES = {  # query, the L2 bytes that give its storage mode, the run's mark
    "heap": (HEAP, "1048576", "row_run_heap"),
    "select": (SELECT, "8192", "row_run_select"),
    "full": (FULL, "1048576", "row_run_full"),
}
MB = 1_000_000


def fixture(workdir):
    path = workdir / "rows.parquet"
    if not path.exists():
        table = pa.table({
            "id": pa.array(range(ROWS), type=pa.int64()),
            "k": pa.array([None if i % 101 == 0 else i % 13 for i in range(ROWS)], type=pa.int64()),
            "s": pa.array([None if i % 97 == 0 else "shared-prefix-" * 3 + str(i % 7) for i in range(ROWS)]),
        })
        pq.write_table(table, path, row_group_size=12288)
    return path


class Outcome:
    def __init__(self, process):
        lines = [json.loads(line) for line in process.stderr.decode().splitlines() if line.startswith("{")]
        self.out = process.stdout
        self.rc = process.returncode
        self.error = next((m for m in lines if m.get("type") == "error"), None)
        self.summary = next((m for m in lines if m.get("type") == "summary"), None)
        self.profile = next((m for m in lines if m.get("type") == "profile"), None)

    @property
    def answered(self):
        return self.rc == 0 and self.summary is not None and self.summary.get("ok")

    @property
    def paths(self):
        return set(self.summary["paths"]) if self.answered else set()

    @property
    def ledger(self):
        cpu = self.profile["cpu"]
        return cpu["ledger_peak"], cpu["ledger_limit"]


def run(binary, path, sql, jobs, force, budget=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith("ZPQ_")}
    env["ZPQ_IO_PROFILE"] = "mmap"
    env.update(force)
    cmd = [str(binary), "query", "--query", sql.replace("{path}", str(path)), "-j", str(jobs), "--summary=json",
           "--profile-summary=json"]
    if budget:
        cmd += ["--max-memory", budget]
    return Outcome(subprocess.run(cmd, capture_output=True, env=env))


def need(condition, what):
    if not condition:
        raise AssertionError(what)


def refused(outcome):
    return outcome.error is not None and outcome.error.get("code") == "ExceededMemoryBudget" and not outcome.out


def within_ledger(outcome, what):
    peak, limit = outcome.ledger
    need(0 < peak <= limit, f"{what}: ledger peak {peak} is not within its limit {limit}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    parser.add_argument("--candidate-env", default="ZPQ_ROWS_RUN=1")
    args = parser.parse_args()
    args.workdir.mkdir(parents=True, exist_ok=True)
    binary = args.binary.resolve()
    path = fixture(args.workdir)
    legacy = {"ZPQ_ROWS_RUN": "0"}
    candidate = {} if args.candidate_env == "none" else dict([args.candidate_env.split("=", 1)])
    checks = 0

    # The three runs of the 32 MB full sort: legacy refused, the candidate answering at that identical budget with its
    # working memory on the ledger, and the legacy answer with memory enough: the bytes an answer must equal.
    rich = {j: run(binary, path, FULL, j, legacy, "512MB") for j in (1, 2, 16)}
    for j, outcome in rich.items():
        need(outcome.answered and "row_full" in outcome.paths, f"legacy at 512 MB -j{j} did not answer on row_full")
        within_ledger(outcome, f"legacy at 512 MB -j{j}")
        need(outcome.out == rich[1].out, "legacy bytes depend on -j")
    for j in (1, 2, 16):
        first = run(binary, path, FULL, j, legacy, "32MB")
        need(refused(first), f"legacy at 32 MB -j{j} was not refused for memory")
        second = run(binary, path, FULL, j, candidate, "32MB")
        if j == 16:
            # Sixteen workers' decode regions alone come to about the whole budget (the run has no worker reduction), so
            # whether it fits is a matter of timing: the refusal is the legacy outcome, and an answer must be its bytes.
            need(refused(second) or (second.answered and second.out == rich[1].out), f"-j16 at 32 MB: {second.error}")
            checks += 1
            continue
        need(second.answered, f"the candidate at 32 MB -j{j} did not answer: {second.error}")
        need("row_run" in second.paths and "row_run_full" in second.paths, f"-j{j}: route {sorted(second.paths)}")
        within_ledger(second, f"candidate at 32 MB -j{j}")
        need(second.out == rich[1].out, f"-j{j}: the candidate's bytes at 32 MB are not the legacy bytes")
        checks += 3

    # A budget where legacy answers: the candidate answers the same bytes, never a refusal, ledger within its limit.
    for j in (1, 2, 16):
        first = run(binary, path, FULL, j, legacy, "128MB")
        second = run(binary, path, FULL, j, candidate, "128MB")
        need(first.answered and second.answered and first.out == second.out == rich[1].out, f"-j{j}: 128 MB control")
        within_ledger(first, "legacy control")
        within_ledger(second, "candidate control")
        checks += 1

    # Declining: the selection that does not fit the run at 2.4 MB is answered by the heap with the legacy bytes, and
    # the ledgers (the run's, then the heap's) stay within the limit.
    for j in (1, 2, 16):
        first = run(binary, path, SELECT, j, legacy, "2.4MB")
        second = run(binary, path, SELECT, j, {**candidate, "ZPQ_HW_L2_BYTES": "8192"}, "2.4MB")
        need(first.answered and second.answered and first.out == second.out, f"-j{j}: 2.4 MB selection")
        if candidate:
            need("row_run_fallback" in second.paths, f"-j{j}: expected a replay, took {sorted(second.paths)}")
        within_ledger(second, f"replayed selection -j{j}")
        checks += 1

    # Whatever the budget, a legacy answer is never a refusal and every answer is the legacy bytes.
    reference = {name: run(binary, path, query, 1, legacy, "512MB").out for name, (query, _, _) in MODES.items()}
    for name, (query, l2, _) in MODES.items():
        for budget in ("1MB", "2.4MB", "4MB", "8MB", "32MB", "128MB"):
            for j in (1, 2, 16):
                first = run(binary, path, query, j, legacy, budget)
                second = run(binary, path, query, j, {**candidate, "ZPQ_HW_L2_BYTES": l2}, budget)
                where = f"{name} at {budget} -j{j}"
                if first.answered:
                    need(second.answered, f"{where}: a legacy answer became {second.error}")
                    need(first.out == second.out == reference[name], f"{where}: bytes differ")
                else:
                    need(refused(first), f"{where}: legacy failed for another reason: {first.error}")
                    need(second.answered and second.out == reference[name] or refused(second), f"{where}: {second.error}")
                if second.answered:
                    within_ledger(second, where)
                checks += 1
    print(f"rows-switch: {checks} checks passed")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as failure:
        print(f"rows-switch: FAIL {failure}", file=sys.stderr)
        sys.exit(1)
