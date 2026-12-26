"""Plain rows in order at every memory limit: the answer is the file's rows in a stable sort by the key (a NULL last,
equal keys in file order), the same bytes at every `-j`, or a refusal for memory, and never a refusal at a limit from the
one on that the query is known to need.

    python tools/check/rows_budget.py --binary zpq --workdir DIR
"""
import argparse
import json
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROWS = 120_000
QUERIES = {  # columns, OFFSET and LIMIT, and the least budget it has to answer within at every `-j`
    "SELECT id, k FROM '{path}' ORDER BY k LIMIT 300 OFFSET 5": ("id k", 5, 300, "2.4MB"),
    "SELECT id, k FROM '{path}' ORDER BY k LIMIT 3000": ("id k", 0, 3000, "2.4MB"),
    "SELECT id, k, s FROM '{path}' ORDER BY k": ("id k s", 0, None, "32MB"),
    "SELECT id, k, s FROM '{path}' ORDER BY k LIMIT 70000": ("id k s", 0, 70000, "16MB"),
    "SELECT id, k, s FROM '{path}' ORDER BY k LIMIT 60000 OFFSET 20000": ("id k s", 20000, 60000, "16MB"),
}
BUDGETS = ["1MB", "2.4MB", "4MB", "8MB", "16MB", "32MB", "128MB", "512MB"]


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
        self.error = next((m for m in lines if m.get("type") == "error"), None)
        summary = next((m for m in lines if m.get("type") == "summary"), None)
        self.profile = next((m for m in lines if m.get("type") == "profile"), None)
        self.answered = process.returncode == 0 and summary is not None and summary.get("ok")


def run(binary, path, sql, jobs, budget):
    return Outcome(subprocess.run([str(binary), "query", "--query", sql.replace("{path}", str(path)), "-j", str(jobs),
                                   "--max-memory", budget, "--summary=json", "--profile-summary=json"], capture_output=True))


def need(condition, what):
    if not condition:
        raise AssertionError(what)


def refused(outcome):
    return outcome.error is not None and outcome.error.get("code") == "ExceededMemoryBudget" and not outcome.out


def within_ledger(outcome, what):
    peak, limit = outcome.profile["cpu"]["ledger_peak"], outcome.profile["cpu"]["ledger_limit"]
    need(0 < peak <= limit, f"{what}: ledger peak {peak} is not within its limit {limit}")


def check(binary, path):
    rows = pq.read_table(path).to_pylist()
    rows.sort(key=lambda row: (row["k"] is None, row["k"] or 0))
    checks = 0
    for query, (columns, offset, limit, least) in QUERIES.items():
        kept = rows[offset:None if limit is None else offset + limit]
        wanted = [{name: row[name] for name in columns.split()} for row in kept]
        exact, asked = None, query.split("' ")[1]
        for budget in reversed(BUDGETS):
            for jobs in (1, 2, 16):
                where = f"{asked} at {budget} -j{jobs}"
                got = run(binary, path, query, jobs, budget)
                if exact is None:
                    need(got.answered, f"{where}: {got.error}")
                    need([json.loads(line) for line in got.out.splitlines()] == wanted, f"{where}: other rows")
                    exact = got.out
                if BUDGETS.index(budget) >= BUDGETS.index(least):
                    need(got.answered, f"{where}: refused, and {least} has to be enough: {got.error}")
                need(got.out == exact if got.answered else refused(got), f"{where}: other bytes, or {got.error}")
                if got.answered:
                    within_ledger(got, where)
                checks += 1
    return checks


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    args = parser.parse_args()
    args.workdir.mkdir(parents=True, exist_ok=True)
    print(f"rows-budget: {check(args.binary.resolve(), fixture(args.workdir))} checks passed")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as failure:
        print(f"rows-budget: FAIL {failure}", file=sys.stderr)
        sys.exit(1)
