"""Compare neighbour grouped answers and observe their actual automatic and disabled-family routes."""
import argparse
import hashlib
import json
import subprocess
from pathlib import Path

from keyed_k0 import explain, forced_pass, run, total_rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--reference-binary", type=Path, required=True)
    parser.add_argument("--check", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    args = parser.parse_args()
    if hashlib.sha256(args.binary.read_bytes()).digest() == hashlib.sha256(args.reference_binary.read_bytes()).digest():
        raise AssertionError("reference binary is identical to current binary")
    args.workdir.mkdir(parents=True, exist_ok=True)
    cases = json.loads(Path("tools/check/cases/neighbours.json").read_text())["cases"]
    cases = [case for case in cases if case["id"].startswith(("neighbours:owner:", "neighbours:parts:"))]
    for case in cases:
        sql = case["cli"][case["cli"].index("--query") + 1]
        first = None
        for jobs in (1, 2, 16, 64):
            current = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs, sql=sql)
            if jobs == 1:
                answer_path = args.workdir / "oracle-answer.jsonl"
                answer_path.write_bytes(current[0])
                spec = dict(case["oracle"])
                spec.pop("took", None)
                spec["sql"] = spec["sql"].replace("{path}", str(args.fixture.resolve()))
                request = {"fixture": str(args.fixture.resolve()), "answer": str(answer_path.resolve()), "spec": spec}
                judge = subprocess.run([str(args.check.resolve()), "compare", "--no-cache", "--python",
                                        str(Path(".venv/bin/python").absolute())], input=json.dumps(request) + "\n",
                                       text=True, capture_output=True, check=True)
                verdict = json.loads(judge.stdout)
                if not verdict.get("ok"):
                    raise AssertionError(f"{case['id']}: oracle rejected answer: {verdict}")
            previous = run(args.reference_binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                           require_paths=False, sql=sql)
            if current[:2] != previous[:2]:
                raise AssertionError(f"{case['id']} j{jobs}: reference answer differs")
            if first is None:
                first = current[:2]
            elif current[:2] != first:
                raise AssertionError(f"{case['id']} j{jobs}: worker answer differs")
            force = {name: "0" for name in ("ZPQ_INTEGER_RECORDS", "ZPQ_BYTE_RECORDS", "ZPQ_MSD_RECORDS",
                                            "ZPQ_ENCODED", "ZPQ_DENSE", "ZPQ_DISTINCT_PAIRS", "ZPQ_NDV_UNION")}
            generic = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs, force, sql=sql)
            automatic = set(current[2][1]["paths"])
            fallback = set(generic[2][1]["paths"])
            distinct = "hash_group_by" in fallback and bool(
                automatic.intersection({"coded_group_by", "dense_fold", "owner_groups"}))
            if distinct and current[:2] != generic[:2]:
                raise AssertionError(f"{case['id']} j{jobs}: disabled-family answer differs")
            distinct_parts = False
            if not distinct and "ordered_parts" in automatic:
                one_part = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                               {"ZPQ_ORDERED_PARTS": "0"}, sql=sql)
                if "ordered_parts" in one_part[2][1]["paths"] or current[:2] != one_part[:2]:
                    raise AssertionError(f"{case['id']} j{jobs}: one-part route or answer differs")
                distinct_parts = True
            if "keyed_fold" in automatic:
                raise AssertionError(f"{case['id']} j{jobs}: unforced scan reported keyed_fold")
            # The forced K2 fold runs on admitted shapes (and declines unsupported ones, falling back cleanly).
            forced = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                         {"ZPQ_KEYED_RECORDS": "1"}, sql=sql)
            if forced[:2] != current[:2] or forced[:2] != previous[:2]:
                raise AssertionError(f"{case['id']} j{jobs}: forced keyed_fold changed the answer vs current or release")
            forced_paths = set(forced[2][1]["paths"])
            participated = case["id"] not in {
                "neighbours:owner:count_distinct",
                "neighbours:owner:sum_expr",
                "neighbours:owner:distinct",
            }
            printed, events = forced_pass(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                                          sql)
            if printed != current[0]:
                raise AssertionError(f"{case['id']} j{jobs}: forced record pass changed the printed answer")
            if participated:
                if "keyed_fold" not in forced_paths:
                    raise AssertionError(f"{case['id']} j{jobs}: missing keyed_fold route: {sorted(forced_paths)}")
                if not events or "keyed_scatter" not in events or "keyed_fold" not in events:
                    raise AssertionError(f"{case['id']} j{jobs}: missing keyed_scatter/keyed_fold profile events")
                rows = total_rows(args.fixture)
                got = events["keyed_scatter"]["records"]
                if (got != events["keyed_fold"]["records"] or got > rows or ("WHERE" not in sql and got != rows)
                        or events["keyed_fold"]["groups"] < 1):
                    raise AssertionError(f"{case['id']} j{jobs}: forced K2 fold saw {got} of {rows} rows")
            else:
                if "keyed_fold" in forced_paths or events:
                    raise AssertionError(f"{case['id']} j{jobs}: declined shape unexpectedly took keyed_fold")
            print(json.dumps({"case": case["id"], "jobs": jobs, "rows": len(current[1]),
                              "forced_pass": events or None,
                              "auto_paths": sorted(automatic), "forced_paths": sorted(fallback),
                              "keyed_paths": sorted(forced_paths), "keyed_fold_participated": participated,
                              "distinct_hash_comparison": distinct, "distinct_one_part_comparison": distinct_parts,
                              "dispatch": (explain(args.binary.resolve(), args.fixture.resolve(), jobs, sql)
                                           if "sum(d)" in sql or "avg(d)" in sql or "avg(v)" in sql else None),
                              "reference_dispatch": (explain(args.reference_binary.resolve(), args.fixture.resolve(),
                                                             jobs, sql)
                                                     if "sum(d)" in sql or "avg(d)" in sql or "avg(v)" in sql
                                                     else None)}),
                  flush=True)


if __name__ == "__main__":
    main()
