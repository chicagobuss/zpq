"""Observe existing neighbour routes at the real CLI entry point."""
import argparse
import json
from pathlib import Path

from keyed_k0 import run


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    args = parser.parse_args()
    args.workdir.mkdir(parents=True, exist_ok=True)
    cases = json.loads(Path("tools/check/cases/neighbours.json").read_text())["cases"]
    required = {"neighbours:owner:headline": "owner_groups", "neighbours:owner:count_top": "owner_groups",
                "neighbours:owner:count_distinct": "owner_groups", "neighbours:parts:headline": "ordered_parts"}
    found = set()
    for case in cases:
        if case["id"] not in required:
            continue
        sql = case["cli"][case["cli"].index("--query") + 1]
        result = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), 4, sql=sql)
        printed_paths, typed_paths = (summary["paths"] for summary in result[2])
        if required[case["id"]] not in printed_paths:
            raise AssertionError(f"{case['id']}: required route absent")
        found.add(case["id"])
        print(json.dumps({"case": case["id"], "printed_paths": printed_paths, "typed_paths": typed_paths}),
              flush=True)
    if found != set(required):
        raise AssertionError("missing route cases")


if __name__ == "__main__":
    main()
