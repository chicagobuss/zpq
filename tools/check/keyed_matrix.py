"""Check the ordered float-block suite against a released and a disabled-family path."""
import argparse
import hashlib
import json
from pathlib import Path

from keyed_k0 import explain, run


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--reference-binary", type=Path, required=True)
    parser.add_argument("--fixtures", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    args = parser.parse_args()
    current_hash = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    reference_hash = hashlib.sha256(args.reference_binary.read_bytes()).hexdigest()
    if current_hash == reference_hash:
        raise AssertionError("reference binary is identical to the current binary")
    print(json.dumps({"binary_sha256": current_hash, "reference_sha256": reference_hash}), flush=True)
    args.workdir.mkdir(parents=True, exist_ok=True)
    cases = json.loads(Path("tools/check/cases/float_blocks.json").read_text())["cases"]
    for case in cases:
        name = case["id"]
        fixture = args.fixtures / ("fsmall.parquet" if case["fixture"] == "fsmall" else "fblk-*.parquet")
        cli = case["cli"]
        sql = cli[cli.index("--query") + 1]
        first = None
        for jobs in (1, 2, 16, 64):
            current = run(args.binary.resolve(), fixture.resolve(), args.workdir.resolve(), jobs, sql=sql)
            old = run(args.reference_binary.resolve(), fixture.resolve(), args.workdir.resolve(), jobs,
                      require_paths=False, sql=sql)
            if not current[1] or current[:2] != old[:2]:
                raise AssertionError(f"{name} j{jobs}: release answer differs or is empty")
            if first is None:
                first = current[:2]
            elif current[:2] != first:
                raise AssertionError(f"{name} j{jobs}: current answer differs")
            forced = run(args.binary.resolve(), fixture.resolve(), args.workdir.resolve(), jobs,
                         {"ZPQ_ENCODED": "0", "ZPQ_DENSE": "0", "ZPQ_INTEGER_RECORDS": "0"}, sql=sql)
            auto_paths = set(current[2][1]["paths"])
            forced_paths = set(forced[2][1]["paths"])
            if "keyed_fold" in auto_paths:
                raise AssertionError(f"{name} j{jobs}: unforced scan reported keyed_fold")
            keyed = run(args.binary.resolve(), fixture.resolve(), args.workdir.resolve(), jobs,
                        {"ZPQ_KEYED_RECORDS": "1"}, sql=sql)
            if keyed[:2] != old[:2] or keyed[:2] != current[:2]:
                raise AssertionError(f"{name} j{jobs}: forced keyed_fold answer differs from release or unforced")
            keyed_paths = set(keyed[2][1]["paths"])
            participated = name != "float-blocks:two-keys"
            if participated and "keyed_fold" not in keyed_paths:
                raise AssertionError(f"{name} j{jobs}: forced keyed_fold missing route: {sorted(keyed_paths)}")
            if not participated and "keyed_fold" in keyed_paths:
                raise AssertionError(f"{name} j{jobs}: unexpected keyed_fold route for computed key")
            distinct = "hash_group_by" in forced_paths and bool(
                auto_paths.intersection({"coded_group_by", "dense_fold", "owner_groups"}))
            if distinct and current[:2] != forced[:2]:
                raise AssertionError(f"{name} j{jobs}: forced hash answer differs")
            distinct_parts = False
            if not distinct and "ordered_parts" in auto_paths:
                one_part = run(args.binary.resolve(), fixture.resolve(), args.workdir.resolve(), jobs,
                               {"ZPQ_ORDERED_PARTS": "0"}, sql=sql)
                if "ordered_parts" in one_part[2][1]["paths"]:
                    raise AssertionError(f"{name} j{jobs}: one-part route still reports ordered parts")
                if current[:2] != one_part[:2]:
                    raise AssertionError(f"{name} j{jobs}: one-part answer differs")
                distinct_parts = True
            print(json.dumps({"case": name, "jobs": jobs, "rows": len(current[1]),
                              "auto_paths": sorted(auto_paths), "forced_paths": sorted(forced_paths),
                              "keyed_paths": sorted(keyed_paths), "keyed_fold_participated": participated,
                              "distinct_hash_comparison": distinct, "distinct_one_part_comparison": distinct_parts,
                              "dispatch": explain(args.binary.resolve(), fixture.resolve(), jobs, sql),
                              "reference_dispatch": explain(args.reference_binary.resolve(), fixture.resolve(),
                                                            jobs, sql)}),
                  flush=True)


if __name__ == "__main__":
    main()
