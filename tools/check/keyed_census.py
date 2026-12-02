"""Typed and printed parity for the named census-shaped DOUBLE cells."""
import argparse
import hashlib
import json
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from bench.suites import KEYED_CENSUS_QUERIES
from keyed_k0 import explain, run


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--reference-binary", type=Path, required=True)
    parser.add_argument("--pin-binary", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    args = parser.parse_args()
    hashes = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in
              (("candidate", args.binary), ("release", args.reference_binary), ("pin", args.pin_binary))}
    if len(set(hashes.values())) != len(hashes):
        raise AssertionError("candidate and reference binaries must be distinct")
    print(json.dumps({"binary_sha256": hashes}), flush=True)
    args.workdir.mkdir(parents=True, exist_ok=True)
    for name, template in KEYED_CENSUS_QUERIES.items():
        sql = template.replace("{T}", "'{path}'")
        first = None
        for jobs in (1, 2, 16, 64):
            current = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs, sql=sql)
            if name == "mid_10aggs" and jobs == 1:
                exact_sql = ("SELECT s_mid, count(*), sum(i32_hi), min(i32_mid), max(id), sum(dec) "
                             "FROM read_parquet(?) GROUP BY s_mid ORDER BY s_mid LIMIT 20")
                with duckdb.connect() as db:
                    db.execute("SET memory_limit='4GB'")
                    expected = db.execute(exact_sql, [str(args.fixture.resolve())]).fetchall()
                got = [(row[0], row[1], row[6], row[7], row[8], row[9]) for row in current[1]]
                if got != expected or any(row[5] is not None and row[5].as_tuple().exponent != -2 for row in got):
                    raise AssertionError("ten-aggregate integer or DECIMAL lanes differ from oracle")
            pinned = run(args.pin_binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                         require_paths=False, sql=sql)
            if current[:2] != pinned[:2]:
                raise AssertionError(f"{name} j{jobs}: reviewed pin answer differs")
            # Compare all floating lanes against the release without relying on DECIMAL semantics.
            release_sql = sql.replace(", sum(dec)", "") if name == "mid_10aggs" else sql
            released = run(args.reference_binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                           require_paths=False, sql=release_sql)
            release_candidate = (run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                                     sql=release_sql) if name == "mid_10aggs" else current)
            if release_candidate[:2] != released[:2]:
                raise AssertionError(f"{name} j{jobs}: released answer differs")
            if first is None:
                first = current[:2]
            elif current[:2] != first:
                raise AssertionError(f"{name} j{jobs}: worker answer differs")
            force = {key: "0" for key in ("ZPQ_INTEGER_RECORDS", "ZPQ_BYTE_RECORDS", "ZPQ_MSD_RECORDS",
                                           "ZPQ_ENCODED", "ZPQ_DENSE", "ZPQ_DISTINCT_PAIRS", "ZPQ_NDV_UNION")}
            generic = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs, force, sql=sql)
            auto_paths, forced_paths = set(current[2][1]["paths"]), set(generic[2][1]["paths"])
            if "keyed_fold" in auto_paths:
                raise AssertionError(f"{name} j{jobs}: unforced scan reported keyed_fold")
            keyed = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                        {"ZPQ_KEYED_RECORDS": "1"}, sql=sql)
            keyed_paths = set(keyed[2][1]["paths"])
            if keyed[:2] != current[:2] or keyed[:2] != pinned[:2]:
                raise AssertionError(f"{name} j{jobs}: forced keyed_fold differs from current or pin")
            if "keyed_fold" not in keyed_paths:
                raise AssertionError(f"{name} j{jobs}: forced keyed_fold missing route: {sorted(keyed_paths)}")
            keyed_release = (run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                                 {"ZPQ_KEYED_RECORDS": "1"}, sql=release_sql) if name == "mid_10aggs" else keyed)
            if keyed_release[:2] != released[:2] or "keyed_fold" not in keyed_release[2][1]["paths"]:
                raise AssertionError(f"{name} j{jobs}: forced keyed_fold release comparison or route differs")
            distinct = "hash_group_by" in forced_paths and bool(
                auto_paths.intersection({"coded_group_by", "dense_fold", "owner_groups"}))
            if distinct and current[:2] != generic[:2]:
                raise AssertionError(f"{name} j{jobs}: disabled-family answer differs")
            distinct_parts = False
            if not distinct and "ordered_parts" in auto_paths:
                one_part = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                               {"ZPQ_ORDERED_PARTS": "0"}, sql=sql)
                if "ordered_parts" in one_part[2][1]["paths"] or current[:2] != one_part[:2]:
                    raise AssertionError(f"{name} j{jobs}: one-part route or answer differs")
                distinct_parts = True
            print(json.dumps({"case": name, "jobs": jobs, "rows": len(current[1]),
                              "auto_paths": sorted(auto_paths), "forced_paths": sorted(forced_paths),
                              "keyed_paths": sorted(keyed_paths), "keyed_fold_participated": True,
                              "distinct_hash_comparison": distinct, "distinct_one_part_comparison": distinct_parts,
                              "dispatch": explain(args.binary.resolve(), args.fixture.resolve(), jobs, sql),
                              "reference_dispatch": explain(args.reference_binary.resolve(), args.fixture.resolve(),
                                                            jobs, release_sql),
                              "reference": "pin and 0.6.3"}), flush=True)


if __name__ == "__main__":
    main()
