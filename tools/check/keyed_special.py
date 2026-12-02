"""Compare adversarial grouped DOUBLE bits against an independent ordered-block fold."""
import math
import struct

import pyarrow.parquet as pq

import prepare_keyed_k0


def check(binary, directory, run):
    paths = []
    for index in range(4):
        path = directory / f"special-{'coded' if index < 2 else 'plain'}-{index % 2}.parquet"
        prepare_keyed_k0.write(path, index % 2, index < 2)
        paths.append(path)
    groups = []
    for path in paths[:2]:
        parquet = pq.ParquetFile(path)
        groups.extend(parquet.read_row_group(i, columns=["r", "s", "k", "u", "selected"]).to_pylist()
                      for i in range(parquet.num_row_groups))
    bits = {struct.unpack("<Q", struct.pack("<d", row["u"]))[0]
            for group in groups for row in group if row["u"] is not None}
    required = {0, 0x8000000000000000, 0x7ff0000000000000, 0xfff0000000000000, 0x7ff8000000000042}
    if not required.issubset(bits) or not any(all(row["u"] is None for row in group) for group in groups):
        raise AssertionError("fixture lost a special bit pattern or an all-NULL group")
    totals, sequential, counts = {}, {}, {}
    blocks = min(64, len(groups))
    for block in range(blocks):
        partial = {}
        for group in groups[block * len(groups) // blocks:(block + 1) * len(groups) // blocks]:
            for row in group:
                r = row["r"]
                if not row["selected"] or r % 101 == 0 or r % 103 == 0 or r % 107 == 0:
                    continue
                key = row["s"], row["k"]
                counts[key] = counts.get(key, 0) + 1
                value = row["u"]
                if value is not None:
                    if not math.isfinite(value):
                        raise AssertionError("non-finite value in finite reference")
                    partial[key] = partial.get(key, 0.0) + value
                    sequential[key] = sequential.get(key, 0.0) + value
        for key, value in partial.items():
            totals[key] = totals.get(key, 0.0) + value
    if not any(struct.pack("<d", totals[k]) != struct.pack("<d", sequential[k]) for k in totals):
        raise AssertionError("fixture does not distinguish block and one-pass sums")
    expected = {key: (struct.pack("<d", totals[key]) if key in totals else None, count)
                for key, count in counts.items()}
    sql = ("SELECT s, k, sum(u) AS su, count(*) AS c FROM '{path}' WHERE selected "
           "AND r % 101 != 0 AND r % 103 != 0 AND r % 107 != 0 GROUP BY s, k")
    reference = None
    for encoding in ("coded", "plain"):
        fixture = directory / f"special-{encoding}-*.parquet"
        for jobs in (1, 2, 16, 64):
            result = run(binary, fixture, directory, jobs, sql=sql)
            values = {(row[0], row[1]): (row[2], row[3]) for row in result[1]}
            if values != expected:
                raise AssertionError(f"{encoding} j{jobs}: ordered-block result differs")
            if reference is None:
                reference = result[:2]
            elif result[:2] != reference:
                raise AssertionError(f"{encoding} j{jobs}: ordered result differs")
            print(f"special: encoding={encoding} jobs={jobs} groups={len(values)} "
                  f"paths={','.join(result[2][1]['paths'])}", flush=True)
    special_sql = ("SELECT s, k, sum(u) AS su, min(u) AS lo, max(u) AS hi, avg(v) AS av "
                   "FROM '{path}' GROUP BY s, k")
    reference = None
    for encoding in ("coded", "plain"):
        fixture = directory / f"special-{encoding}-*.parquet"
        for jobs in (1, 2, 16, 64):
            result = run(binary, fixture, directory, jobs, sql=special_sql)
            if reference is None:
                reference = result[:2]
            elif result[:2] != reference:
                raise AssertionError(f"{encoding} j{jobs}: non-finite bits or validity differ")
            print(f"nonfinite: encoding={encoding} jobs={jobs} groups={len(result[1])} "
                  f"paths={','.join(result[2][1]['paths'])}", flush=True)
