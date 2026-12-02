"""Compare adversarial grouped DOUBLE bits against an independent ordered-block fold."""
import math
import struct

import pyarrow.parquet as pq
import pyarrow as pa

import prepare_keyed_k0


def check_bounds(binary, directory, run):
    # Each tuple was chosen at a boundary where the alternative merges different partials.
    probes = {"a": (0, 1, 2), "b": (0, 6, 7), "c": (0, 7, 8)}
    path = directory / "bounds-v1.parquet"
    schema = pa.schema([("k", pa.string()), ("v", pa.float64())])
    with pq.ParquetWriter(path, schema, use_dictionary=False) as writer:
        for rg in range(72):
            values = []
            for positions in probes.values():
                values.append(next((v for p, v in zip(positions, (1e16, -1e16, 1.0)) if p == rg), None))
            writer.write_table(pa.table({"k": list(probes), "v": values}, schema=schema))

    def fold(positions, blocks, ceiling=False):
        total = 0.0
        for block in range(blocks):
            bias = blocks - 1 if ceiling else 0
            lo = (block * 72 + bias) // blocks
            hi = ((block + 1) * 72 + bias) // blocks
            values = [v for p, v in zip(positions, (1e16, -1e16, 1.0)) if lo <= p < hi]
            if values:
                partial = 0.0
                for v in values:
                    partial += v
                total += partial
        return struct.pack("<d", total)

    golden = {"a": struct.pack("<d", 1.0), "b": struct.pack("<d", 1.0),
              "c": struct.pack("<d", 0.0)}
    if {k: fold(p, 64) for k, p in probes.items()} != golden:
        raise AssertionError("64-block fixture differs from asserted raw-bit goldens")
    for blocks, ceiling in ((48, False), (63, False), (65, False), (72, False), (64, True)):
        if all(fold(p, blocks, ceiling) == golden[k] for k, p in probes.items()):
            raise AssertionError(f"fixture accepts incorrect bounds: {blocks}, ceil={ceiling}")
        print(f"bounds negative: blocks={blocks} ceil={ceiling} rejected", flush=True)
    sql = "SELECT k, sum(v) AS s FROM '{path}' GROUP BY k ORDER BY k"
    for jobs in (1, 2, 16, 64):
        answer = run(binary, path, directory, jobs, sql=sql)
        if dict(answer[1]) != golden:
            raise AssertionError(f"j{jobs}: incorrect 64-block raw bits: {answer[1]}")
        if "keyed_fold" in answer[2][1]["paths"]:
            raise AssertionError(f"j{jobs}: unforced bounds run reported keyed_fold")
        forced = run(binary, path, directory, jobs, force={"ZPQ_KEYED_RECORDS": "1"}, sql=sql)
        if dict(forced[1]) != golden:
            raise AssertionError(f"j{jobs}: forced K2 fold incorrect 64-block raw bits: {forced[1]}")
        forced_paths = set(forced[2][1]["paths"])
        if "keyed_fold" not in forced_paths:
            raise AssertionError(f"j{jobs}: forced bounds run missing keyed_fold: {sorted(forced_paths)}")
        for unexpected in ("hash_group_by", "coded_group_by", "ordered_parts", "owner_groups"):
            if unexpected in forced_paths:
                raise AssertionError(f"j{jobs}: forced bounds run reported legacy {unexpected}")
        print(f"bounds: jobs={jobs} raw goldens matched (unforced + keyed_fold)", flush=True)


def check(binary, directory, run):
    check_bounds(binary, directory, run)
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
            if "keyed_fold" in result[2][1]["paths"]:
                raise AssertionError(f"{encoding} j{jobs}: unforced special reported keyed_fold")
            if reference is None:
                reference = result[:2]
            elif result[:2] != reference:
                raise AssertionError(f"{encoding} j{jobs}: ordered result differs")
            forced = run(binary, fixture, directory, jobs, force={"ZPQ_KEYED_RECORDS": "1"}, sql=sql)
            if forced[:2] != reference or "keyed_fold" not in forced[2][1]["paths"]:
                raise AssertionError(f"{encoding} j{jobs}: forced K2 fold special result or route differs")
            for unexpected in ("hash_group_by", "coded_group_by", "ordered_parts", "owner_groups"):
                if unexpected in forced[2][1]["paths"]:
                    raise AssertionError(f"{encoding} j{jobs}: forced K2 special reported legacy {unexpected}")
            print(f"special: encoding={encoding} jobs={jobs} groups={len(values)} "
                  f"paths={','.join(result[2][1]['paths'])} keyed={','.join(forced[2][1]['paths'])}", flush=True)
    special_sql = ("SELECT s, k, sum(u) AS su, min(u) AS lo, max(u) AS hi, avg(v) AS av "
                   "FROM '{path}' GROUP BY s, k")
    def _nonfinite_sum_avg_match(ref_rows, got_rows):
        if len(ref_rows) != len(got_rows):
            return False
        for ref_row, got_row in zip(ref_rows, got_rows):
            if ref_row[:2] != got_row[:2] or ref_row[3] != got_row[3] or ref_row[4] != got_row[4]:
                return False
            for idx in (2, 5):
                rb, gb = ref_row[idx], got_row[idx]
                if rb == gb:
                    continue
                if rb is None or gb is None:
                    return False
                # x86_64 vaddsd memory-operand commutation preserves non-NaNs bit-for-bit,
                # so only NaN+NaN payload/sign bits may differ between codegen paths.
                rf = struct.unpack("<d", rb)[0]
                gf = struct.unpack("<d", gb)[0]
                if not (math.isnan(rf) and math.isnan(gf)):
                    return False
        return True

    reference = None
    forced_reference = None
    for encoding in ("coded", "plain"):
        fixture = directory / f"special-{encoding}-*.parquet"
        for jobs in (1, 2, 16, 64):
            result = run(binary, fixture, directory, jobs, sql=special_sql)
            if "keyed_fold" in result[2][1]["paths"]:
                raise AssertionError(f"{encoding} j{jobs}: unforced nonfinite reported keyed_fold")
            if reference is None:
                reference = result[:2]
            elif result[:2] != reference:
                raise AssertionError(f"{encoding} j{jobs}: non-finite bits or validity differ")
            forced = run(binary, fixture, directory, jobs, force={"ZPQ_KEYED_RECORDS": "1"}, sql=special_sql)
            if forced_reference is None:
                forced_reference = forced[:2]
            elif forced[:2] != forced_reference:
                raise AssertionError(f"{encoding} j{jobs}: forced K2 fold nonfinite result not worker-invariant")
            if (forced[0] != reference[0]
                    or not _nonfinite_sum_avg_match(reference[1], forced[1])
                    or "keyed_fold" not in forced[2][1]["paths"]):
                raise AssertionError(f"{encoding} j{jobs}: forced K2 fold non-finite bits or route differ")
            for unexpected in ("hash_group_by", "coded_group_by", "ordered_parts", "owner_groups"):
                if unexpected in forced[2][1]["paths"]:
                    raise AssertionError(f"{encoding} j{jobs}: forced K2 nonfinite reported legacy {unexpected}")
            print(f"nonfinite: encoding={encoding} jobs={jobs} groups={len(result[1])} "
                  f"paths={','.join(result[2][1]['paths'])} keyed={','.join(forced[2][1]['paths'])}", flush=True)
