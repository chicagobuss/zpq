"""Compare grouped answers across worker counts, including typed floating-point bits."""
import argparse
import hashlib
import itertools
import json
import math
import os
import re
import shutil
import struct
import subprocess
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


def cells(table):
    if table.num_rows == 0:
        raise AssertionError("empty typed comparison")
    table = table.combine_chunks()
    raw = []
    for field, column in zip(table.schema, table.columns):
        if pa.types.is_floating(field.type):
            array = column.chunk(0)
            raw.append((memoryview(array.buffers()[1]), array.offset, field.type.bit_width // 8))
        else:
            raw.append(None)
    result = []
    for index, row in enumerate(table.to_pylist()):
        values = []
        for value, buffer in zip(row.values(), raw):
            if value is not None and buffer is not None:
                data, offset, width = buffer
                value = bytes(data[(offset + index) * width:(offset + index + 1) * width])
            values.append(value)
        result.append(tuple(values))
    return result


def summary_of(stderr):
    lines = [json.loads(line) for line in stderr.splitlines() if line.startswith(b"{")]
    summaries = [line for line in lines if line.get("type") == "summary"]
    if len(summaries) != 1 or not summaries[0].get("ok"):
        raise AssertionError("missing successful summary")
    return summaries[0]


def run(binary, fixture, directory, jobs, sql=None, max_memory=None):
    sql = (sql or "SELECT g, sum(u) AS su, avg(u) AS au, sum(v) AS sv, avg(v) AS av FROM '{path}' GROUP BY g")
    sql = sql.replace("{path}", str(fixture))
    output = directory / f"answer-{jobs}.parquet"
    base = [str(binary), "query", "--query", sql, "-j", str(jobs), "--summary=json"]
    if max_memory:
        base.extend(["--max-memory", max_memory])
    printed = subprocess.run(base, capture_output=True, check=True)
    typed = subprocess.run(base + ["--format", "parquet", "-o", str(output)], capture_output=True, check=True)
    if not printed.stdout:
        raise AssertionError("printed comparison is empty")
    if typed.stdout:
        raise AssertionError("typed query produced unexpected stdout")
    for process in (printed, typed):
        summary_of(process.stderr)
    table = pq.read_table(output)
    with duckdb.connect() as db:
        db.execute("SET memory_limit='4GB'")
        other = db.execute("SELECT * FROM read_parquet(?)", [str(output)]).to_arrow_table()
    if (table.schema.names != other.schema.names
            or [field.type for field in table.schema] != [field.type for field in other.schema]
            or cells(table) != cells(other)):
        raise AssertionError("PyArrow and DuckDB disagree on typed Parquet")
    return printed.stdout, cells(table)


def compare_answer(reference, candidate):
    if not reference[1] or not candidate[1]:
        raise AssertionError("empty comparison")
    if reference != candidate:
        raise AssertionError("printed or typed answer differs")


def compare_failure(reference, candidate):
    if reference != candidate or candidate[0] == 0 or candidate[1]:
        raise AssertionError("error, exit, diagnostic, or partial output differs")


def run_failure(binary, fixture, jobs, expression, grouped=False, where="selected"):
    sql = f"SELECT sum({expression}) AS v FROM '{fixture}'"
    if grouped:
        sql = (f"SELECT k, count(*) AS c, sum({expression}) AS v FROM '{fixture}' WHERE {where} "
               "GROUP BY k ORDER BY c DESC LIMIT 1")
    process = subprocess.run([str(binary), "query", "--query", sql, "-j", str(jobs), "--summary=json"],
                             capture_output=True)
    messages = [json.loads(line) for line in process.stderr.splitlines() if line.startswith(b"{")]
    errors = [message for message in messages if message.get("type") == "error"]
    if len(errors) != 1 or not errors[0].get("code") or not errors[0].get("message"):
        raise AssertionError("missing error diagnostic")
    return process.returncode, process.stdout, errors[0]["code"], errors[0]["message"]


def check_budget_refusal(binary, fixture):
    sql = f"SELECT k, sum(u) AS su, avg(u) AS au FROM '{fixture}' GROUP BY k"
    process = subprocess.run([str(binary), "query", "--query", sql, "-j", "16", "--max-memory", "1M",
                              "--summary=json"], capture_output=True)
    errors = [json.loads(line) for line in process.stderr.splitlines() if line.startswith(b"{")]
    errors = [error for error in errors if error.get("type") == "error"]
    if (process.returncode == 0 or process.stdout or len(errors) != 1
            or errors[0].get("code") != "ExceededMemoryBudget"):
        raise AssertionError(f"unexpected terminal budget result: exit={process.returncode}, "
                             f"stdout_bytes={len(process.stdout)}, errors={errors}")
    print(json.dumps({"budget": "1M", "exit": process.returncode, "error": errors[0]["code"]}))


def must_reject(label, fn):
    try:
        fn()
    except AssertionError:
        print(json.dumps({"self_test": label, "rejected": True}))
        return
    raise AssertionError(f"comparator accepted {label}")


def _neumaier_add(acc, v):
    if acc is None:
        return (v, 0.0)
    s, c = acc
    t = s + v
    if math.isfinite(t):
        c += (s - t) + v if abs(s) >= abs(v) else (v - t) + s
        return (t, c)
    return (t, 0.0)


def _neumaier_merge(dst, src):
    if src is None:
        return dst
    if dst is None:
        return src
    out = _neumaier_add(dst, src[0])
    return _neumaier_add(out, src[1]) if src[1] != 0.0 else out


def _neumaier_result(acc):
    s, c = acc
    return s if not math.isfinite(s) or c == 0.0 else s + c


def check_bounds(binary, directory):
    probes = {"a": (0, 1, 2), "b": (0, 6, 7), "c": (0, 7, 8)}
    path = directory / "bounds-v1.parquet"
    schema = pa.schema([("k", pa.string()), ("v", pa.float64())])
    with pq.ParquetWriter(path, schema, use_dictionary=False) as writer:
        for rg in range(72):
            values = [next((v for p, v in zip(pos, (1e16, -1e16, 1.0)) if p == rg), None) for pos in probes.values()]
            writer.write_table(pa.table({"k": list(probes), "v": values}, schema=schema))

    def fold_compensated(positions):
        total = None
        for block in range(64):
            lo, hi = (block * 72) // 64, ((block + 1) * 72) // 64
            partial = None
            for p, v in zip(positions, (1e16, -1e16, 1.0)):
                if lo <= p < hi:
                    partial = _neumaier_add(partial, v)
            total = _neumaier_merge(total, partial)
        return struct.pack("<d", _neumaier_result(total))

    golden = {k: struct.pack("<d", 1.0) for k in probes}
    if {k: fold_compensated(p) for k, p in probes.items()} != golden:
        raise AssertionError("64-block Neumaier fixture differs from exact 1.0 reference")
    sql = "SELECT k, sum(v) AS s FROM '{path}' GROUP BY k ORDER BY k"
    for jobs in (1, 2, 16, 64):
        answer = run(binary, path, directory, jobs, sql=sql)
        if dict(answer[1]) != golden:
            raise AssertionError(f"j{jobs}: incorrect compensated 64-block raw bits: {answer[1]}")
        print(f"bounds: jobs={jobs} compensated goldens matched", flush=True)


def check_special_floats(binary, directory):
    import prepare_keyed_k0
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
    totals, naive_totals, counts = {}, {}, {}
    blocks = min(64, len(groups))
    for block in range(blocks):
        partial, naive_partial = {}, {}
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
                    partial[key] = _neumaier_add(partial.get(key), value)
                    naive_partial[key] = naive_partial.get(key, 0.0) + value
        for key, value in partial.items():
            totals[key] = _neumaier_merge(totals.get(key), value)
        for key, value in naive_partial.items():
            naive_totals[key] = naive_totals.get(key, 0.0) + value
    if not any(struct.pack("<d", _neumaier_result(totals[k])) != struct.pack("<d", naive_totals[k]) for k in totals):
        raise AssertionError("fixture does not distinguish Neumaier-compensated and naive sums")
    expected = {key: (struct.pack("<d", _neumaier_result(totals[key])) if key in totals else None, count)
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
                reference = result
            elif result != reference:
                raise AssertionError(f"{encoding} j{jobs}: ordered result differs")
            print(f"special: encoding={encoding} jobs={jobs} groups={len(values)}", flush=True)
    special_sql = "SELECT s, k, sum(u) AS su, min(u) AS lo, max(u) AS hi, avg(v) AS av FROM '{path}' GROUP BY s, k"
    reference = None
    for encoding in ("coded", "plain"):
        fixture = directory / f"special-{encoding}-*.parquet"
        for jobs in (1, 2, 16, 64):
            result = run(binary, fixture, directory, jobs, sql=special_sql)
            if reference is None:
                reference = result
            elif result != reference:
                raise AssertionError(f"{encoding} j{jobs}: non-finite bits or validity differ")
            print(json.dumps({"case": f"special:nonfinite:{encoding}", "jobs": jobs,
                              "groups": len(result[1])}), flush=True)


def check_exhaustive_nan(binary, directory):
    specials = [
        (0x7ff0000000000000, 0x7f800000),  # +inf
        (0xfff0000000000000, 0xff800000),  # -inf
        (0x7ff8000000000042, 0x7fc00042),  # +qNaN payload 0x42
        (0xfff8000000000043, 0xffc00043),  # -qNaN payload 0x43
        (0x7ff8000000000000, 0x7fc00000),  # default NaN
        (0x8000000000000000, 0x80000000),  # -0.0
        (0x3ff0000000000000, 0x3f800000),  # 1.0
        (0x7ff0000000000001, 0x7f800001),  # sNaN
    ]
    layouts = {"same": (0, 0, 0), "split3": (0, 1, 2), "split12": (0, 0, 1), "split1_23": (0, 1, 1)}
    exh_sql = "SELECT k, sum(u) AS su, avg(u) AS au, avg(v) AS av, sum(v) AS sv FROM '{path}' GROUP BY k"

    for coded in (False, True):
        path = directory / f"exh-{'coded' if coded else 'plain'}.parquet"
        keys, rgs, u, v = [], [], [], []
        seqs = list(itertools.product(range(len(specials)), repeat=3))
        for lname, lay in layouts.items():
            for si, seq in enumerate(seqs):
                for pos, sp in enumerate(seq):
                    keys.append(f"{lname}:{si}")
                    rgs.append(lay[pos])
                    u.append(struct.unpack("<d", struct.pack("<Q", specials[sp][0]))[0])
                    v.append(struct.unpack("<f", struct.pack("<I", specials[sp][1]))[0])
        for rg in range(4):
            keys.append("pad")
            rgs.append(rg)
            u.append(1.0)
            v.append(1.0)
        order = np.argsort(np.array(rgs), kind="stable")
        keys, rgs, u, v = ([arr[i] for i in order] for arr in (keys, rgs, u, v))
        table = pa.table({"k": pa.array(keys), "u": pa.array(u, type=pa.float64()), "v": pa.array(v, type=pa.float32())})
        with pq.ParquetWriter(path, table.schema, use_dictionary=coded) as writer:
            for rg in range(4):
                writer.write_table(table.take([i for i, r in enumerate(rgs) if r == rg]))
        if pq.ParquetFile(path).metadata.num_row_groups != 4:
            raise AssertionError("exhaustive fixture did not write 4 row groups")

    def run_map(fixture_path, jobs, tag):
        out = directory / f"exh-{tag}-{jobs}.parquet"
        env = {k: v for k, v in os.environ.items() if not k.startswith("ZPQ_")}
        cmd = [str(binary), "query", "--query", exh_sql.replace("{path}", str(fixture_path)),
               "-j", str(jobs), "--max-memory", "4G", "--summary=json", "--format", "parquet", "-o", str(out)]
        proc = subprocess.run(cmd, capture_output=True, check=True, env=env)
        summary_of(proc.stderr)
        table = pq.read_table(out)
        with duckdb.connect() as db:
            db.execute("SET memory_limit='4GB'")
            other = db.execute("SELECT * FROM read_parquet(?)", [str(out)]).to_arrow_table()
        rows = cells(table)
        if (table.schema.names != other.schema.names
                or [f.type for f in table.schema] != [f.type for f in other.schema]
                or rows != cells(other)):
            raise AssertionError(f"PyArrow and DuckDB disagree on {out}")
        schema_sig = tuple((f.name, str(f.type)) for f in table.schema)
        return schema_sig, {row[0]: row[1:] for row in rows}

    ref_sig, ref_map = None, None
    for enc in ("coded", "plain"):
        path = directory / f"exh-{enc}.parquet"
        for jobs in (1, 2, 16, 64):
            sig, got_map = run_map(path, jobs, enc)
            if ref_map is None:
                ref_sig, ref_map = sig, got_map
            elif sig != ref_sig or got_map != ref_map:
                raise AssertionError(f"exhaustive {enc} j{jobs}: float bits, types, or keys differ")
            nan_cells = sum(
                1 for vals in got_map.values() for raw in vals
                if isinstance(raw, bytes) and math.isnan(struct.unpack("<f" if len(raw) == 4 else "<d", raw)[0])
            )
            if nan_cells == 0:
                raise AssertionError(f"exhaustive {enc} j{jobs}: expected NaN cells to occur")
            print(json.dumps({"case": f"exhaustive_nan:{enc}", "jobs": jobs, "groups": len(got_map),
                              "nan_cells": nan_cells}), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--fixture", type=Path)
    parser.add_argument("--workdir", type=Path, required=True)
    args = parser.parse_args()
    args.workdir.mkdir(parents=True, exist_ok=True)
    # These numbered files are owned by this fixture; stale copies change the work list and its block bounds.
    for pattern in (r"wide-\d+\.parquet", r"special-(?:coded|plain)-\d+\.parquet",
                    r"fault-\d+\.parquet", r"exh-(?:coded|plain)\.parquet"):
        for path in args.workdir.iterdir():
            if re.fullmatch(pattern, path.name):
                path.unlink()
    if args.fixture is None:
        import prepare_float_blocks as fixture
        for index, (count, coded) in enumerate(((41, True), (38, False), (33, False))):
            path = args.workdir / f"wide-{index}.parquet"
            fixture.write(path, fixture.sizes(count, index, 30), index * 10_000_000, coded)
            for copy in range(1, 4):
                shutil.copyfile(path, args.workdir / f"wide-{index + copy * 3}.parquet")
        args.fixture = args.workdir / "wide-*.parquet"
    reference = None
    for jobs in (1, 2, 16, 64):
        current = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs)
        answer, typed = current
        if not typed:
            raise AssertionError("empty typed comparison")
        if reference is None:
            reference = current
        compare_answer(reference, current)
        print(json.dumps({"jobs": jobs, "rows": len(typed), "stdout_sha256": hashlib.sha256(answer).hexdigest()}))
    for budget in ("256M", "64M"):
        candidate = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), 16, max_memory=budget)
        compare_answer(reference, candidate)
        print(json.dumps({"jobs": 16, "budget": budget, "rows": len(candidate[1])}))
    check_budget_refusal(args.binary.resolve(), args.fixture.resolve())
    must_reject("missing-summary", lambda: summary_of(b""))
    must_reject("empty-answer", lambda: compare_answer(reference, (reference[0], [])))
    changed = list(reference[1])
    first = list(changed[0])
    first[1] = bytes([first[1][0] ^ 1]) + first[1][1:]
    changed[0] = tuple(first)
    bad = (reference[0], changed)
    must_reject("changed-bit", lambda: compare_answer(reference, bad))
    fault = args.workdir.resolve() / "competing-faults.parquet"
    pq.write_table(pa.table({"a": [1] * 2048, "d": [0 if i == 1900 else 1 for i in range(2048)],
                             "b": [9223372036854775807 if i == 2 else 1 for i in range(2048)]}), fault)
    # Of two failing rows the first one is named, whichever side of the expression fails there.
    error_reference = None
    for jobs in (1, 2, 16, 64):
        failure = run_failure(args.binary.resolve(), fault, jobs, "(a // d) + (b * b)")
        if failure[2] != "IntegerOverflowMul":
            raise AssertionError(f"unexpected error of two: {failure}")
        error_reference = error_reference or failure
        compare_failure(error_reference, failure)
        print(json.dumps({"jobs": jobs, "error": failure[2], "exit": failure[0], "diagnostic": failure[3]}))
    later = run_failure(args.binary.resolve(), fault, 1, "(b * b) + (a // d)")
    if later[2] != "IntegerOverflowMul" or later[0] != error_reference[0]:
        raise AssertionError(f"unexpected swapped-subtree error: {later}")
    other = run_failure(args.binary.resolve(), fault, 1, "a // d")
    if other[2] != "DivisionByZero":
        raise AssertionError(f"the other error was not reported: {other}")
    must_reject("later-error", lambda: compare_failure(error_reference, other))
    paths = [args.workdir.resolve() / f"fault-{index}.parquet" for index in range(2)]
    schema = pa.schema([("k", pa.int64()), ("a", pa.int64()), ("b", pa.int64()), ("d", pa.int64()),
                        ("selected", pa.bool_())])
    for file_index, path in enumerate(paths):
        with pq.ParquetWriter(path, schema, use_dictionary=False) as writer:
            for rg in range(36):
                rows = 65_536
                k, b, d, selected = [0] * rows, [1] * rows, [1] * rows, [True] * rows
                if file_index == 0 and rg == 0:
                    d[3], selected[3] = 0, False
                if file_index == 0 and rg == 1:
                    k[4], d[4] = 1, 0
                if file_index == 1 and rg == 0:
                    k[0], b[0] = 1, 9223372036854775807
                writer.write_table(pa.table({"k": k, "a": [1] * rows, "b": b, "d": d, "selected": selected},
                                            schema=schema))
    grouped_reference = None
    for jobs in (1, 2, 16, 64):
        grouped_fixture = args.workdir.resolve() / "fault-*.parquet"
        failure = run_failure(args.binary.resolve(), grouped_fixture, jobs, "(a // d) + (b * b)", grouped=True)
        if failure[2] != "DivisionByZero":
            raise AssertionError(f"unexpected grouped worker error: {failure}")
        grouped_reference = grouped_reference or failure
        compare_failure(grouped_reference, failure)
        admitted_where = "selected AND ((a // d) + (b * b)) != -1"
        admitted_auto = run_failure(args.binary.resolve(), grouped_fixture, jobs, "a", grouped=True,
                                    where=admitted_where)
        compare_failure(grouped_reference, admitted_auto)
        print(json.dumps({"jobs": jobs, "grouped_error": failure[2], "exit": failure[0], "diagnostic": failure[3]}))
    check_bounds(args.binary.resolve(), args.workdir.resolve())
    check_special_floats(args.binary.resolve(), args.workdir.resolve())
    check_exhaustive_nan(args.binary.resolve(), args.workdir.resolve())


if __name__ == "__main__":
    main()
