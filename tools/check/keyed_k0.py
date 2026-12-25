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


# The engine asked, `ZPQ_ENGINE` of a test build. The new one (`spine`) has none of the routes this file forces or names:
# it is held to its own answers, bit for bit, whatever the workers and the budget, and to the same fixed references.
ENGINE = "today"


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


def summary_of(stderr, require_paths=True):
    lines = [json.loads(line) for line in stderr.splitlines() if line.startswith(b"{")]
    summaries = [line for line in lines if line.get("type") == "summary"]
    if len(summaries) != 1 or not summaries[0].get("ok") or (require_paths and ENGINE == "today" and "paths" not in summaries[0]):
        raise AssertionError("missing successful summary with paths")
    return summaries[0]


def run(binary, fixture, directory, jobs, force=None, require_paths=True, sql=None, max_memory=None):
    sql = (sql or "SELECT g, sum(u) AS su, avg(u) AS au, sum(v) AS sv, avg(v) AS av FROM '{path}' GROUP BY g")
    sql = sql.replace("{path}", str(fixture))
    output = directory / f"answer-{jobs}-{'forced' if force else 'auto'}.parquet"
    base = [str(binary), "query", "--query", sql, "-j", str(jobs), "--summary=json"]
    if max_memory:
        base.extend(["--max-memory", max_memory])
    env = os.environ.copy()
    for name in ("ZPQ_INTEGER_RECORDS", "ZPQ_BYTE_RECORDS", "ZPQ_MSD_RECORDS", "ZPQ_ENCODED", "ZPQ_DENSE",
                 "ZPQ_DISTINCT_PAIRS", "ZPQ_NDV_UNION", "ZPQ_ORDERED_PARTS"):
        env.pop(name, None)
    # These checks cover the coded and hash GROUP BY families. The direct fold may take a fixture whose PLAIN files
    # leave its group count unproven; its answer is held to these below ("auto").
    env["ZPQ_DIRECT_HASH_FOLD"] = "0"
    env.update(force or {})
    printed = subprocess.run(base, capture_output=True, check=True, env=env)
    typed = subprocess.run(base + ["--format", "parquet", "-o", str(output)], capture_output=True, check=True,
                           env=env)
    if not printed.stdout:
        raise AssertionError("printed comparison is empty")
    if typed.stdout:
        raise AssertionError("typed query produced unexpected stdout")
    summaries = [summary_of(process.stderr, require_paths) for process in (printed, typed)]
    table = pq.read_table(output)
    with duckdb.connect() as db:
        db.execute("SET memory_limit='4GB'")
        other = db.execute("SELECT * FROM read_parquet(?)", [str(output)]).to_arrow_table()
    if (table.schema.names != other.schema.names
            or [field.type for field in table.schema] != [field.type for field in other.schema]
            or cells(table) != cells(other)):
        raise AssertionError("PyArrow and DuckDB disagree on typed Parquet")
    return printed.stdout, cells(table), summaries


def compare_answer(reference, candidate):
    if not reference[1] or not candidate[1]:
        raise AssertionError("empty comparison")
    if reference[:2] != candidate[:2]:
        raise AssertionError("printed or typed answer differs")


def compare_success(reference, candidate, required):
    compare_answer(reference, candidate)
    if not required or required not in candidate[2][1]["paths"]:
        raise AssertionError("required route absent")


def require_distinct_paths(reference, candidate):
    if set(reference[2][1]["paths"]) == set(candidate[2][1]["paths"]):
        raise AssertionError("automatic and disabled-family paths are indistinguishable")


def require_distinct_binaries(first, second):
    if (first.samefile(second)
            or hashlib.sha256(first.read_bytes()).digest() == hashlib.sha256(second.read_bytes()).digest()):
        raise AssertionError("reference binary is identical to the current binary")


def compare_failure(reference, candidate):
    if reference != candidate or candidate[0] == 0 or candidate[1]:
        raise AssertionError("error, exit, diagnostic, or partial output differs")


def run_failure(binary, fixture, jobs, expression, grouped=False, force=None, where="selected"):
    sql = f"SELECT sum({expression}) AS v FROM '{fixture}'"
    if grouped:
        sql = (f"SELECT k, count(*) AS c, sum({expression}) AS v FROM '{fixture}' WHERE {where} "
               "GROUP BY k ORDER BY c DESC LIMIT 1")
    env = os.environ.copy()
    if force:
        env.update(force)
    process = subprocess.run([str(binary), "query", "--query", sql, "-j", str(jobs), "--summary=json"],
                             capture_output=True, env=env)
    messages = [json.loads(line) for line in process.stderr.splitlines() if line.startswith(b"{")]
    errors = [message for message in messages if message.get("type") == "error"]
    if len(errors) != 1 or not errors[0].get("code") or not errors[0].get("message"):
        raise AssertionError("missing error diagnostic")
    return process.returncode, process.stdout, errors[0]["code"], errors[0]["message"]


def explain(binary, fixture, jobs, sql=None):
    sql = sql or "SELECT g, sum(u) AS su, avg(u) AS au, sum(v) AS sv, avg(v) AS av FROM '{path}' GROUP BY g"
    sql = sql.replace("{path}", str(fixture))
    result = subprocess.run([str(binary), "query", "--query", sql, "-j", str(jobs), "--explain"],
                            capture_output=True, check=True)
    plan = json.loads(result.stdout)
    if not all(k in plan for k in ("workers", "work_items", "merge")):
        raise AssertionError("missing dispatch explanation")
    return {"planned_workers": plan["workers"], "work_items": plan["work_items"], "merge": plan["merge"],
            "derived_ordered_blocks": min(64, plan["work_items"]) if plan["merge"] == "ordered_blocks" else None}


def observe_workers(binary, fixture, directory):
    template = "SELECT k, sum(u) AS su, avg(u) AS au FROM '{path}' GROUP BY k"
    answer = run(binary, fixture, directory, 64, sql=template)[0]
    sql = template.replace("{path}", str(fixture))
    trace = directory / "workers.json"
    process = subprocess.run([str(binary), "query", "--query", sql, "-j", "64", "--profile", str(trace)],
                             capture_output=True, check=True)
    if process.stdout != answer:
        raise AssertionError("profiled query changed the printed answer")
    profile = json.loads(trace.read_text())
    if profile["zpq"]["dropped_events"] or profile["zpq"]["omitted_events"]:
        raise AssertionError("worker trace dropped events")
    workers = {event["tid"] for event in profile["traceEvents"] if event.get("name") == "row_group"}
    if not workers:
        raise AssertionError("worker trace has no row groups")
    print(json.dumps({"requested_jobs": 64, "observed_row_group_threads": len(workers)}))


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


def check_bounds(binary, directory, references=None):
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
    ref_goldens = {name: run(ref_bin, path, directory, 1, require_paths=False, sql=sql)[:2]
                   for name, ref_bin in (references or {}).items()}
    for jobs in (1, 2, 16, 64):
        answer = run(binary, path, directory, jobs, sql=sql)
        if dict(answer[1]) != golden:
            raise AssertionError(f"j{jobs}: incorrect compensated 64-block raw bits: {answer[1]}")
        for rname, rpair in ref_goldens.items():
            if answer[:2] != rpair:
                raise AssertionError(f"bounds j{jobs}: differs from {rname}")
        print(f"bounds: jobs={jobs} compensated goldens matched", flush=True)


def check_special_floats(binary, directory, references=None):
    import prepare_keyed_k0
    refs = references or {}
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
    reference, ref_pairs = None, {}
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
            for rname, rbin in refs.items():
                if rname not in ref_pairs:
                    ref_res = run(rbin, fixture, directory, 1, require_paths=False, sql=sql)
                    if ref_res[:2] != reference:
                        raise AssertionError(f"{rname} special finite differs from unforced")
                    ref_pairs[rname] = ref_res[:2]
            print(f"special: encoding={encoding} jobs={jobs} groups={len(values)} "
                  f"paths={','.join(result[2][1].get('paths', []))}", flush=True)
    special_sql = "SELECT s, k, sum(u) AS su, min(u) AS lo, max(u) AS hi, avg(v) AS av FROM '{path}' GROUP BY s, k"
    reference = None
    for encoding in ("coded", "plain"):
        fixture = directory / f"special-{encoding}-*.parquet"
        for jobs in (1, 2, 16, 64):
            result = run(binary, fixture, directory, jobs, sql=special_sql)
            if reference is None:
                reference = result[:2]
            elif result[:2] != reference:
                raise AssertionError(f"{encoding} j{jobs}: non-finite bits or validity differ")
            for rname, rbin in refs.items():
                ref_res = run(rbin, fixture, directory, jobs, require_paths=False, sql=special_sql)
                if ref_res[:2] != result[:2]:
                    raise AssertionError(f"{encoding} j{jobs}: non-finite differs from {rname}")
            print(json.dumps({"case": f"special:nonfinite:{encoding}", "jobs": jobs,
                              "groups": len(result[1]), "paths": result[2][1].get("paths")}), flush=True)


def check_exhaustive_nan(binary, directory, references=None):
    refs = references or {}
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

    def run_map(bin_path, fixture_path, jobs, tag, require_paths):
        out = directory / f"exh-{tag}-{jobs}.parquet"
        env = {k: v for k, v in os.environ.items() if not k.startswith("ZPQ_")}
        env["ZPQ_ENGINE"] = ENGINE
        cmd = [str(bin_path), "query", "--query", exh_sql.replace("{path}", str(fixture_path)),
               "-j", str(jobs), "--max-memory", "4G", "--summary=json", "--format", "parquet", "-o", str(out)]
        proc = subprocess.run(cmd, capture_output=True, check=True, env=env)
        summary = summary_of(proc.stderr, require_paths)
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
        return schema_sig, {row[0]: row[1:] for row in rows}, summary.get("paths")

    ref_sig, ref_map = None, None
    for enc in ("coded", "plain"):
        path = directory / f"exh-{enc}.parquet"
        for jobs in (1, 2, 16, 64):
            sig, got_map, paths = run_map(binary, path, jobs, f"{enc}-auto", True)
            if ref_map is None:
                ref_sig, ref_map = sig, got_map
            elif sig != ref_sig or got_map != ref_map:
                raise AssertionError(f"exhaustive {enc} j{jobs}: float bits, types, or keys differ")
            for rname, rbin in refs.items():
                rsig, rmap, _ = run_map(rbin, path, jobs, f"{enc}-{rname}", False)
                if rsig != sig or rmap != got_map:
                    raise AssertionError(f"exhaustive {enc} j{jobs}: differs from {rname}")
            nan_cells = sum(
                1 for vals in got_map.values() for raw in vals
                if isinstance(raw, bytes) and math.isnan(struct.unpack("<f" if len(raw) == 4 else "<d", raw)[0])
            )
            if nan_cells == 0:
                raise AssertionError(f"exhaustive {enc} j{jobs}: expected NaN cells to occur")
            print(json.dumps({"case": f"exhaustive_nan:{enc}", "jobs": jobs, "groups": len(got_map),
                              "nan_cells": nan_cells, "paths": paths}), flush=True)


def main():
    global ENGINE
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=("today", "spine"), default="today")
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--fixture", type=Path)
    parser.add_argument("--workdir", type=Path, required=True)
    parser.add_argument("--reference-binary", type=Path)
    parser.add_argument("--pin-binary", type=Path)
    args = parser.parse_args()
    ENGINE = args.engine
    if args.engine != "today" and (args.reference_binary or args.pin_binary):
        parser.error("a reference program is compared on the engine it has: use --engine today")
    if args.reference_binary:
        require_distinct_binaries(args.binary, args.reference_binary)
    if args.pin_binary:
        require_distinct_binaries(args.binary, args.pin_binary)
    args.workdir.mkdir(parents=True, exist_ok=True)
    os.environ["ZPQ_ENGINE"] = ENGINE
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
        answer, typed, summaries = current
        if not typed:
            raise AssertionError("empty typed comparison")
        if reference is None:
            reference = current
        if ENGINE != "today":
            compare_answer(reference, current)
            print(json.dumps({"jobs": jobs, "rows": len(typed), "stdout_sha256": hashlib.sha256(answer).hexdigest()}))
            continue
        compare_success(reference, current, "coded_group_by")
        generic = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                      {"ZPQ_ENCODED": "0", "ZPQ_DENSE": "0", "ZPQ_INTEGER_RECORDS": "0"})
        compare_success(reference, generic, "hash_group_by")
        one_part = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                       {"ZPQ_ORDERED_PARTS": "0"})
        compare_success(reference, one_part, "coded_group_by")
        if "ordered_parts" in one_part[2][1]["paths"]:
            raise AssertionError("one-part control reported ordered_parts")
        require_distinct_paths(current, generic)
        compare_answer(reference, run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                                      {"ZPQ_DIRECT_HASH_FOLD": "auto"}))
        if args.reference_binary:
            previous = run(args.reference_binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                           require_paths=False)
            if previous[:2] != current[:2]:
                raise AssertionError(f"reference answer differs at jobs={jobs}")
        dispatch = explain(args.binary.resolve(), args.fixture.resolve(), jobs)
        print(json.dumps({"jobs": jobs, "rows": len(typed), "stdout_sha256": hashlib.sha256(answer).hexdigest(),
                          "printed_paths": summaries[0]["paths"], "typed_paths": summaries[1]["paths"],
                          "generic_paths": generic[2][1]["paths"], "one_part_paths": one_part[2][1]["paths"],
                          "row_groups": summaries[1]["row_groups_in"],
                          "dispatch": dispatch}))
    if args.reference_binary:
        print(json.dumps({"reference_sha256": hashlib.sha256(args.reference_binary.read_bytes()).hexdigest()}))
    for budget in ("256M", "64M"):
        candidate = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), 16, max_memory=budget)
        compare_answer(reference, candidate)
        print(json.dumps({"jobs": 16, "budget": budget, "typed_paths": candidate[2][1].get("paths")}))
    check_budget_refusal(args.binary.resolve(), args.fixture.resolve())
    must_reject("missing-summary", lambda: summary_of(b""))
    must_reject("empty-answer", lambda: compare_answer(reference, (reference[0], [], reference[2])))
    must_reject("same-binary", lambda: require_distinct_binaries(args.binary, args.binary))
    if ENGINE == "today":
        observe_workers(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve())
        compare_success(reference, reference, "coded_group_by")
        must_reject("same-path", lambda: require_distinct_paths(reference, reference))
        missing = (reference[0], reference[1], [reference[2][0], dict(reference[2][1], paths=[])])
        must_reject("missing-route", lambda: compare_success(reference, missing, "coded_group_by"))
    changed = list(reference[1])
    first = list(changed[0])
    first[1] = bytes([first[1][0] ^ 1]) + first[1][1:]
    changed[0] = tuple(first)
    bad = (reference[0], changed, reference[2])
    must_reject("changed-bit", lambda: compare_answer(reference, bad))
    fault = args.workdir.resolve() / "competing-faults.parquet"
    pq.write_table(pa.table({"a": [1] * 2048, "d": [0 if i == 1900 else 1 for i in range(2048)],
                             "b": [9223372036854775807 if i == 2 else 1 for i in range(2048)]}), fault)
    # Of two failing rows the earlier engine names the side of the expression it computes first; the new one the first row.
    named = {"today": "DivisionByZero", "spine": "IntegerOverflowMul"}[ENGINE]
    error_reference = None
    for jobs in (1, 2, 16, 64):
        failure = run_failure(args.binary.resolve(), fault, jobs, "(a // d) + (b * b)")
        if failure[2] != named:
            raise AssertionError(f"unexpected error of two: {failure}")
        error_reference = error_reference or failure
        compare_failure(error_reference, failure)
        print(json.dumps({"jobs": jobs, "error": failure[2], "exit": failure[0], "diagnostic": failure[3]}))
    later = run_failure(args.binary.resolve(), fault, 1, "(b * b) + (a // d)")
    if later[2] != "IntegerOverflowMul" or later[0] != error_reference[0]:
        raise AssertionError(f"unexpected swapped-subtree error: {later}")
    other = later if ENGINE == "today" else run_failure(args.binary.resolve(), fault, 1, "a // d")
    if other[2] == named:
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
        if ENGINE != "today":
            print(json.dumps({"jobs": jobs, "grouped_error": failure[2], "exit": failure[0], "diagnostic": failure[3]}))
            continue
        sql = (f"SELECT k, count(*) AS c, sum((a // d) + (b * b)) AS v FROM '{grouped_fixture}' "
               "WHERE selected GROUP BY k ORDER BY c DESC LIMIT 1")
        plan = subprocess.run([str(args.binary.resolve()), "query", "--query", sql, "-j", str(jobs), "--explain"],
                              capture_output=True, check=True)
        dispatch = json.loads(plan.stdout)
        print(json.dumps({"jobs": jobs, "grouped_error": failure[2], "exit": failure[0],
                          "diagnostic": failure[3], "planned_workers": dispatch["workers"],
                          "work_items": dispatch["work_items"]}))
    references = {}
    if args.reference_binary:
        references["release"] = args.reference_binary.resolve()
    if args.pin_binary:
        references["pin"] = args.pin_binary.resolve()
    check_bounds(args.binary.resolve(), args.workdir.resolve(), references=references or None)
    check_special_floats(args.binary.resolve(), args.workdir.resolve(), references=references or None)
    check_exhaustive_nan(args.binary.resolve(), args.workdir.resolve(), references=references or None)


if __name__ == "__main__":
    main()
