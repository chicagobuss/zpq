"""Compare grouped answers across worker counts, including typed floating-point bits."""
import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import duckdb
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


def summary_of(stderr, require_paths=True):
    lines = [json.loads(line) for line in stderr.splitlines() if line.startswith(b"{")]
    summaries = [line for line in lines if line.get("type") == "summary"]
    if len(summaries) != 1 or not summaries[0].get("ok") or (require_paths and "paths" not in summaries[0]):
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
                 "ZPQ_DISTINCT_PAIRS", "ZPQ_NDV_UNION", "ZPQ_ORDERED_PARTS", "ZPQ_KEYED_RECORDS"):
        env.pop(name, None)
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
    env.pop("ZPQ_KEYED_RECORDS", None)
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


def forced_pass(binary, fixture, directory, jobs, sql, forced=True):
    """The printed answer and the forced record pass's two trace events (empty without the knob)."""
    sql = sql.replace("{path}", str(fixture))
    trace = directory / f"forced-pass-{jobs}.json"
    env = os.environ.copy()
    env.pop("ZPQ_KEYED_RECORDS", None)
    if forced:
        env["ZPQ_KEYED_RECORDS"] = "1"
    process = subprocess.run([str(binary), "query", "--query", sql, "-j", str(jobs), "--profile", str(trace)],
                             capture_output=True, check=True, env=env)
    profile = json.loads(trace.read_text())
    if profile["zpq"]["dropped_events"] or profile["zpq"]["omitted_events"]:
        raise AssertionError("forced pass trace dropped events")
    events = {}
    for event in profile["traceEvents"]:
        if event.get("name") == "keyed_verify":
            raise AssertionError("obsolete keyed_verify event emitted")
        if event.get("name") in ("keyed_scatter", "keyed_fold"):
            if event["name"] in events:
                raise AssertionError(f"{event['name']} ran twice")
            events[event["name"]] = event["args"]
    return process.stdout, events


def require_pass(events, rows, blocks, ordered=True):
    """The forced scatter and K2 fold ran once over every row, cut the work list into the scan's blocks."""
    scatter, fold = events.get("keyed_scatter"), events.get("keyed_fold")
    if scatter is None or fold is None:
        raise AssertionError("forced record pass or K2 fold did not run")
    if scatter["records"] != rows or fold["records"] != rows:
        raise AssertionError(f"forced record pass saw {scatter['records']}/{fold['records']} of {rows} rows")
    if scatter["blocks"] != blocks:
        raise AssertionError(f"forced record pass cut {scatter['blocks']} blocks, the scan cuts {blocks}")
    if not scatter["partitions"] <= scatter["segments"] <= max(blocks, scatter["workers"]) * scatter["partitions"]:
        raise AssertionError("forced record pass segments outside one per partition .. one per block and partition")
    if not 1 <= fold["groups"] <= rows:
        raise AssertionError("forced K2 fold group count outside 1..rows")
    if ordered and fold["flushes"] < 1:
        raise AssertionError("ordered K2 fold reported zero partial flushes")


def total_rows(fixture):
    import glob
    return sum(pq.ParquetFile(path).metadata.num_rows for path in glob.glob(str(fixture)))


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


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--fixture", type=Path)
    parser.add_argument("--workdir", type=Path, required=True)
    parser.add_argument("--reference-binary", type=Path)
    parser.add_argument("--pin-binary", type=Path)
    args = parser.parse_args()
    if args.reference_binary:
        require_distinct_binaries(args.binary, args.reference_binary)
    if args.pin_binary:
        require_distinct_binaries(args.binary, args.pin_binary)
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
        answer, typed, summaries = current
        if not typed:
            raise AssertionError("empty typed comparison")
        if reference is None:
            reference = current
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
        if "keyed_fold" in current[2][1]["paths"] or "keyed_fold" in current[2][0]["paths"]:
            raise AssertionError("unforced scan reported keyed_fold")
        # The forced K2 fold runs live over the scattered records and produces identical printed and typed answers.
        forced = run(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                     {"ZPQ_KEYED_RECORDS": "1"})
        compare_success(reference, forced, "keyed_fold")
        forced_paths = set(forced[2][1]["paths"])
        for unexpected in ("coded_group_by", "hash_group_by", "ordered_parts", "owner_groups"):
            if unexpected in forced_paths:
                raise AssertionError(f"forced K2 fold reported legacy path {unexpected}: {sorted(forced_paths)}")
        blocks = explain(args.binary.resolve(), args.fixture.resolve(), jobs)["derived_ordered_blocks"]
        printed, events = forced_pass(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                                      "SELECT g, sum(u) AS su, avg(u) AS au, sum(v) AS sv, avg(v) AS av "
                                      "FROM '{path}' GROUP BY g")
        if printed != answer:
            raise AssertionError("forced record pass changed the printed answer")
        require_pass(events, total_rows(args.fixture), blocks)
        if forced_pass(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve(), jobs,
                       "SELECT g, sum(u) AS su, avg(u) AS au, sum(v) AS sv, avg(v) AS av FROM '{path}' GROUP BY g",
                       forced=False)[1]:
            raise AssertionError("record pass events present without the knob")
        print(json.dumps({"jobs": jobs, "forced_pass": events}), flush=True)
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
        print(json.dumps({"jobs": 16, "budget": budget, "typed_paths": candidate[2][1]["paths"]}))
    check_budget_refusal(args.binary.resolve(), args.fixture.resolve())
    observe_workers(args.binary.resolve(), args.fixture.resolve(), args.workdir.resolve())
    compare_success(reference, reference, "coded_group_by")
    must_reject("missing-summary", lambda: summary_of(b""))
    must_reject("empty-answer", lambda: compare_answer(reference, (reference[0], [], reference[2])))
    must_reject("same-path", lambda: require_distinct_paths(reference, reference))
    must_reject("same-binary", lambda: require_distinct_binaries(args.binary, args.binary))
    ran = {"keyed_scatter": {"records": 10, "blocks": 4, "partitions": 2, "segments": 6, "workers": 2},
           "keyed_fold": {"records": 10, "groups": 3, "flushes": 2, "arena_bytes": 0, "partitions": 2}}
    require_pass(ran, 10, 4)
    must_reject("pass-absent", lambda: require_pass({}, 10, 4))
    must_reject("pass-lost-row", lambda: require_pass(ran, 11, 4))
    must_reject("pass-wrong-blocks", lambda: require_pass(ran, 10, 5))
    must_reject("pass-zero-flushes", lambda: require_pass(
        {**ran, "keyed_fold": {**ran["keyed_fold"], "flushes": 0}}, 10, 4))
    missing = (reference[0], reference[1], [reference[2][0], dict(reference[2][1], paths=[])])
    must_reject("missing-route", lambda: compare_success(reference, missing, "coded_group_by"))
    must_reject("missing-keyed-fold-route", lambda: compare_success(reference, missing, "keyed_fold"))
    changed = list(reference[1])
    first = list(changed[0])
    first[1] = bytes([first[1][0] ^ 1]) + first[1][1:]
    changed[0] = tuple(first)
    bad = (reference[0], changed, reference[2])
    must_reject("changed-bit", lambda: compare_success(reference, bad, "coded_group_by"))
    fault = args.workdir.resolve() / "competing-faults.parquet"
    pq.write_table(pa.table({"a": [1] * 2048, "d": [0 if i == 1900 else 1 for i in range(2048)],
                             "b": [9223372036854775807 if i == 2 else 1 for i in range(2048)]}), fault)
    error_reference = None
    for jobs in (1, 2, 16, 64):
        failure = run_failure(args.binary.resolve(), fault, jobs, "(a // d) + (b * b)")
        if failure[2] != "DivisionByZero":
            raise AssertionError(f"unexpected left-subtree error: {failure}")
        error_reference = error_reference or failure
        compare_failure(error_reference, failure)
        print(json.dumps({"jobs": jobs, "error": failure[2], "exit": failure[0], "diagnostic": failure[3]}))
    later = run_failure(args.binary.resolve(), fault, 1, "(b * b) + (a // d)")
    if later[2] != "IntegerOverflowMul" or later[0] != error_reference[0]:
        raise AssertionError(f"unexpected swapped-subtree error: {later}")
    must_reject("later-error", lambda: compare_failure(error_reference, later))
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
        forced_failure = run_failure(args.binary.resolve(), grouped_fixture, jobs, "(a // d) + (b * b)",
                                     grouped=True, force={"ZPQ_KEYED_RECORDS": "1"})
        compare_failure(grouped_reference, forced_failure)
        # Bare-column aggregate so keyed_scatter admits the query and hits the filter fault inside its own scan.
        admitted_where = "selected AND ((a // d) + (b * b)) != -1"
        admitted_auto = run_failure(args.binary.resolve(), grouped_fixture, jobs, "a", grouped=True,
                                    where=admitted_where)
        compare_failure(grouped_reference, admitted_auto)
        admitted_forced = run_failure(args.binary.resolve(), grouped_fixture, jobs, "a", grouped=True,
                                      force={"ZPQ_KEYED_RECORDS": "1"}, where=admitted_where)
        compare_failure(grouped_reference, admitted_forced)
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
    import keyed_special
    keyed_special.check(args.binary.resolve(), args.workdir.resolve(), run, references=references or None)


if __name__ == "__main__":
    main()
