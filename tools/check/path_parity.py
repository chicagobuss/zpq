#!/usr/bin/env python3
"""Byte parity of zpq-check output cases under the registered in-process execution overrides."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import time

import duckdb
import pyarrow.parquet as pq


ROOT = Path(__file__).resolve().parents[2]
REGISTRY = ROOT / "tools/check/force_knobs.json"


def normalized(value):
    if isinstance(value, float) and math.isnan(value):
        return ("NaN",)
    if isinstance(value, dict):
        return tuple((k, normalized(v)) for k, v in value.items())
    if isinstance(value, (list, tuple)):
        return tuple(normalized(v) for v in value)
    return value


def read_proof(work, fmt):
    if fmt == "json":
        return json.loads((work / "parity-json-proof.json").read_text())
    return json.loads((work / "parity-proof.json").read_text())["parquet"]


def read_json_rows(path):
    text = path.read_text()
    if text.startswith("["):
        return json.loads(text)
    return [json.loads(line) for line in text.splitlines() if line]


def unpathed(text, work):
    return text.replace(str(work), "<work>")


def assert_no_rows_written(output, fmt, label):
    if not output.exists():
        return
    # In-process runParity passes the target fd directly to engine.runPrintTo without CLI
    # OutputPublication staging, so Parquet writer init emits only the 4-byte PAR1 magic before scan.
    if fmt == "parquet" and output.read_bytes() == b"PAR1":
        return
    raise AssertionError(f"PARTIAL OUTPUT ON ERROR: {label}: {output} ({output.stat().st_size} bytes)")


def check_evidence(kind, before, after, case_mode="answer"):
    if kind == "unavailable":
        return "no existing trace/EXPLAIN assertion; follow-up"
    if kind == "rows_run":
        if case_mode == "answer":
            bpaths, apaths = set(before.get("paths", [])), set(after.get("paths", []))
            assert "row_run" in bpaths and not {"row_heap", "row_full"} & bpaths, (
                f"default did not take row_run: {sorted(bpaths)}"
            )
            assert "row_heap" in apaths and "row_run" not in apaths, (
                f"ZPQ_ROWS_RUN=0 did not take row_heap: {sorted(apaths)}"
            )
            return "default took row_run and ZPQ_ROWS_RUN=0 took row_heap"
        if case_mode == "error_parity":
            assert before["dropped"] == after["dropped"] == 0, "truncated row_run error evidence"
            a = dict(zip(before["event_names"], before["events"]))
            b = dict(zip(after["event_names"], after["events"]))
            assert a.get("scan_worker", 0) > 0, f"default did not execute worker-run before replay: {a}"
            assert b.get("scan_worker", 0) == 0, f"ZPQ_ROWS_RUN=0 unexpectedly ran scan_worker: {b}"
            return "default ran worker-run before replaying legacy first error; ZPQ_ROWS_RUN=0 took serial heap directly"
        if case_mode == "budget_recovery":
            bpaths = set(before.get("paths", []))
            assert {"row_run", "row_run_full", "row_run_recovered"} <= bpaths, (
                f"default did not mark budget recovery: {sorted(bpaths)}"
            )
            assert not {"row_full", "row_heap"} & bpaths, (
                f"default unexpectedly marked legacy route alongside recovery: {sorted(bpaths)}"
            )
            assert after.get("error") == "ExceededMemoryBudget", (
                f"ZPQ_ROWS_RUN=0 did not refuse with ExceededMemoryBudget: {after.get('error')}"
            )
            return "default recovered via row_run_recovered while ZPQ_ROWS_RUN=0 refused ExceededMemoryBudget"
        raise AssertionError(f"unsupported case_mode for rows_run: {case_mode}")
    owner = {
        "byte_owner": ["byte_fold", "byte_top_fold"],
        "dense": ["dense_fold"],
        "integer_owner": ["integer_fold"],
        "msd_owner": ["msd_fold"],
    }
    if kind in owner:
        assert before["dropped"] == after["dropped"] == 0, "truncated owner evidence"
        a = dict(zip(before["event_names"], before["events"]))
        b = dict(zip(after["event_names"], after["events"]))
        assert sum(a.get(k, 0) for k in owner[kind]) > 0, "default owner did not complete"
        assert sum(b.get(k, 0) for k in owner[kind]) == 0, "disabled owner completed"
        return "owner completed by default and was avoided when disabled"
    a, b = (json.loads(p["explain"]) for p in (before, after))
    if kind == "encoded":
        assert a["encoded"] is True and b["encoded"] is False
    elif kind == "partitioned":
        assert a["strategy"] != "partitioned_hash" and b["strategy"] == "partitioned_hash"
    elif kind == "union":
        assert a["ndv"]["union_complete"] is True
        assert b["ndv"]["union_attempted"] is False
    elif kind == "sketch_off":
        assert a["strategy"] == "sketch" and b["sketch"] is None
    elif kind == "census_off":
        assert a["strategy"] == "sketch"
        assert a["sketch"]["census_allowed"] or a["sketch"]["census_fused"]
        assert not b["sketch"]["census_allowed"] and not b["sketch"]["census_fused"]
    else:
        raise AssertionError(f"unknown evidence rule: {kind}")
    return "existing EXPLAIN proves the forced choice"


def matrix_ids(m):
    """Case ids a matrix expands to (zpq-check's `expand`): only ids are needed to find a case's file."""
    import itertools
    dims = list(m["vars"])
    for combo in itertools.product(*(list(m["vars"][d]) for d in dims)):
        if "cells" in m and combo[1] not in m["cells"].get(combo[0], []):
            continue
        env = {}
        for d, name in zip(dims, combo):
            env[d] = name
            env.update(m["vars"][d][name])
        cid = m["case"]["id"]
        for _ in range(4):
            cid = re.sub(r"\$\{([^}]+)\}", lambda x: str(env.get(x.group(1)) or ""), cid)
        yield cid


def execution_switches(root):
    sources = [root / "src/engine.zig", *(root / "src/engine").rglob("*.zig")]
    switches = set()
    for source in sources:
        switches.update(re.findall(r'envDisables\([^\n]*?"(ZPQ_[A-Z0-9_]+)"', source.read_text()))
    assert switches, "no execution switches found in engine sources"
    return switches


def run(args):
    knobs = json.loads(REGISTRY.read_text())
    names = {k["name"] for k in knobs}
    switches = execution_switches(ROOT)
    assert switches <= names, f"unregistered execution switches: {switches - names}"
    cases = {}
    case_specs = {}
    for path in sorted((ROOT / "tools/check/cases").glob("*.json")):
        doc = json.loads(path.read_text())
        for c in doc.get("cases", []):
            cid = c["id"]
            assert cid not in cases, f"duplicate case id: {cid}"
            cases[cid] = path
            case_specs[cid] = c
        for m in doc.get("matrices", []):
            for cid in matrix_ids(m):
                assert cid not in cases, f"duplicate case id: {cid}"
                cases[cid] = path
    env = {k: v for k, v in os.environ.items() if k not in names}
    shutil.rmtree(args.out, ignore_errors=True)  # scratch: a rerun never reads an earlier run's outputs
    args.out.mkdir(parents=True)
    records = []
    con = duckdb.connect()
    con.execute("SET memory_limit='8GB'")
    con.execute("SET threads=2")
    started = time.monotonic()
    for knob in knobs:
        case_modes = knob.get("case_modes", {})
        unknown_mode_cases = set(case_modes) - set(knob["cases"])
        assert not unknown_mode_cases, f"{knob['name']}: case_modes references unknown cases: {unknown_mode_cases}"
        for index, case_id in enumerate(knob["cases"]):
            case_mode = case_modes.get(case_id, "answer")
            assert case_mode in ("answer", "error_parity", "budget_recovery"), (
                f"{knob['name']} {case_id}: unknown case_mode {case_mode!r}"
            )
            alternate = "alternate" if "alternate" in knob else "off"
            modes = [("default", None), (alternate, knob[alternate])]
            folders = {}
            for mode, value in modes:
                assert time.monotonic() - started < 900, "path-parity stage exceeded 15 minutes"
                work = args.out / f"{knob['name']}-{index}-{mode}"
                cmd = [str(args.check), "--cases", str(cases[case_id]), "--duckdb", str(args.duckdb),
                       "--python", os.sys.executable, "--work", str(work), "--parity-case", case_id]
                if value is not None:
                    cmd.extend(["--force", f"{knob['name']}={value}"])
                with (args.out / f"{work.name}.log").open("w") as log:
                    proc = subprocess.run(cmd, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=120)
                assert proc.returncode == 0, f"{knob['name']} {mode}: see {work.name}.log"
                folders[mode] = work
            status = "unverified" if knob["evidence"] == "unavailable" else "pass"
            record = {"knob": knob["name"], "case": case_id, "case_mode": case_mode, "status": status, "formats": {},
                      "pair_kind": knob.get("pair_kind", "disable"), "note": knob.get("note"),
                      "alternate_value": knob[alternate]}
            recovered_rows = {}
            for fmt in ("json", "parquet"):
                before = read_proof(folders["default"], fmt)
                after = read_proof(folders[alternate], fmt)
                if case_mode == "answer":
                    assert before.get("error") is None and after.get("error") is None, (
                        f"UNEXPECTED ERROR: {knob['name']} {case_id} {fmt}: "
                        f"default={before.get('error')!r} {alternate}={after.get('error')!r}"
                    )
                    reference = (folders["default"] / f"parity.{fmt}").read_bytes()
                    for mode, work in folders.items():
                        output = work / f"parity.{fmt}"
                        assert output.read_bytes() == reference, (
                            f"ENGINE DIVERGENCE: {knob['name']} {case_id} {mode} {fmt}; preserve {work}"
                        )
                        if fmt == "parquet":
                            arrow = pq.read_table(output)
                            other = con.execute("SELECT * FROM read_parquet(?)", [str(output)]).fetch_arrow_table()
                            assert normalized(arrow.to_pylist()) == normalized(other.to_pylist()), output
                        else:
                            read_json_rows(output)
                    proof = check_evidence(knob["evidence"], before, after, case_mode=case_mode)
                    record["formats"][fmt] = {"sha256": hashlib.sha256(reference).hexdigest(),
                                              "status": status, "byte_parity": "pass", "evidence": proof}
                elif case_mode == "error_parity":
                    assert before.get("error"), f"{knob['name']} {case_id} default {fmt} unexpectedly succeeded"
                    assert after.get("error") == before["error"], (
                        f"ERROR DIVERGENCE: {knob['name']} {case_id} {fmt}: "
                        f"default={before.get('error')!r} vs {alternate}={after.get('error')!r}"
                    )
                    assert before.get("diag"), f"{knob['name']} {case_id} default {fmt} missing diagnostic"
                    before_diag = unpathed(before["diag"], folders["default"])
                    after_diag = unpathed(after.get("diag", ""), folders[alternate])
                    assert after_diag == before_diag, (
                        f"DIAGNOSTIC DIVERGENCE: {knob['name']} {case_id} {fmt}: "
                        f"default={before_diag!r} vs {alternate}={after_diag!r}"
                    )
                    for mode, work in folders.items():
                        output = work / f"parity.{fmt}"
                        assert_no_rows_written(output, fmt, f"{knob['name']} {case_id} {mode} {fmt}")
                    proof = check_evidence(knob["evidence"], before, after, case_mode=case_mode)
                    record["formats"][fmt] = {
                        "error": before["error"],
                        "diag_sha256": hashlib.sha256(before_diag.encode()).hexdigest(),
                        "status": status,
                        "error_parity": "pass",
                        "evidence": proof,
                    }
                else:  # budget_recovery
                    assert before.get("error") is None, (
                        f"{knob['name']} {case_id} default {fmt} failed instead of recovering: {before.get('error')!r}"
                    )
                    assert after.get("error") == "ExceededMemoryBudget", (
                        f"{knob['name']} {case_id} {alternate} {fmt} expected ExceededMemoryBudget, got {after.get('error')!r}"
                    )
                    assert after.get("diag"), f"{knob['name']} {case_id} {alternate} {fmt} missing refusal diagnostic"
                    legacy_out = folders[alternate] / f"parity.{fmt}"
                    assert_no_rows_written(legacy_out, fmt, f"{knob['name']} {case_id} {alternate} {fmt}")
                    output = folders["default"] / f"parity.{fmt}"
                    reference = output.read_bytes()
                    if fmt == "parquet":
                        arrow = pq.read_table(output)
                        other = con.execute("SELECT * FROM read_parquet(?)", [str(output)]).fetch_arrow_table()
                        pq_rows = arrow.to_pylist()
                        assert normalized(pq_rows) == normalized(other.to_pylist()), output
                        recovered_rows[fmt] = pq_rows
                    else:
                        recovered_rows[fmt] = read_json_rows(output)
                    proof = check_evidence(knob["evidence"], before, after, case_mode=case_mode)
                    record["formats"][fmt] = {
                        "sha256": hashlib.sha256(reference).hexdigest(),
                        "status": status,
                        "budget_recovery": "pass",
                        "legacy_error": after["error"],
                        "evidence": proof,
                    }
            if case_mode == "budget_recovery":
                assert normalized(recovered_rows["json"]) == normalized(recovered_rows["parquet"]), (
                    f"FORMAT DIVERGENCE ON RECOVERY: {knob['name']} {case_id}: JSON rows != Parquet rows"
                )
                oracle = case_specs.get(case_id, {}).get("oracle")
                assert oracle and oracle.get("sql"), f"{knob['name']} {case_id}: budget_recovery requires oracle.sql"
                fixture = json.loads((folders["default"] / "parity-proof.json").read_text())["fixture"]
                oracle_sql = oracle["sql"].replace("{path}", fixture)
                oracle_rows = con.execute(oracle_sql).fetch_arrow_table().to_pylist()
                assert normalized(recovered_rows["parquet"]) == normalized(oracle_rows), (
                    f"ORACLE DIVERGENCE ON RECOVERY: {knob['name']} {case_id}: recovered answer != DuckDB oracle"
                )
                record["oracle_parity"] = "pass"
            records.append(record)
            (args.out / "results.json").write_text(json.dumps(records, indent=2) + "\n")
            label = "UNVERIFIED" if status == "unverified" else "VERIFIED"
            summary_msg = {
                "answer": "JSON+Parquet bytes identical",
                "error_parity": "JSON+Parquet errors & diagnostics identical (zero output)",
                "budget_recovery": "default recovered (JSON==Parquet==oracle); disabled refused ExceededMemoryBudget",
            }[case_mode]
            print(f"{label} {knob['name']} {case_id}: {summary_msg}", flush=True)
    missing = [r["knob"] for r in records if r["status"] == "unverified"]
    counts = {"verified": len(records) - len(missing), "unverified": len(missing),
              "format_checks": len(records) * 2, "unverified_knobs": missing}
    (args.out / "summary.json").write_text(json.dumps(counts, indent=2) + "\n")
    print("PATH_PARITY_SUMMARY " + json.dumps(counts), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", type=Path, required=True)
    parser.add_argument("--duckdb", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    run(parser.parse_args())
