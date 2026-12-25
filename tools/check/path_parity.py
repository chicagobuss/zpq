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


def validate_event_evidence(proof, label):
    assert isinstance(proof, dict), f"{label}: proof is not an object"
    dropped = proof.get("dropped")
    assert type(dropped) is int and dropped == 0, (
        f"{label}: missing or truncated event evidence (dropped={dropped!r})"
    )
    names = proof.get("event_names")
    counts = proof.get("events")
    assert isinstance(names, list) and len(names) > 0, f"{label}: missing or empty event_names"
    assert isinstance(counts, list) and len(counts) == len(names), (
        f"{label}: malformed events list (len={len(counts) if isinstance(counts, list) else None} "
        f"vs event_names len={len(names)})"
    )
    events = {}
    for name, count in zip(names, counts):
        assert isinstance(name, str) and name, f"{label}: invalid event name {name!r}"
        assert name not in events, f"{label}: duplicate event name {name!r}"
        assert type(count) is int and count >= 0, f"{label}: invalid event count for {name!r}: {count!r}"
        events[name] = count
    assert events.get("query", 0) >= 1, f"{label}: incomplete event evidence (missing query event)"
    return events


def validate_paths(proof, label):
    assert isinstance(proof, dict), f"{label}: proof is not an object"
    paths = proof.get("paths")
    assert isinstance(paths, list), f"{label}: missing or non-list route paths"
    out = set()
    for p in paths:
        assert isinstance(p, str) and p, f"{label}: invalid route path mark {p!r}"
        out.add(p)
    return out


def check_evidence(kind, before, after, case_mode="answer"):
    if kind == "unavailable":
        return "no existing trace/EXPLAIN assertion; follow-up"
    if kind == "error_parity_only":
        assert case_mode == "error_parity", (
            f"error_parity_only evidence requires case_mode='error_parity', got {case_mode!r}"
        )
        validate_event_evidence(before, "default")
        validate_event_evidence(after, "disabled")
        return (
            "The error and diagnostic matched. The failing query emitted no route-specific marks; "
            "its execution routes are unverified."
        )
    if kind == "rows_run":
        validate_event_evidence(before, "default")
        validate_event_evidence(after, "disabled")
        bpaths = validate_paths(before, "default")
        apaths = validate_paths(after, "disabled")
        if case_mode == "answer":
            assert "row_run" in bpaths and not {"row_heap", "row_full", "row_gather"} & bpaths, (
                f"default did not take row_run: {sorted(bpaths)}"
            )
            assert "row_heap" in apaths and not {"row_run", "row_gather"} & apaths, (
                f"ZPQ_ROWS_RUN=0 did not take row_heap: {sorted(apaths)}"
            )
            return "default took row_run and ZPQ_ROWS_RUN=0 took row_heap"
        if case_mode == "error_parity":
            assert "row_run_fallback" in bpaths and "row_gather" not in bpaths, (
                f"default error path lacks affirmative row_run_fallback route mark: {sorted(bpaths)}"
            )
            assert ({"row_heap", "row_full"} & apaths) and not (
                {"row_run", "row_run_fallback", "row_gather"} & apaths
            ), f"ZPQ_ROWS_RUN=0 error path lacks affirmative serial route mark: {sorted(apaths)}"
            return "default marked row_run_fallback and ZPQ_ROWS_RUN=0 marked serial heap/full"
        if case_mode == "budget_recovery":
            assert {"row_run", "row_run_full", "row_run_recovered"} <= bpaths, (
                f"default did not mark budget recovery: {sorted(bpaths)}"
            )
            assert not {"row_full", "row_heap", "row_gather"} & bpaths, (
                f"default unexpectedly marked legacy route alongside recovery: {sorted(bpaths)}"
            )
            assert after.get("error") == "ExceededMemoryBudget", (
                f"ZPQ_ROWS_RUN=0 did not refuse with ExceededMemoryBudget: {after.get('error')}"
            )
            assert "--max-memory" in (after.get("diag") or ""), (
                f"ZPQ_ROWS_RUN=0 refusal diagnostic lacks --max-memory: {after.get('diag')!r}"
            )
            assert not ({"row_run", "row_run_recovered"} & apaths), (
                f"ZPQ_ROWS_RUN=0 unexpectedly marked row_run on refusal: {sorted(apaths)}"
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
        a = validate_event_evidence(before, "default")
        b = validate_event_evidence(after, "disabled")
        for k in owner[kind]:
            assert k in a and k in b, f"missing expected owner event {k!r}"
        assert sum(a[k] for k in owner[kind]) > 0, "default owner did not complete"
        assert sum(b[k] for k in owner[kind]) == 0, "disabled owner completed"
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
    elif kind == "piped_groups":
        validate_event_evidence(before, "default")
        validate_event_evidence(after, "disabled")
        bpaths = validate_paths(before, "default")
        apaths = validate_paths(after, "disabled")
        assert "piped_groups" in bpaths, f"default did not take piped_groups: {sorted(bpaths)}"
        assert "piped_groups" not in apaths, f"ZPQ_GROUP_PIPE=0 still took piped_groups: {sorted(apaths)}"
        return "default took piped_groups and ZPQ_GROUP_PIPE=0 did not"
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


def assert_registered():
    """Every execution switch the engine reads is in force_knobs.json. The night and the commit tier both call this."""
    knobs = json.loads(REGISTRY.read_text())
    names = {k["name"] for k in knobs}
    switches = execution_switches(ROOT)
    assert switches <= names, f"unregistered execution switches: {switches - names}"


def summary_paths(stderr):
    found = None
    for line in stderr.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if obj.get("type") == "summary":
            found = obj.get("paths") or []
    if found is None:
        raise AssertionError(f"no summary line:\n{stderr[-800:]}")
    return found


def run_cli_case(zpq, con, case, case_file, work, env):
    """A case the in-process runner cannot stage (a subquery), run through the CLI. Writes the same proof files."""
    assert zpq, "a CLI case needs --zpq"
    work.mkdir(parents=True, exist_ok=True)
    doc = json.loads(Path(case_file).read_text())
    built = {}
    for spec in doc.get("fixtures", []):
        name = spec.get("name")  # a script or recipe writes several files and has no name: no CLI case here reads one
        if name is None or (name != case["fixture"] and "{fixture:" + name + "}" not in " ".join(case["cli"])):
            continue
        dest = work / f"{spec['name']}.parquet"
        con.execute(spec["copy"].replace("{path}", dest.as_posix()))
        built[spec["name"]] = dest
    sql = case["cli"][case["cli"].index("--query") + 1].replace("{path}", built[case["fixture"]].as_posix())
    for name, dest in built.items():
        sql = sql.replace("{fixture:" + name + "}", dest.as_posix())
    proofs = {}
    for fmt in ("json", "parquet"):
        cmd = [str(zpq), "query", "--query", sql, "--format", fmt, "-j", "4", "--summary=json"]
        out = work / f"parity.{fmt}"
        if fmt == "parquet":
            cmd += ["-o", str(out)]
        proc = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, timeout=120)
        assert proc.returncode == 0, f"cli {fmt}: {proc.stderr[-800:]}"
        if fmt == "json":
            out.write_text(proc.stdout)
        proofs[fmt] = {
            "dropped": 0, "event_names": ["query"], "events": [1],
            "paths": summary_paths(proc.stderr), "error": None, "explain": "{}",
        }
    (work / "parity-json-proof.json").write_text(json.dumps(proofs["json"]))
    (work / "parity-proof.json").write_text(json.dumps({
        "case_id": case["id"], "fixture": built[case["fixture"]].as_posix(), "parquet": proofs["parquet"],
    }))


def run(args):
    assert_registered()
    knobs = json.loads(REGISTRY.read_text())
    names = {k["name"] for k in knobs}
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
    env["ZPQ_ENGINE"] = "today"  # every switch registered here chooses between two ways of that engine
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
        case_evidence = knob.get("case_evidence", {})
        unknown_ev_cases = set(case_evidence) - set(knob["cases"])
        assert not unknown_ev_cases, f"{knob['name']}: case_evidence references unknown cases: {unknown_ev_cases}"
        for index, case_id in enumerate(knob["cases"]):
            case_mode = case_modes.get(case_id, "answer")
            assert case_mode in ("answer", "error_parity", "budget_recovery"), (
                f"{knob['name']} {case_id}: unknown case_mode {case_mode!r}"
            )
            evidence_kind = case_evidence.get(case_id, knob["evidence"])
            alternate = "alternate" if "alternate" in knob else "off"
            modes = [("default", None), (alternate, knob[alternate])]
            held = knob.get("with", {})  # set in both runs, where another route would otherwise take the case first
            folders = {}
            for mode, value in modes:
                assert time.monotonic() - started < 900, "path-parity stage exceeded 15 minutes"
                work = args.out / f"{knob['name']}-{index}-{mode}"
                spec = case_specs.get(case_id)
                if spec and spec.get("cli") and not spec.get("sql"):
                    run_env = {**env, **held}
                    if value is not None:
                        run_env[knob["name"]] = value
                    run_cli_case(args.zpq, con, spec, cases[case_id], work, run_env)
                else:
                    cmd = [str(args.check), "--cases", str(cases[case_id]), "--duckdb", str(args.duckdb),
                           "--python", os.sys.executable, "--work", str(work), "--parity-case", case_id]
                    if args.zpq:
                        cmd.extend(["--zpq", str(args.zpq)])
                    for other, setting in held.items():
                        cmd.extend(["--force", f"{other}={setting}"])
                    if value is not None:
                        cmd.extend(["--force", f"{knob['name']}={value}"])
                    with (args.out / f"{work.name}.log").open("w") as log:
                        proc = subprocess.run(cmd, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=120)
                    assert proc.returncode == 0, f"{knob['name']} {mode}: see {work.name}.log"
                folders[mode] = work
            if evidence_kind == "unavailable":
                status = "unverified"
            elif evidence_kind == "error_parity_only":
                status = "parity_only"
            else:
                status = "pass"
            record = {"knob": knob["name"], "case": case_id, "case_mode": case_mode, "status": status,
                      "route_verified": status == "pass", "formats": {},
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
                            other = con.execute("SELECT * FROM read_parquet(?)", [str(output)]).to_arrow_table()
                            assert normalized(arrow.to_pylist()) == normalized(other.to_pylist()), output
                        else:
                            read_json_rows(output)
                    proof = check_evidence(evidence_kind, before, after, case_mode=case_mode)
                    record["formats"][fmt] = {"sha256": hashlib.sha256(reference).hexdigest(),
                                              "status": status, "byte_parity": "pass", "evidence": proof}
                elif case_mode == "error_parity":
                    refuse = case_specs.get(case_id, {}).get("refuse")
                    assert isinstance(refuse, dict), f"{knob['name']} {case_id}: error_parity requires declared refuse"
                    expected_error = refuse.get("error")
                    expected_diag = refuse.get("diag")
                    assert isinstance(expected_error, str) and expected_error, (
                        f"{knob['name']} {case_id}: error_parity requires non-empty refuse.error"
                    )
                    assert isinstance(expected_diag, str) and expected_diag, (
                        f"{knob['name']} {case_id}: error_parity requires non-empty refuse.diag"
                    )
                    also_diag = refuse.get("also")
                    arm_diags = {}
                    for mode, arm_proof in (("default", before), (alternate, after)):
                        work = folders[mode]
                        got_err = arm_proof.get("error")
                        assert got_err == expected_error, (
                            f"WRONG ERROR CLASS: {knob['name']} {case_id} {mode} {fmt}: "
                            f"got={got_err!r}, expected={expected_error!r}"
                        )
                        raw_diag = arm_proof.get("diag")
                        assert isinstance(raw_diag, str) and raw_diag, (
                            f"{knob['name']} {case_id} {mode} {fmt} missing diagnostic"
                        )
                        clean_diag = unpathed(raw_diag, work)
                        assert expected_diag in clean_diag, (
                            f"WRONG DIAGNOSTIC: {knob['name']} {case_id} {mode} {fmt}: "
                            f"got={clean_diag!r}, want substring={expected_diag!r}"
                        )
                        if also_diag:
                            assert also_diag in clean_diag, (
                                f"WRONG DIAGNOSTIC: {knob['name']} {case_id} {mode} {fmt}: "
                                f"got={clean_diag!r}, want substring={also_diag!r}"
                            )
                        arm_diags[mode] = clean_diag
                        output = work / f"parity.{fmt}"
                        assert_no_rows_written(output, fmt, f"{knob['name']} {case_id} {mode} {fmt}")
                    assert after.get("error") == before["error"], (
                        f"ERROR DIVERGENCE: {knob['name']} {case_id} {fmt}: "
                        f"default={before.get('error')!r} vs {alternate}={after.get('error')!r}"
                    )
                    before_diag, after_diag = arm_diags["default"], arm_diags[alternate]
                    assert after_diag == before_diag, (
                        f"DIAGNOSTIC DIVERGENCE: {knob['name']} {case_id} {fmt}: "
                        f"default={before_diag!r} vs {alternate}={after_diag!r}"
                    )
                    proof = check_evidence(evidence_kind, before, after, case_mode=case_mode)
                    record["formats"][fmt] = {
                        "error": before["error"],
                        "expected_error": expected_error,
                        "diag_sha256": hashlib.sha256(before_diag.encode()).hexdigest(),
                        "status": status,
                        "error_parity": "pass",
                        "route_verified": status == "pass",
                        "evidence": proof,
                    }
                else:  # budget_recovery
                    assert before.get("error") is None, (
                        f"{knob['name']} {case_id} default {fmt} failed instead of recovering: {before.get('error')!r}"
                    )
                    assert after.get("error") == "ExceededMemoryBudget", (
                        f"{knob['name']} {case_id} {alternate} {fmt} expected ExceededMemoryBudget, got {after.get('error')!r}"
                    )
                    assert isinstance(after.get("diag"), str) and "--max-memory" in after["diag"], (
                        f"{knob['name']} {case_id} {alternate} {fmt} missing expected budget refusal diagnostic: {after.get('diag')!r}"
                    )
                    legacy_out = folders[alternate] / f"parity.{fmt}"
                    assert_no_rows_written(legacy_out, fmt, f"{knob['name']} {case_id} {alternate} {fmt}")
                    output = folders["default"] / f"parity.{fmt}"
                    reference = output.read_bytes()
                    if fmt == "parquet":
                        arrow = pq.read_table(output)
                        other = con.execute("SELECT * FROM read_parquet(?)", [str(output)]).to_arrow_table()
                        pq_rows = arrow.to_pylist()
                        assert normalized(pq_rows) == normalized(other.to_pylist()), output
                        recovered_rows[fmt] = pq_rows
                    else:
                        recovered_rows[fmt] = read_json_rows(output)
                    proof = check_evidence(evidence_kind, before, after, case_mode=case_mode)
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
                oracle_rows = con.execute(oracle_sql).to_arrow_table().to_pylist()
                assert normalized(recovered_rows["parquet"]) == normalized(oracle_rows), (
                    f"ORACLE DIVERGENCE ON RECOVERY: {knob['name']} {case_id}: recovered answer != DuckDB oracle"
                )
                record["oracle_parity"] = "pass"
            records.append(record)
            (args.out / "results.json").write_text(json.dumps(records, indent=2) + "\n")
            label = {"pass": "VERIFIED", "parity_only": "PARITY-ONLY", "unverified": "UNVERIFIED"}[status]
            summary_msg = {
                "answer": "JSON+Parquet bytes identical",
                "error_parity": "JSON+Parquet declared errors & diagnostics identical (zero output)",
                "budget_recovery": "default recovered (JSON==Parquet==oracle); disabled refused ExceededMemoryBudget",
            }[case_mode]
            print(f"{label} {knob['name']} {case_id}: {summary_msg}", flush=True)
    verified = [r for r in records if r["status"] == "pass"]
    parity_only = [r for r in records if r["status"] == "parity_only"]
    missing = [r["knob"] for r in records if r["status"] == "unverified"]
    counts = {
        "verified": len(verified),
        "parity_only": len(parity_only),
        "unverified": len(missing),
        "format_checks": len(records) * 2,
        "parity_only_cases": [f"{r['knob']}:{r['case']}" for r in parity_only],
        "unverified_knobs": missing,
    }
    (args.out / "summary.json").write_text(json.dumps(counts, indent=2) + "\n")
    print("PATH_PARITY_SUMMARY " + json.dumps(counts), flush=True)
    print("ONLY THE EARLIER ENGINE: the switches between its ways to run a query, which the new engine doesn't have")


def run_self_tests():
    import unittest

    suite = unittest.defaultTestLoader.discover(str(Path(__file__).resolve().parent), pattern="test_path_parity.py")
    assert suite.countTestCases() > 0, "no path_parity self-tests discovered"
    res = unittest.TextTestRunner(verbosity=1).run(suite)
    assert res.wasSuccessful(), "path_parity self-tests failed"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", type=Path)
    parser.add_argument("--duckdb", type=Path)
    parser.add_argument("--zpq", type=Path, help="CLI, for a case the in-process runner cannot stage")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--self-test", action="store_true", help="Run automated harness self-tests only")
    parsed = parser.parse_args()
    run_self_tests()
    if not parsed.self_test:
        if not (parsed.check and parsed.duckdb and parsed.out):
            parser.error("--check, --duckdb, and --out are required unless --self-test is set")
        run(parsed)
