"""Each engine's command for a case. Every engine gets the same thread count: the timing CPUs'.

Fresh-process lanes (cold, hot) time one process from spawn through reap, setup and answer capture included. The
engine lane times queries inside one DuckDB session or one Polars process (warm-up first, then N); zpq stays a
fresh process there, since its whole start-up is a few milliseconds.
"""

import hashlib
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DUCKDB_VERSION = json.loads((ROOT / "bench/arch_duckdb.json").read_text())["version"]
POLARS_VERSION = json.loads((ROOT / "bench/arch_polars.json").read_text())["version"]
DUCKDB = Path.home() / f".cache/zpq-duckdb2/bin-{DUCKDB_VERSION}/duckdb"
POLARS = Path.home() / f".cache/zpq-polars/{POLARS_VERSION}/bin/python"
KINDS = {"zpq": "zpq", "zpq_prev": "zpq", "duckdb20": "duckdb", "polars": "polars"}


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def describe(name, path):
    """The pinned identity of an engine: its bytes and its own version string."""
    kind = KINDS[name]
    version = {"zpq": [path, "--version"], "duckdb": [path, "-no-agent", "--version"],
               "polars": [path, "-c", "import polars; print(polars.__version__)"]}[kind]
    out = {"kind": kind, "path": str(path), "sha256": sha256(path),
           "version": subprocess.check_output(version, text=True, timeout=30).strip()}
    if kind == "polars":
        if out["version"] != POLARS_VERSION:
            raise ValueError(f"Polars {POLARS_VERSION} required, got {out['version']} at {path}")
        out["polars_run_sha256"] = sha256(ROOT / "bench/polars_run.py")
    return out


def copy_sql(sql, sink, codec, level):
    options = f"FORMAT PARQUET, COMPRESSION {codec or 'snappy'}" + (f", COMPRESSION_LEVEL {level}" if level else "")
    return f"COPY ({sql}) TO '{sink}' ({options})"


def fresh(engine, spec, case, threads, answer, sink):
    """(argv, env, answer on stdout) for one fresh-process run. A Parquet answer goes to `sink`; Polars writes its
    rows to `answer` itself, since its stdout carries the timing line."""
    kind = spec["kind"]
    if kind == "zpq":
        argv = [spec["path"], *case["zpq"], "--threads", str(threads)]
        if case["output"] == "parquet":
            argv += ["-o", sink, "--codec", case["codec"]]
        return argv, {}, True
    if kind == "duckdb":
        sql = case["duckdb"]["sql"]
        if case["output"] == "parquet":
            sql = copy_sql(sql, sink, case["codec"], case["level"])
        script = f"SET threads={threads};\n{case['duckdb']['setup']}\n{sql};"
        return [spec["path"], "-no-agent", "-init", "/dev/null", "-json", "-c", script], {}, True
    req = polars_request(case, 1, [str(answer)], [str(sink)] if case["output"] == "parquet" else None)
    argv = [spec["path"], str(ROOT / "bench/polars_run.py"), json.dumps(req)]
    return argv, {"POLARS_MAX_THREADS": str(threads)}, False


def polars_request(case, runs, answers, sinks):
    return {**case["polars"], "inputs": case["inputs"], "query_id": case["query_id"], "runs": runs,
            "answers": answers, "sink": sinks, "codec": case["codec"], "level": case["level"]}


def session(engine, spec, case, threads, answers, sinks, script_path):
    """(argv, env) for one in-session run of len(answers) queries, the first a warm-up."""
    if spec["kind"] == "polars":
        req = polars_request(case, len(answers), answers, sinks)
        return [spec["path"], str(ROOT / "bench/polars_run.py"), json.dumps(req)], {"POLARS_MAX_THREADS": str(threads)}
    lines = [".mode json", f"SET threads={threads};", case["duckdb"]["setup"], ".timer on"]
    for i in range(len(answers)):
        sql = case["duckdb"]["sql"]
        if sinks:
            sql = copy_sql(sql, sinks[i], case["codec"], case["level"])
        lines += [f".print __RUN_{i}", sql + ";"]
    Path(script_path).write_text("\n".join(lines) + "\n")
    return [spec["path"], "-no-agent", "-init", "/dev/null", "-f", str(script_path)], {}


def split_session(stdout_text, answers):
    """A DuckDB session's stdout into each run's answer file; returns each run's engine time (ns)."""
    times = []
    parts = re.split(r"^__RUN_(\d+)$", stdout_text, flags=re.M)
    for i, body in zip(parts[1::2], parts[2::2]):
        timer = re.search(r"^Run Time \(s\): real ([0-9.]+)", body, re.M)
        if not timer:
            raise ValueError(f"run {i}: no timer line")
        times.append(round(float(timer[1]) * 1e9))
        Path(answers[int(i)]).write_text(body[:timer.start()].strip() or "[]")
    if len(times) != len(answers):
        raise ValueError(f"{len(times)} timed runs, want {len(answers)}")
    return times


def probe_schema(engine, spec, case, pyarrow_python, tmp_dir, cpus=None, timeout_s=120, threads=1):
    """Collect actual engine-result schema outside timed work (housekeeping CPUs) using the same query, inputs, and
    thread configuration as the timed run.

    - DuckDB: logical `DESCRIBE` schema (preserves HUGEINT instead of lossy COPY-to-Parquet DOUBLE conversion).
    - Polars: logical `collect_schema()` / `schema` via `polars_run.py` (`schema_only`).
    - zpq / zpq_prev: off-clock Parquet output (`-o`) inspected with PyArrow.

    Returns `{"ok": True, "schema": [{"name": ..., "type": ...}, ...], "source": ...}` on success, or
    `{"ok": False, "reason": ...}` when schema evidence is unavailable (distinct from an engine answer failure).
    """
    import os
    import shutil
    import tempfile

    kind = spec["kind"]
    path = spec.get("path")
    if not path or not Path(path).is_file():
        return {"ok": False, "reason": f"engine binary unavailable for {engine}: {path}"}
    preexec = (lambda: os.sched_setaffinity(0, set(cpus))) if cpus and hasattr(os, "sched_setaffinity") else None
    try:
        if kind == "duckdb":
            sql = case["duckdb"]["sql"].strip().rstrip(";")
            script = f"SET threads={threads};\n{case['duckdb']['setup']}\nDESCRIBE {sql};"
            argv = [str(path), "-no-agent", "-init", "/dev/null", "-json", "-c", script]
            done = subprocess.run(argv, capture_output=True, text=True, timeout=timeout_s, preexec_fn=preexec)
            if done.returncode != 0:
                err = (done.stderr or done.stdout or f"exit {done.returncode}").strip().splitlines()
                return {"ok": False, "reason": f"duckdb DESCRIBE failed: {(err[-1] if err else done.returncode)}"[:240]}
            rows = json.loads(done.stdout.strip() or "[]")
            schema = [{"name": r["column_name"], "type": r["column_type"]} for r in rows]
            if not schema:
                return {"ok": False, "reason": "duckdb DESCRIBE returned empty schema"}
            return {"ok": True, "schema": schema, "source": "duckdb-describe"}
        if kind == "polars":
            req = {**polars_request(case, 1, [], None), "schema_only": True}
            argv = [str(path), str(ROOT / "bench/polars_run.py"), json.dumps(req)]
            done = subprocess.run(argv, capture_output=True, text=True, timeout=timeout_s,
                                  env={**os.environ, "POLARS_MAX_THREADS": str(threads)}, preexec_fn=preexec)
            if done.returncode != 0:
                err = (done.stderr or done.stdout or f"exit {done.returncode}").strip().splitlines()
                return {"ok": False, "reason": f"polars schema_only failed: {(err[-1] if err else done.returncode)}"[:240]}
            schema = json.loads(done.stdout.strip() or "[]")
            if not schema:
                return {"ok": False, "reason": "polars schema_only returned empty schema"}
            return {"ok": True, "schema": schema, "source": "polars-schema"}
        if kind == "zpq":
            work = Path(tempfile.mkdtemp(prefix="zpq-schema-", dir=tmp_dir))
            try:
                sink = work / "schema.parquet"
                argv = [str(path), *case["zpq"], "--threads", str(threads), "-o", str(sink), "--codec", "snappy"]
                done = subprocess.run(argv, capture_output=True, text=True, timeout=timeout_s, preexec_fn=preexec)
                if done.returncode != 0 or not sink.is_file():
                    err = (done.stderr or f"exit {done.returncode}").strip().splitlines()
                    return {"ok": False, "reason": f"zpq schema write failed: {(err[-1] if err else done.returncode)}"[:240]}
                code = (
                    "import json, sys, pyarrow.parquet as pq; "
                    "s = pq.ParquetFile(sys.argv[1]).schema_arrow; "
                    "print(json.dumps([{'name': f.name, 'type': str(f.type)} for f in s]))"
                )
                read = subprocess.run([str(pyarrow_python), "-c", code, str(sink)],
                                      capture_output=True, text=True, timeout=60, preexec_fn=preexec)
                if read.returncode != 0:
                    err = (read.stderr or f"exit {read.returncode}").strip().splitlines()
                    return {"ok": False, "reason": f"pyarrow schema read failed: {(err[-1] if err else read.returncode)}"[:240]}
                schema = json.loads(read.stdout.strip() or "[]")
                if not schema:
                    return {"ok": False, "reason": "zpq parquet returned empty schema"}
                return {"ok": True, "schema": schema, "source": "zpq-parquet"}
            finally:
                shutil.rmtree(work, ignore_errors=True)
        return {"ok": False, "reason": f"unsupported schema probe kind: {kind}"}
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        return {"ok": False, "reason": f"schema probe error: {error}"[:240]}
