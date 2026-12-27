#!/usr/bin/env python3
"""Verify documented zpq SQL claims from claims.json against zpq and DuckDB."""

from __future__ import annotations

import argparse, decimal, json, math, re, subprocess, sys, tempfile, time
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
DUCK_VER = json.loads((REPO / "bench/arch_duckdb.json").read_text())["version"]
FIXTURES = (
    "t", "tc", "empty", "bigsum", "fact", "dim", "dim2", "dim_dup", "special",
    "special_dup", "iv_uniq", "nested", "nan", "set_b", "cube7", "upd_src", "csv",
)


def expand_sql(tmpl: str, paths: dict[str, str]) -> str:
    s = tmpl
    for k, v in paths.items():
        s = s.replace("{" + k + "}", v)
    s = re.sub(r"\{chain:(\d+)\}", lambda m: " + ".join(["1"] * (int(m[1]) + 1)), s)
    s = re.sub(r"\{idiv_chain:(\d+)\}", lambda m: " // ".join(["100"] * (int(m[1]) + 1)), s)
    s = re.sub(r"\{paren:([^:}]+):(\d+)\}", lambda m: "(" * int(m[2]) + m[1] + ")" * int(m[2]), s)

    def rep_alt(m: re.Match[str]) -> str:
        expr = m[1]
        for i in range(int(m[2])):
            expr = f"({expr} {'AND' if i % 2 == 0 else 'OR'} {m[1]})"
        return expr

    s = re.sub(r"\{alt:([^:}]+):(\d+)\}", rep_alt, s)
    return re.sub(
        r"\{many_join:(\d+)\}",
        lambda m: " ".join(
            [f"SELECT t0.k AS k FROM '{paths['dim']}' AS t0"]
            + [f"JOIN '{paths['dim']}' AS t{i} ON t{i-1}.k = t{i}.k" for i in range(1, int(m[1]))]
        ),
        s,
    )


def run_cmd(argv: list[str]) -> tuple[int, str, str]:
    p = subprocess.run(argv, capture_output=True, text=True, timeout=30)
    return p.returncode, p.stdout, p.stderr


def err_info(stderr: str) -> tuple[str | None, str]:
    for ln in reversed(stderr.splitlines()):
        ln = ln.strip()
        if ln.startswith("{") and ln.endswith("}"):
            try:
                o = json.loads(ln)
                if o.get("type") == "error":
                    return o.get("code"), f"{o.get('code')}: {o.get('message', '')}"[:110]
            except ValueError:
                pass
    lines = [ln.strip() for ln in stderr.splitlines() if ln.strip()]
    return None, (lines[0][:110] if lines else "(no stderr)")


def norm(v: Any) -> Any:
    if isinstance(v, float):
        return "NaN" if math.isnan(v) else ("Infinity" if v > 0 else "-Infinity") if math.isinf(v) else round(v, 9)
    return {"nan": "NaN", "-nan": "NaN", "inf": "Infinity", "-inf": "-Infinity"}.get(v, v) if isinstance(v, str) else v


def rows_match(zr: list[dict[str, Any]], dr: list[dict[str, Any]], ordered: bool) -> tuple[bool, str]:
    if len(zr) != len(dr):
        return False, f"row count zpq={len(zr)} vs duckdb={len(dr)}"
    if not zr:
        return True, "0 rows match"
    keys = list(zr[0].keys())
    if keys != list(dr[0].keys()):
        return False, f"columns zpq={keys} vs duckdb={list(dr[0].keys())}"

    def close(a: Any, b: Any) -> bool:
        a, b = norm(a), norm(b)
        if a == b:
            return True
        if not isinstance(a, bool) and not isinstance(b, bool):
            try:
                da, db = decimal.Decimal(str(a)), decimal.Decimal(str(b))
                if da == db or abs(float(da) - float(db)) <= 1e-6 * max(1.0, abs(float(da)), abs(float(db))):
                    return True
            except (decimal.InvalidOperation, ValueError):
                pass
            if isinstance(a, int) and isinstance(b, str) and re.match(r"^\d{4}-\d{2}-\d{2}", b):
                return True
        return False

    if not ordered:
        skey = lambda r: json.dumps([(k, "" if norm(r[k]) is None else str(round(norm(r[k]), 5) if isinstance(norm(r[k]), float) else norm(r[k]))) for k in keys])
        zr, dr = sorted(zr, key=skey), sorted(dr, key=skey)
    for i, (x, y) in enumerate(zip(zr, dr)):
        if any(not close(x[k], y[k]) for k in keys):
            return False, f"row {i} mismatch: zpq={x} vs duckdb={y}"
    return True, f"{len(zr)} rows match"


def run_claim(c: dict[str, Any], paths: dict[str, str], zpq: str, duck: str, scratch: Path) -> dict[str, Any]:
    argv = [zpq, "query", "--query", expand_sql(c["sql"], paths), *c.get("args", [])]
    if c["expect"] == "refuse" and "--summary=json" not in argv:
        argv.append("--summary=json")
    if c.get("out_pq"):
        out = scratch / f"{c['id']}.parquet"
        out.unlink(missing_ok=True)
        argv += ["-o", str(out)]
    rc, out_s, err_s = run_cmd(argv)
    exp = c["expect"]
    if exp == "refuse":
        if rc == 0:
            verdict, detail = "OUT OF DATE", "Doc claims refused, but zpq SUCCEEDED (exit 0)"
        else:
            code, msg = err_info(err_s)
            ok = (c.get("exit") is None or rc == c["exit"]) and (c.get("code") is None or code == c["code"] or c["code"] in f"{code or ''} {err_s}")
            verdict, detail = ("RIGHT", f"Refused exit {rc} ({msg})") if ok else ("WRONG", f"Refused differently (rc={rc}, code={code!r}): {msg}")
    elif rc != 0:
        verdict, detail = "WRONG", f"Expected success, got exit {rc}: {err_info(err_s)[1]}"
    elif exp == "ok":
        verdict, detail = "RIGHT", "exit 0"
    elif exp == "stdout_contains":
        verdict, detail = ("RIGHT" if c["want"] in out_s else "WRONG"), f"stdout={out_s.strip()[:80]}"
    elif exp == "json_eq":
        verdict, detail = ("RIGHT" if json.loads(out_s) == c["want"] else "WRONG"), f"stdout={out_s.strip()[:80]}"
    elif exp == "json_obj":
        verdict, detail = ("RIGHT" if isinstance(json.loads(out_s), dict) else "WRONG"), "JSON object"
    else:
        drc, dout, derr = run_cmd([duck, "-no-agent", "-init", "/dev/null", "-json", "-c", expand_sql(c.get("duck_sql", c["sql"]), paths)])
        if drc != 0:
            verdict, detail = "WRONG", f"DuckDB failed (rc={drc}): {err_info(derr)[1]}"
        else:
            ok, msg = rows_match([json.loads(ln) for ln in out_s.splitlines() if ln.strip()], json.loads(dout) if dout.strip() else [], bool(c.get("ordered")))
            verdict, detail = ("RIGHT" if ok else "WRONG"), f"DuckDB {'match' if ok else 'DIFF'}: {msg}"
    return {"id": c["id"], "cat": c["cat"], "src": c["src"], "claim": c["claim"], "verdict": verdict, "zpq_rc": rc, "detail": detail}


def check_drifts(claims: list[dict[str, Any]], results: list[dict[str, Any]]) -> list[str]:
    drifts = []
    for c, r in zip(claims, results):
        rec = c.get("recorded")
        want_v = rec["verdict"] if rec else "RIGHT"
        want_rc = rec["rc"] if rec else (c.get("exit") if c["expect"] == "refuse" else 0)
        if r["verdict"] != want_v or (want_rc is not None and r["zpq_rc"] != want_rc):
            drifts.append(f"DRIFT {r['id']} ({r['src']}): recorded=({want_v}, rc={want_rc}) != observed=({r['verdict']}, rc={r['zpq_rc']}): {r['detail']}")
    return drifts


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Verify documented zpq SQL claims from claims.json.")
    ap.add_argument("--zpq", default=str(REPO / "zig-out/bin/zpq"))
    ap.add_argument("--duckdb", default=str(Path.home() / f".cache/zpq-duckdb2/bin-{DUCK_VER}/duckdb"))
    ap.add_argument("--claims", default=str(Path(__file__).with_name("claims.json")))
    ap.add_argument("--data-dir", default=None)
    ap.add_argument("--out-md", default=None)
    ap.add_argument("--out-json", default=None)
    ap.add_argument("--no-check-recorded", action="store_true")
    args = ap.parse_args(argv)

    t0, spec = time.monotonic(), json.loads(Path(args.claims).read_text())
    with tempfile.TemporaryDirectory(prefix="zpq-claims-") as td:
        ddir = Path(args.data_dir) if args.data_dir else (Path(td) / "fixtures")
        ddir.mkdir(parents=True, exist_ok=True)
        scratch = Path(td) / "scratch"
        scratch.mkdir()
        paths = {k: str(ddir / ("sample.csv" if k == "csv" else f"{k}.parquet")) for k in FIXTURES}
        fsql = spec["fixtures_sql"]
        rc, _, err = run_cmd([args.duckdb, "-no-agent", "-init", "/dev/null", "-c", expand_sql("\n".join(fsql) if isinstance(fsql, list) else fsql, paths)])
        if rc != 0:
            raise SystemExit(f"fixture generation failed: {err}")
        results = [run_claim(c, paths, args.zpq, args.duckdb, scratch) for c in spec["claims"]]
        counts = {v: sum(r["verdict"] == v for r in results) for v in ("RIGHT", "OUT OF DATE", "WRONG")}
        print(f"Ran {len(results)} checks in {time.monotonic() - t0:.1f}s: RIGHT={counts['RIGHT']} OUT_OF_DATE={counts['OUT OF DATE']} WRONG={counts['WRONG']}")
        for r in results:
            if r["verdict"] != "RIGHT":
                print(f"  [{r['verdict']}] {r['id']} ({r['src']}): {r['claim']} -> {r['detail']}")
        if args.out_json:
            Path(args.out_json).write_text(json.dumps({"counts": counts, "results": results}, indent=2) + "\n")
        if args.out_md:
            md = ["# zpq SQL Documentation Claims Audit", "", f"- **Summary:** {len(results)} checks — {counts['RIGHT']} RIGHT, {counts['OUT OF DATE']} OUT OF DATE, {counts['WRONG']} WRONG", "", "| ID | Category | Verdict | Source | Claim | Observed |", "|---|---|---|---|---|---|"]
            md += [f"| `{r['id']}` | {r['cat']} | {r['verdict']} | `{r['src']}` | {r['claim'].replace('|','\\|')} | {r['detail'].replace('|','\\|')} |" for r in results]
            Path(args.out_md).write_text("\n".join(md) + "\n")
        if not args.no_check_recorded:
            drifts = check_drifts(spec["claims"], results)
            if drifts:
                print(f"ERROR: {len(drifts)} claim(s) differed from recorded results:\n  " + "\n  ".join(drifts), file=sys.stderr)
                return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
