#!/usr/bin/env python3
"""Adversarial cases and 2,000-query random fuzzer for LEFT JOIN + WHERE rewrites.

Compares zpq (with rewrite ON and OFF) against DuckDB 2.0.1 at -j1 and -j16.
"""
import argparse
import concurrent.futures
import json
import os
import random
import subprocess
import sys
import tempfile

DUCK_DEFAULT = os.path.expanduser("~/.cache/zpq-duckdb2/bin-2.0.1/duckdb")


def make_fixtures(duck, d):
    setup = f"""
    COPY (
        SELECT * FROM (VALUES
            (1, 10, 100, 'a'), (2, 20, 200, 'b'), (3, 30, NULL, 'c'),
            (4, 40, 400, 'd'), (5, NULL, 500, 'e'), (NULL, 10, 600, 'f'),
            (NULL, NULL, NULL, NULL), (1, 20, 150, 'g'), (6, 60, 0, 'h'),
            (2, NULL, -5, 'i'), (7, 70, 700, 'j'), (8, 80, 800, 'k')
        ) AS t(k, k2, a, s)
    ) TO '{d}/left_t.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 4);

    COPY (
        SELECT * FROM (VALUES
            (1, 10, 10, 'x'), (2, 20, NULL, 'y'), (3, 30, 30, 'z'),
            (5, 50, 0, 'w'), (NULL, 10, 99, 'n'), (9, 90, 90, 'm')
        ) AS t(k, k2, b, s2)
    ) TO '{d}/right_u.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 3);
    """
    p = subprocess.run([duck, "-no-agent", "-c", setup], capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"fixture setup failed: {p.stderr}")
    # Also write a Parquet file with a REQUIRED (non-null) non-key column `b_req` for anti-join REQUIRED testing.
    py = "/mnt/fast/src/zpq-wt/lead-land070/.venv/bin/python"
    if not os.path.exists(py):
        py = sys.executable
    req_script = f"""
import pyarrow as pa, pyarrow.parquet as pq
tbl = pa.table({{
    'k': pa.array([1, 2, 3, 5, None, 9], type=pa.int32()),
    'b': pa.array([10, None, 30, 0, 99, 90], type=pa.int32()),
    'b_req': pa.array([100, 200, 300, 500, 999, 900], type=pa.int32()),
}}, schema=pa.schema([
    pa.field('k', pa.int32(), nullable=True),
    pa.field('b', pa.int32(), nullable=True),
    pa.field('b_req', pa.int32(), nullable=False),
]))
pq.write_table(tbl, '{d}/right_req.parquet', row_group_size=3)
"""
    p2 = subprocess.run([py, "-c", req_script], capture_output=True, text=True)
    if p2.returncode != 0:
        raise RuntimeError(f"right_req fixture setup failed: {p2.stderr}")
    setup2 = f"""

    COPY (
        SELECT * FROM (VALUES
            (1, 10, 10, 'x1'), (1, 20, 11, 'x2'), (2, 20, NULL, 'y1'),
            (2, 20, 22, 'y2'), (3, 30, 30, 'z1'), (NULL, 10, 99, 'n1'),
            (NULL, 10, 98, 'n2')
        ) AS t(k, k2, b, s2)
    ) TO '{d}/right_dup.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 3);

    COPY (
        SELECT CAST(1 AS INTEGER) AS k, CAST(10 AS INTEGER) AS k2,
               CAST(10 AS INTEGER) AS b, CAST('x' AS VARCHAR) AS s2
        WHERE FALSE
    ) TO '{d}/right_empty.parquet' (FORMAT PARQUET);

    COPY (
        SELECT * FROM (VALUES
            (10, 1000, 1), (20, NULL, 2), (30, 3000, 3),
            (60, 6000, 6), (NULL, 9999, 9)
        ) AS t(k2, c, c2)
    ) TO '{d}/right_c.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 2);
    """
    p = subprocess.run([duck, "-no-agent", "-c", setup2], capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"fixture setup2 failed: {p.stderr}")


def run_duck(duck, sql):
    p = subprocess.run([duck, "-no-agent", "-json", "-c", sql], capture_output=True, text=True)
    if p.returncode != 0:
        return None, p.stderr.strip()
    out = p.stdout.strip()
    if not out:
        return [], ""
    rows = json.loads(out)
    return norm_rows(rows), ""


def run_zpq(zpq, sql, jobs, env_extra=None):
    env = os.environ.copy()
    if env_extra:
        env.update(env_extra)
    p = subprocess.run([zpq, "query", "-j", str(jobs), "-q", sql], capture_output=True, text=True, env=env)
    if p.returncode != 0:
        return None, p.stderr.strip()
    rows = [json.loads(line) for line in p.stdout.splitlines() if line.strip()]
    return norm_rows(rows), ""


def norm_val(v):
    if isinstance(v, float):
        return round(v, 6)
    if isinstance(v, str) and (v.isdigit() or (v.startswith("-") and v[1:].isdigit())):
        return int(v)
    return v


def norm_rows(rows):
    out = []
    for r in rows:
        out.append(tuple((k.lower(), norm_val(v)) for k, v in sorted(r.items())))
    out.sort(key=lambda row: tuple((k, v is None, str(v)) for k, v in row))
    return out


def adversarial_cases(d):
    L = f"'{d}/left_t.parquet'"
    RU = f"'{d}/right_u.parquet'"
    RD = f"'{d}/right_dup.parquet'"
    RE = f"'{d}/right_empty.parquet'"
    RC = f"'{d}/right_c.parquet'"
    RR = f"'{d}/right_req.parquet'"
    return [
        # NULL keys on each side, null-rejecting WHERE
        ("null_keys_eq", f"SELECT count(*) AS n, sum(a.a) AS sa, sum(b.b) AS sb FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE b.b > 0"),
        ("null_keys_is_not_null", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE b.b IS NOT NULL"),
        ("null_keys_not_is_null", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE NOT (b.b IS NULL)"),
        # Duplicate keys on right
        ("dup_right_reject", f"SELECT a.k, count(*) AS n, sum(b.b) AS sb FROM {L} a LEFT JOIN {RD} b ON a.k = b.k WHERE b.b > 10 GROUP BY a.k ORDER BY a.k"),
        ("dup_right_or_both", f"SELECT count(*) AS n, sum(b.b) AS sb FROM {L} a LEFT JOIN {RD} b ON a.k = b.k WHERE b.b = 10 OR b.b = 30"),
        # Empty right side
        ("empty_right_reject", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RE} b ON a.k = b.k WHERE b.b > 0"),
        ("empty_right_no_where", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RE} b ON a.k = b.k"),
        # OR, NOT, IS DISTINCT FROM, COALESCE, CASE
        ("or_both_right", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE b.b = 10 OR b.k = 3"),
        ("or_mixed_non_reject", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE b.b = 10 OR a.a = 400"),
        ("not_gt_reject", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE NOT (b.b > 20)"),
        ("not_and_non_reject", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE NOT (a.a = 100 AND b.b = 10)"),
        ("not_is_not_null", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE NOT (b.b IS NOT NULL)"),
        ("is_distinct_from_lit", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE b.b IS DISTINCT FROM 10"),
        ("is_distinct_from_null", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE b.b IS DISTINCT FROM NULL"),
        ("is_not_distinct_null", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE b.b IS NOT DISTINCT FROM NULL"),
        ("coalesce_non_reject", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE COALESCE(b.b, 0) >= 0"),
        ("case_non_reject", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE CASE WHEN b.b IS NULL THEN 1 ELSE 0 END = 1"),
        ("between_not_between", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE 5 NOT BETWEEN 10 AND b.b"),
        # Anti-join shape (for Commit C; refused in Commit A/B or answered in B/C)
        ("left_key_is_null", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k WHERE b.k IS NULL"),
        ("left_key_is_null_on_filter", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k AND b.b > 15 WHERE b.k IS NULL"),
        ("left_key_is_null_composite", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k AND a.k2 = b.k2 WHERE b.k IS NULL"),
        ("left_req_is_null", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RR} b ON a.k = b.k WHERE b.b_req IS NULL"),
        ("left_nullable_nonkey_is_null", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RR} b ON a.k = b.k WHERE b.b IS NULL"),
        ("left_key_is_null_empty", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RE} b ON a.k = b.k WHERE b.k IS NULL"),
        ("left_key_is_null_dup", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RD} b ON a.k = b.k WHERE b.k IS NULL"),
        # USING: merged column value must stay identical after rewrite, and WHERE k > 0 must NOT flip!
        ("using_reject_b", f"SELECT k, sum(a.a) AS sa, sum(b.b) AS sb FROM {L} a LEFT JOIN {RU} b USING (k) WHERE b.b > 0 GROUP BY k ORDER BY k"),
        ("using_merged_k_where", f"SELECT k, count(*) AS n, sum(b.b) AS sb FROM {L} a LEFT JOIN {RU} b USING (k) WHERE k > 0 GROUP BY k ORDER BY k"),
        # Chains of LEFT JOINs
        ("chain_dependent_c_reject", f"SELECT count(*) AS n, sum(a.a) AS sa, sum(c.c) AS sc FROM {L} a LEFT JOIN {RU} b ON a.k = b.k LEFT JOIN {RC} c ON b.k2 = c.k2 WHERE c.c > 0"),
        ("chain_independent_c_reject", f"SELECT count(*) AS n, sum(a.a) AS sa, sum(b.b) AS sb, sum(c.c) AS sc FROM {L} a LEFT JOIN {RU} b ON a.k = b.k LEFT JOIN {RC} c ON a.k2 = c.k2 WHERE c.c > 0"),
        ("chain_independent_b_reject", f"SELECT count(*) AS n, sum(a.a) AS sa, sum(b.b) AS sb, sum(c.c) AS sc FROM {L} a LEFT JOIN {RU} b ON a.k = b.k LEFT JOIN {RC} c ON a.k2 = c.k2 WHERE b.b > 0"),
        ("chain_or_b_c", f"SELECT count(*) AS n, sum(a.a) AS sa FROM {L} a LEFT JOIN {RU} b ON a.k = b.k LEFT JOIN {RC} c ON a.k2 = c.k2 WHERE b.b > 0 OR c.c > 0"),
    ]


def gen_atom(rng, cols):
    col = rng.choice(cols)
    val = rng.choice(["-5", "0", "1", "10", "20", "30", "100", "1000"])
    kind = rng.randrange(12)
    if kind == 0:
        return f"{col} = {val}"
    if kind == 1:
        return f"{col} != {val}"
    if kind == 2:
        return f"{col} > {val}"
    if kind == 3:
        return f"{col} <= {val}"
    if kind == 4:
        return f"{col} IS NULL"
    if kind == 5:
        return f"{col} IS NOT NULL"
    if kind == 6:
        return f"{col} IS DISTINCT FROM {val}"
    if kind == 7:
        return f"{col} IS NOT DISTINCT FROM {val}"
    if kind == 8:
        return f"COALESCE({col}, 0) > {val}"
    if kind == 9:
        return f"CASE WHEN {col} IS NULL THEN 1 ELSE 0 END = {rng.choice(['0', '1'])}"
    if kind == 10:
        return f"{col} IN (0, 10, 30)"
    return f"({col} + 1) > {val}"


def gen_pred(rng, cols, depth=0):
    if depth >= 2 or rng.random() < 0.45:
        atom = gen_atom(rng, cols)
        return f"NOT ({atom})" if rng.random() < 0.25 else atom
    op = rng.choice(["AND", "OR"])
    expr = f"({gen_pred(rng, cols, depth + 1)} {op} {gen_pred(rng, cols, depth + 1)})"
    return f"NOT {expr}" if rng.random() < 0.2 else expr


def gen_queries(d, count, seed):
    rng = random.Random(seed)
    L = f"'{d}/left_t.parquet'"
    rights = [f"'{d}/right_u.parquet'", f"'{d}/right_dup.parquet'", f"'{d}/right_empty.parquet'"]
    RC = f"'{d}/right_c.parquet'"
    queries = []
    for _ in range(count):
        rb = rng.choice(rights)
        shape = rng.randrange(4)
        if shape == 0:
            frm = f"{L} a LEFT JOIN {rb} b ON a.k = b.k"
            cols = ["a.k", "a.a", "b.k", "b.b"]
            sel = rng.choice([
                "SELECT count(*) AS n, sum(a.a) AS sa, sum(b.b) AS sb",
                "SELECT a.k, count(*) AS n, sum(b.b) AS sb",
            ])
            tail = " GROUP BY a.k ORDER BY a.k" if "GROUP BY" not in sel and sel.startswith("SELECT a.k") else ""
        elif shape == 1:
            frm = f"{L} a LEFT JOIN {rb} b USING (k)"
            cols = ["k", "a.a", "b.b"]
            sel = "SELECT k, count(*) AS n, sum(a.a) AS sa, sum(b.b) AS sb"
            tail = " GROUP BY k ORDER BY k"
        elif shape == 2:
            frm = f"{L} a LEFT JOIN {rb} b ON a.k = b.k LEFT JOIN {RC} c ON b.k2 = c.k2"
            cols = ["a.a", "b.b", "c.c", "c.c2"]
            sel = "SELECT count(*) AS n, sum(a.a) AS sa, sum(b.b) AS sb, sum(c.c) AS sc"
            tail = ""
        else:
            frm = f"{L} a LEFT JOIN {rb} b ON a.k = b.k LEFT JOIN {RC} c ON a.k2 = c.k2"
            cols = ["a.a", "b.b", "c.c", "c.c2"]
            sel = "SELECT count(*) AS n, sum(a.a) AS sa, sum(b.b) AS sb, sum(c.c) AS sc"
            tail = ""
        where = gen_pred(rng, cols)
        queries.append(f"{sel} FROM {frm} WHERE {where}{tail}")
    return queries


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--zpq", required=True)
    ap.add_argument("--duckdb", default=DUCK_DEFAULT)
    ap.add_argument("--count", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=20261217)
    ap.add_argument("--disable-env", default="ZPQ_OUTER_TO_INNER=0",
                    help="Comma-separated K=V env vars to disable rewrite(s) for OFF comparison")
    ap.add_argument("--workers", type=int, default=8)
    args = ap.parse_args()

    off_env = dict(kv.split("=", 1) for kv in args.disable_env.split(",") if "=" in kv)

    with tempfile.TemporaryDirectory(prefix="zpq-left-fuzz-") as d:
        make_fixtures(args.duckdb, d)

        # 1. Explicit adversarial cases at -j1 and -j16
        adv_ok = 0
        adv_ref = 0
        adv_fail = []
        for name, sql in adversarial_cases(d):
            d_rows, d_err = run_duck(args.duckdb, sql)
            if d_rows is None:
                adv_fail.append((name, "duckdb_err", d_err, sql))
                continue
            for j in (1, 16):
                on_rows, on_err = run_zpq(args.zpq, sql, j)
                off_rows, _ = run_zpq(args.zpq, sql, j, off_env)
                if on_rows is not None:
                    adv_ok += 1
                    if on_rows != d_rows:
                        adv_fail.append((name, f"ON!=duck (-j{j})", f"got={on_rows[:3]} want={d_rows[:3]}", sql))
                    if off_rows is not None and off_rows != on_rows:
                        adv_fail.append((name, f"ON!=OFF (-j{j})", f"on={on_rows[:3]} off={off_rows[:3]}", sql))
                else:
                    adv_ref += 1
                    if off_rows is not None and off_rows != d_rows:
                        adv_fail.append((name, f"OFF!=duck (-j{j})", f"got={off_rows[:3]} want={d_rows[:3]}", sql))
        print(f"Adversarial: ok={adv_ok} refused={adv_ref} failures={len(adv_fail)}", flush=True)
        for f in adv_fail[:10]:
            print("  FAIL:", f, flush=True)

        # 2. 2,000 random queries: ON vs OFF vs DuckDB
        queries = gen_queries(d, args.count, args.seed)
        stats = {"on_ok": 0, "off_ok": 0, "on_only": 0, "both_ok": 0, "refused": 0, "duck_err": 0}
        rand_fail = []

        def check_one(idx_sql):
            idx, sql = idx_sql
            j = 1 if idx % 2 == 0 else 16
            on_rows, on_err = run_zpq(args.zpq, sql, j)
            off_rows, _ = run_zpq(args.zpq, sql, j, off_env)
            if on_rows is None and off_rows is None:
                return ("refused", None)
            d_rows, d_err = run_duck(args.duckdb, sql)
            if d_rows is None:
                return ("duck_err", None)
            if on_rows is not None and on_rows != d_rows:
                return ("fail", (idx, f"ON!=duck (-j{j})", on_rows[:2], d_rows[:2], sql))
            if off_rows is not None and off_rows != d_rows:
                return ("fail", (idx, f"OFF!=duck (-j{j})", off_rows[:2], d_rows[:2], sql))
            if on_rows is not None and off_rows is not None:
                if on_rows != off_rows:
                    return ("fail", (idx, f"ON!=OFF (-j{j})", on_rows[:2], off_rows[:2], sql))
                return ("both_ok", None)
            if on_rows is not None:
                return ("on_only", None)
            return ("off_only", (idx, f"OFF_ok_ON_refused (-j{j})", on_err, sql))

        with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as ex:
            for tag, detail in ex.map(check_one, enumerate(queries)):
                if tag == "fail" or tag == "off_only":
                    rand_fail.append(detail)
                elif tag == "both_ok":
                    stats["both_ok"] += 1
                    stats["on_ok"] += 1
                    stats["off_ok"] += 1
                elif tag == "on_only":
                    stats["on_only"] += 1
                    stats["on_ok"] += 1
                else:
                    stats[tag] = stats.get(tag, 0) + 1

        print(f"Random ({args.count}): {stats} failures={len(rand_fail)}", flush=True)
        for f in rand_fail[:10]:
            print("  FAIL:", f, flush=True)
        if adv_fail or rand_fail:
            sys.exit(1)


if __name__ == "__main__":
    main()
