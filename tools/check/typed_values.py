#!/usr/bin/env python3
"""Random typed columns through random operations, judged by zpq-check.

nightly_fuzz.py only runs mixed_files and fuzz_r (fixed fixtures, no typed
grammar). This reuses zpq-check: a DOUBLE to the last bit, a sum or avg
within the checker's 4 ulps. Documented differences are not drawn
(docs/capabilities.md): float-arith (FLOAT arithmetic is DOUBLE here),
date-plus-int (a day count here, a DATE in DuckDB). --short is the landing
draw, --long the nightly one. The sixteen limit cases always run.
"""

import argparse, datetime, decimal, json, os, random, re, resource, shutil, subprocess, sys, time

D = decimal.Decimal
DOCUMENTED = ("float-arith", "date-plus-int")
# Sums and averages: FloatAggPolicy's default, not a tolerance on other doubles.
SUM_ULPS = 4
FIX = (
    ("fix-cast-18", "SELECT CAST(d18 AS DOUBLE) AS v FROM '{path}'", None),
    ("fix-cast-19", "SELECT CAST(d19 AS DOUBLE) AS v FROM '{path}'", None),
    ("fix-cast-20", "SELECT CAST(d20 AS DOUBLE) AS v FROM '{path}'", None),
    ("fix-cast-21", "SELECT CAST(d21 AS DOUBLE) AS v FROM '{path}'", None),
    ("fix-cast-22", "SELECT CAST(d22 AS DOUBLE) AS v FROM '{path}'", None),
    ("fix-cast-23", "SELECT CAST(d23 AS DOUBLE) AS v FROM '{path}'", None),
    ("fix-cast-m53", "SELECT CAST(m53 AS DOUBLE) AS v FROM '{path}'", None),
    ("fix-cast-m53p", "SELECT CAST(m53p AS DOUBLE) AS v FROM '{path}'", None),
    ("fix-epoch-ok", "SELECT epoch_ns(day_ok) AS v FROM '{path}'", None),
    ("fix-epoch-bad", "SELECT epoch_ns(day_bad) AS v FROM '{path}'", (1, "does not fit")),
    ("fix-mul-38", "SELECT CAST(0.1 AS DECIMAL(20,19)) * CAST(0.1 AS DECIMAL(19,19)) AS v FROM '{path}'", None),
    ("fix-mul-39", "SELECT CAST(0.1 AS DECIMAL(20,20)) * CAST(0.1 AS DECIMAL(19,19)) AS v FROM '{path}'", (2, "more than 38 digits")),
    ("fix-p9-p10", "SELECT p9 + p10 AS v FROM '{path}'", None),
    ("fix-p18", "SELECT p18 + 1 AS v FROM '{path}'", None),
    ("fix-p19", "SELECT p19 + 1 AS v FROM '{path}'", None),
    ("fix-wide", "SELECT count(*) AS n FROM '{path}' WHERE wide = 9007199254740992.0", None),
)


def case(ident, path, sql, refuse=None, order=None, bound=None):
    body = {"id": ident, "input": path, "timeout_s": 30,
            "cli": ["query", "--query", sql, "-o", "{out}", "-j", "1"]}
    if refuse:
        code, diag = refuse
        body["refuse"] = {"error": "exit %d" % code, "diag": diag, "exit": code}
    else:
        oracle = {"compare": "answer", "sql": sql}
        if order:
            oracle["order"] = [{"column": c} for c in order]
        if bound:
            oracle["bound"] = {"columns": list(bound), "max_ulps": SUM_ULPS}
        body["oracle"] = oracle
    return body


def fit(unscaled, prec):
    lim = 10 ** prec
    u = int(unscaled)
    if u >= lim or u <= -lim:
        u %= lim
    return u - lim if u > lim // 2 else u


def dec_at(prec, scale, unscaled):
    return D(fit(unscaled, prec)).scaleb(-scale)


def column_values(rng, n, kind, prec=None, scale=None):
    """Ordinary, tiny, near the type's ends, and near 2^53. Every 17th is NULL."""
    i64 = 1 << 63
    out = []
    for i in range(n):
        if i % 17 == 0:
            out.append(None)
            continue
        band = i % 5
        if kind == "bool":
            out.append(band % 2 == 0)
        elif kind == "str":
            out.append(("", "a", "z", "7" * 40, "n")[band])
        elif kind == "date":
            out.append((datetime.date(1970, 1, 1), datetime.date(1969, 12, 31),
                        datetime.date(2024, 6, 15), datetime.date(9999, 12, 31),
                        datetime.date(2262, 4, 11))[band])
        elif kind == "time":
            out.append(datetime.time(band, (i * 7) % 60, (i * 3) % 60))
        elif kind.startswith("ts"):
            out.append(datetime.datetime(1970 + (i % 80), 1 + band, 1 + (i % 27), band, i % 60, i % 60))
        elif kind == "f32":
            out.append((0.0, 1.0, -1.5, 16777216.0, -16777216.0)[band])
        elif kind == "f64":
            out.append((0.0, 1.25, -2.5, float(1 << 53), float((1 << 53) + 1))[band])
        elif kind == "i16":
            out.append((-32768, -1, 0, 1, 32767)[band])
        elif kind == "i32":
            out.append((-2147483648, -1, 0, 7, 2147483647)[band])
        elif kind == "i64":
            out.append((-i64, -1, 1, 1 << 53, (1 << 53) + 1 if band == 4 else i64 - 1)[band])
        elif kind == "u16":
            out.append((0, 1, 7, 32768, 65535)[band])
        elif kind == "u32":
            out.append((0, 1, 7, 1 << 31, 4294967295)[band])
        elif kind == "u64":
            out.append((0, 1, 1 << 53, (1 << 53) + 1, (1 << 64) - 1)[band])
        elif kind == "dec":
            tiny = 1 if band == 1 else 10 ** max(scale - 1, 0) + 3
            wide = (1 << 53) + (i % 7) if band == 3 else rng.randrange(1 << 54, 1 << 60)
            raw = (rng.randint(-500, 500), tiny, 10 ** prec - 1, wide, (1 << 53) + 1)[band]
            out.append(dec_at(prec, scale, raw if band != 2 else (10 ** prec - 1)))
        else:
            raise KeyError(kind)
    return out


def arrow_of(kind, prec, scale):
    import pyarrow as pa
    plain = {"bool": pa.bool_(), "str": pa.string(), "date": pa.date32(), "time": pa.time64("us"),
             "tsms": pa.timestamp("ms"), "tsus": pa.timestamp("us"), "tsns": pa.timestamp("ns"),
             "f32": pa.float32(), "f64": pa.float64(), "i16": pa.int16(), "i32": pa.int32(),
             "i64": pa.int64(), "u16": pa.uint16(), "u32": pa.uint32(), "u64": pa.uint64()}
    return pa.decimal128(prec, scale) if kind == "dec" else plain[kind]


def plan_columns(rng):
    """Random parameters, plus the two columns the known faults need."""
    cols = [
        {"name": "g", "kind": "i32"},
        {"name": "b", "kind": "bool"},
        {"name": "x", "kind": "f64"},
        {"name": "d19", "kind": "dec", "prec": 19, "scale": 19},
        {"name": "wide", "kind": "dec", "prec": 28, "scale": 6},
    ]
    pool = ["i16", "i32", "i64", "u16", "u32", "u64", "f32", "f64", "dec", "bool", "str"]
    for i in range(8):
        kind = rng.choice(pool)
        col = {"name": "c%d" % i, "kind": kind}
        if kind == "dec":
            scale = rng.randrange(0, 39)
            col["prec"] = rng.randrange(scale, 39) if scale < 38 else 38
            col["scale"] = min(scale, col["prec"])
        cols.append(col)
    return cols


def plan_temporal(rng):
    cols = [{"name": "g", "kind": "i32"}, {"name": "b", "kind": "bool"}, {"name": "s", "kind": "str"},
            {"name": "dt", "kind": "date"}, {"name": "tm", "kind": "time"}]
    for unit in ("tsms", "tsus", "tsns"):
        cols.append({"name": unit, "kind": unit})
    if rng.random() < 0.5:
        cols.append({"name": "s2", "kind": "str"})
    return cols


def fill(rng, n, cols):
    import pyarrow as pa
    data = {}
    for col in cols:
        kind, prec, scale = col["kind"], col.get("prec"), col.get("scale")
        if col["name"] == "g":
            vals = [i % 16 for i in range(n)]
        elif col["name"] == "d19":
            vals = [None if i % 17 == 0 else dec_at(19, 19, 1 if i % 2 == 0 else -1) for i in range(n)]
        else:
            vals = column_values(rng, n, kind, prec, scale)
        data[col["name"]] = pa.array(vals, type=arrow_of(kind, prec, scale))
    return pa.table(data)


def write_table(table, path, rng):
    import pyarrow.parquet as pq
    pq.write_table(table, path, row_group_size=rng.choice((64, 128, 512)),
                   use_dictionary=rng.choice((True, False)),
                   write_statistics=rng.choice((True, False)),
                   compression=rng.choice(("NONE", "SNAPPY")))


def fixed_table():
    import pyarrow as pa
    def dec(p, s, u):
        return pa.array([D(u).scaleb(-s)], type=pa.decimal128(p, s))
    cols = {}
    for s in (18, 19, 20, 21, 22, 23):
        cols["d%d" % s] = dec(s, s, 1)
    cols["m53"] = dec(35, 19, 1 << 53)
    cols["m53p"] = dec(35, 19, (1 << 53) + 1)
    cols["day_ok"] = pa.array([datetime.date(2262, 4, 11)])
    cols["day_bad"] = pa.array([datetime.date(2262, 4, 12)])
    cols["p9"] = dec(9, 0, 999999999)
    cols["p10"] = dec(10, 0, 1000000000)
    cols["p18"] = dec(18, 0, 10 ** 18 - 1)
    cols["p19"] = dec(19, 0, 10 ** 18)
    cols["wide"] = dec(16, 0, (1 << 53) + 1)
    return pa.table(cols)


def names(cols, kinds):
    return [c["name"] for c in cols if c["kind"] in kinds]


def draw(rng, cols, k):
    """k queries. The first three are the shapes a one-row limit sweep misses."""
    num = names(cols, ("i64", "f64", "dec"))
    dbl = names(cols, ("f64",))
    dec = names(cols, ("dec",))
    f32 = names(cols, ("f32",))
    out = []
    if "d19" in dec and dbl:
        x = dbl[0]
        out += [
            ("SELECT CAST(d19 AS DOUBLE) AS v FROM '{path}'", None, None),
            ("SELECT CASE WHEN b THEN wide ELSE %s END AS v FROM '{path}'" % x, None, None),
            ("SELECT coalesce(wide, %s, %s) AS v FROM '{path}'" % (x, x), None, None),
        ]
    # float-arith and date-plus-int are absent on purpose (DOCUMENTED).
    forms = (
        ("SELECT CAST({a} AS DOUBLE) AS v FROM '{{path}}'", None, None),
        ("SELECT abs({a}) AS v FROM '{{path}}'", None, None),
        ("SELECT count(*) AS n FROM '{{path}}' WHERE {a} IS NOT NULL", None, None),
        ("SELECT {a} + {b} AS v FROM '{{path}}'", None, None),
        ("SELECT count(*) AS n FROM '{{path}}' WHERE {a} > {b}", None, None),
        ("SELECT CASE WHEN b THEN {a} ELSE {c} END AS v FROM '{{path}}'", None, None),
        ("SELECT coalesce({a}, {c}, {c}) AS v FROM '{{path}}'", None, None),
        ("SELECT g, sum({c}) AS s FROM '{{path}}' GROUP BY g ORDER BY g", ("g",), ("s",)),
        ("SELECT g, avg({c}) AS s FROM '{{path}}' GROUP BY g ORDER BY g", ("g",), ("s",)),
        ("SELECT g, count(*) AS n FROM '{{path}}' GROUP BY g HAVING sum({c}) > 0 ORDER BY g", ("g",), None),
        ("SELECT DISTINCT {c} AS v FROM '{{path}}'", None, None),
        ("SELECT {c} AS v FROM '{{path}}' ORDER BY v LIMIT 8", ("v",), None),
        ("SELECT CAST({f} AS DOUBLE) AS v FROM '{{path}}'", None, None),
        ("SELECT count(*) AS n FROM '{{path}}' WHERE {f} > 0", None, None),
    )
    guard = 0
    while len(out) < k and guard < k * 8:
        guard += 1
        fmt, order, bound = rng.choice(forms)
        need = {k: v for k, v in (("a", num), ("b", num), ("c", dbl), ("f", f32)) if "{%s}" % k in fmt}
        if any(not pool for pool in need.values()):
            continue
        sql = fmt.format(**{key: rng.choice(pool) for key, pool in need.items()})
        out.append((sql, order, bound))
    return out[:k]


def draw_temporal(rng, cols, k):
    out = []
    times = names(cols, ("date", "tsms", "tsus", "tsns"))
    strs = names(cols, ("str",))
    if times:
        t = times[0]
        out.append(("SELECT min(%s) AS v FROM '{path}'" % t, None, None))
        out.append(("SELECT count(*) AS n FROM '{path}' WHERE %s IS NOT NULL" % t, None, None))
        out.append(("SELECT %s AS v FROM '{path}' ORDER BY v LIMIT 8" % t, ("v",), None))
    if strs:
        out.append(("SELECT min(%s) AS v FROM '{path}'" % strs[0], None, None))
        out.append(("SELECT DISTINCT %s AS v FROM '{path}'" % strs[0], None, None))
    if "b" in names(cols, ("bool",)):
        out.append(("SELECT count(*) AS n FROM '{path}' WHERE b", None, None))
    return out[:k]


def build(work, rng, rows, nqueries, nfiles):
    import pyarrow.parquet as pq
    cases, sqls = [], {}
    fixed = os.path.join(work, "fixed.parquet")
    pq.write_table(fixed_table(), fixed, compression="SNAPPY")
    for ident, sql, refuse in FIX:
        cases.append(case(ident, fixed, sql, refuse))
        sqls[ident] = sql.replace("{path}", fixed)
    made = 0
    for i in range(nfiles):
        path = os.path.join(work, "f%d.parquet" % i)
        if i == nfiles - 1:
            cols = plan_temporal(rng)
            queries = draw_temporal(rng, cols, max(4, nqueries // nfiles))
        else:
            cols = plan_columns(rng)
            queries = draw(rng, cols, max(6, nqueries // nfiles))
        write_table(fill(rng, rows, cols), path, rng)
        for j, (sql, order, bound) in enumerate(queries):
            ident = "q%d-%d" % (i, j)
            cases.append(case(ident, path, sql, order=order, bound=bound))
            sqls[ident] = sql.replace("{path}", path)
            made += 1
    return cases, sqls, made


def peek(zpq, duck, sql, dest):
    """One differing cell, for the report. zpq-check already judged it."""
    import pyarrow.parquet as pq
    z, d = dest + ".z.parquet", dest + ".d.parquet"
    subprocess.run([zpq, "query", "--query", sql, "-o", z, "-j", "1"],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run([duck, "-no-agent", "-c", "COPY (%s) TO '%s' (FORMAT PARQUET);" % (sql, d)],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if not (os.path.exists(z) and os.path.exists(d)):
        return "no answer file"
    zt, dt = pq.read_table(z), pq.read_table(d)
    if zt.num_rows != dt.num_rows or zt.column_names != dt.column_names:
        return "shape zpq %s rows %d / duck %s rows %d" % (
            zt.column_names, zt.num_rows, dt.column_names, dt.num_rows)
    for name in zt.column_names:
        a, b = zt.column(name).to_pylist(), dt.column(name).to_pylist()
        for i, (x, y) in enumerate(zip(a, b)):
            if x != y and not (isinstance(x, float) and isinstance(y, float) and x != x and y != y):
                return "row %d %s zpq=%r duck=%r" % (i, name, x, y)
    return "values matched on a reread"


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--short", action="store_true")
    ap.add_argument("--long", action="store_true")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--rows", type=int, default=None)
    ap.add_argument("--queries", type=int, default=None)
    ap.add_argument("--files", type=int, default=None)
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--duckdb", default=os.environ.get("ZPQ_DUCKDB", os.path.expanduser(
        "~/.cache/zpq-duckdb2/bin-2.0.1/duckdb")))
    ap.add_argument("--zpq", default=os.environ.get("ZPQ_BIN", "zpq"))
    ap.add_argument("--check", default=os.environ.get("ZPQ_CHECK", "zpq-check"))
    ap.add_argument("--python", default=sys.executable)
    args = ap.parse_args()
    for name in ("duckdb", "zpq", "check"):
        found = shutil.which(getattr(args, name))
        if not found and os.path.isfile(getattr(args, name)):
            found = getattr(args, name)
        if not found:
            ap.error("no program %s" % getattr(args, name))
        setattr(args, name, os.path.abspath(found))
    if args.long:
        rows, nqueries, nfiles = 8000, 600, 4
    else:
        rows, nqueries, nfiles = 4000, 160, 4
    if args.rows:
        rows = args.rows
    if args.queries:
        nqueries = args.queries
    if args.files:
        nfiles = args.files
    work = os.path.abspath(args.workdir or os.path.join("/tmp", "typed-values-%d" % os.getpid()))
    if os.path.isdir(work):
        shutil.rmtree(work)
    os.makedirs(work)
    rng = random.Random(args.seed)
    cases, sqls, drawn = build(work, rng, rows, nqueries, nfiles)
    path = os.path.join(work, "cases.json")
    with open(path, "w") as f:
        json.dump({"cases": cases}, f)
    with open(os.path.join(work, "sql.json"), "w") as f:
        json.dump(sqls, f)
    judge = os.path.join(work, "judge")
    os.makedirs(judge)
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    cmd = [args.check, "--cases", path, "--duckdb", args.duckdb, "--zpq", args.zpq,
           "--python", args.python, "--work", judge, "--no-cache"]
    print("seed %d" % args.seed)
    print("cases %d (%d drawn, %d fixed)" % (len(cases), drawn, len(FIX)))
    print("documented not drawn: %s" % ", ".join(DOCUMENTED))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    started = time.time()
    proc = subprocess.run(cmd, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    sys.stdout.write(proc.stdout)
    wrong, refused = [], {}
    for line in proc.stdout.splitlines():
        m = re.match(r"FAIL (\S+)\s\s(.*)$", line)
        if not m:
            continue
        ident, reason = m.group(1), m.group(2)
        if any(s in reason for s in ("rows differ", "rows, the query", "column ", "sort columns", "ulps")):
            wrong.append((ident, reason))
        else:
            refused[reason] = refused.get(reason, 0) + 1
    print("elapsed %.2fs" % (time.time() - started))
    for ident, reason in wrong:
        cell = peek(args.zpq, args.duckdb, sqls[ident], os.path.join(work, ident))
        print("WRONG %s  %s" % (ident, reason))
        print(sqls[ident])
        print(cell)
    print("wrong %d" % len(wrong))
    print("refusals %d" % sum(refused.values()))
    for msg, n in sorted(refused.items(), key=lambda kv: -kv[1]):
        print("refusal %d  %s" % (n, msg[:160]))
    return 1 if wrong or proc.returncode not in (0, 1) else (1 if wrong else 0)


if __name__ == "__main__":
    sys.exit(main() or 0)
