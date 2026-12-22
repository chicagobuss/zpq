#!/usr/bin/env python3
"""Draw files and grouped queries for the scan that numbers its keys before it reads, and judge them with DuckDB.

One or two integer keys, count(*) and SUMs, with and without a filter, no ORDER BY: groups come back in the order
they first appear in the file. `--explain` says which points take that scan, and each of those must then take it.
A draw where few do has tested something else, and fails as a broken check. A missing --seed is today's date.
"""

import argparse, concurrent.futures, json, os, random, re, resource, shutil, subprocess, sys, time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

import draw_report

ROUTE = "numbered_tiles"
JOBS = (1, 3, 16)
KEYS = ("a", "b", "c")
# Name, Arrow type and the largest magnitude its integers may have. The last DECIMAL is stored in bytes.
VALUES = {"v32": (pa.int32(), 2**31), "v64": (pa.int64(), 2**63), "u64": (pa.int64(), 2**63),
          "d9": (pa.decimal128(9, 2), 10**9), "d18": (pa.decimal128(18, 4), 10**18), "d30": (pa.decimal128(30, 6), 2**63)}


def nulls(rng, r, rows):
    """Which rows are NULL: none, some, nearly all, whole stretches, or every row."""
    kind = rng.choice(["none", "none", "some", "most", "stretches", "all"])
    if kind == "none":
        return None
    if kind == "all":
        return np.ones(rows, bool)
    if kind == "stretches":
        return (np.arange(rows) // rng.choice([100, 5000, 40000])) % 2 == 1
    return r.random(rows) < (0.1 if kind == "some" else 0.95)


def spread(rng, r, pool, rows):
    """The pool's values over the rows: at random, sorted, in runs, or nearly all the same one."""
    at = r.integers(0, len(pool), rows)
    kind = rng.choice(["random", "random", "sorted", "runs", "one"])
    if kind == "sorted":
        at.sort()
    elif kind == "runs":
        at = (np.arange(rows) // rng.choice([10, 300, 9000])) % len(pool)
    elif kind == "one":
        at = np.where(r.random(rows) < 0.95, 0, at)
    return pool[at]


def pool(rng, r, limit, size):
    """`size` integers below `limit` in magnitude, the ends of the type among them half of the time."""
    top = limit - 1 if rng.random() < 0.3 else min(limit - 1, rng.choice([10, 10**6, 2**40]))
    out = r.integers(-top, top, size, dtype=np.int64, endpoint=True)
    if rng.random() < 0.5:
        ends = np.array([0, -1, top, -top], np.int64)[:size]
        out[:len(ends)] = ends
    return out


def arrow(kind, ints, null):
    if not pa.types.is_decimal(kind):
        return pa.array(ints.astype(str(kind)), mask=null)
    wide = np.empty((len(ints), 2), np.int64)  # 128 bits, low half first
    wide[:, 0], wide[:, 1] = ints, ints >> 63
    valid = None if null is None else pa.py_buffer(np.packbits(~null, bitorder="little"))
    return pa.Array.from_buffers(kind, len(ints), [valid, pa.py_buffer(wide)])


def write_file(path, rng):
    r = np.random.default_rng(rng.getrandbits(63))
    rows = rng.choice([rng.randint(1, 60), *(rng.randint(1000, 20000) for _ in range(3)),
                       *(rng.randint(50000, 200000) for _ in range(4))])
    cols = {"rid": pa.array(np.arange(rows)), "w": pa.array(spread(rng, r, np.arange(100), rows))}
    pools = {}
    for name in KEYS:
        kind = rng.choice([pa.int32(), pa.int64(), pa.int64()])
        pools[name] = pool(rng, r, 2**31 if kind == pa.int32() else 2**63, rng.choice([1, 2, 7, 7, 63, 63, 500, 4000]))
        cols[name] = arrow(kind, spread(rng, r, pools[name], rows), nulls(rng, r, rows))
    for name, (kind, limit) in VALUES.items():
        pools[name] = pool(rng, r, limit, rng.choice([5, 900, max(rows, 5)]))
        cols[name] = arrow(kind, spread(rng, r, pools[name], rows), nulls(rng, r, rows))
    coded = ["w", *KEYS, *(name for name in VALUES if rng.random() < 0.5)]
    # Every worker has a table of all keys, which pays only if the row groups' dictionaries repeat them often enough.
    groups = rng.choice([1, 3, 8, 24, 24, 60, 60])
    pq.write_table(pa.table(cols), path, row_group_size=max(1, rows // groups), use_dictionary=coded,
                   data_page_size=rng.choice([600, 8192, 1 << 20]), compression=rng.choice(["snappy", "none", "zstd"]),
                   # A small limit makes a column leave its dictionary partway through a chunk.
                   dictionary_pagesize_limit=1 << 20 if rng.random() < 0.9 else 2048,
                   data_page_version=rng.choice(["1.0", "2.0"]), write_statistics=rng.random() < 0.8,
                   write_page_index=rng.random() < 0.5, store_decimal_as_integer=True)
    return rows, pools


def draw_filter(rng, rows, pools):
    def leaf():
        kind = rng.choice(["w", "w", "w", "rows", "key", "value", "null"])
        if kind == "w":
            return "w %s %d" % (rng.choice([">=", ">=", "<", "=", "<>"]), rng.choice([0, 1, 5, 50, 95, 99, 100]))
        if kind == "rows":
            first = rng.randrange(rows)
            return "rid >= %d AND rid < %d" % (first, first + rng.randint(1, rows))
        if kind == "null":
            return "%s IS %sNULL" % (rng.choice([*KEYS, *VALUES]), rng.choice(["", "NOT "]))
        name = rng.choice(KEYS if kind == "key" else ("v32", "v64"))
        return "%s %s %d" % (name, rng.choice(["=", "<>", ">", "<="]), rng.choice(pools[name].tolist()))
    if rng.random() < 0.3:
        return ""
    parts = [leaf() for _ in range(rng.choice([1, 1, 1, 2, 3]))]
    return " WHERE " + rng.choice([" AND ", " OR "]).join("(%s)" % p for p in parts)


def draw_query(rng, path, rows, pools):
    """The query, its filter, and whether every SUM of it is sure to fit 64 bits."""
    keys = rng.sample(KEYS, rng.choice([1, 1, 1, 1, 2, 2, 2, 2, 3]))
    ints = [name for name, (kind, _) in VALUES.items() if not pa.types.is_decimal(kind)]
    of = [rng.choice([*VALUES] if rng.random() < 0.1 else ints) if rng.random() < 0.7 else None
          for _ in range(rng.randint(1, 5))]
    items = keys + ["%s AS x%d" % ("sum(%s)" % name if name else "count(*)", i) for i, name in enumerate(of)]
    if rng.random() < 0.3:
        rng.shuffle(items)
    where = draw_filter(rng, rows, pools)
    fits = all(rows * max(abs(v) for v in pools[name].tolist()) < 2**63 for name in of if name in ints)
    return "SELECT %s FROM '%s'%s GROUP BY %s" % (", ".join(items), path, where, ", ".join(keys)), where, fits


def strategy(zpq, sql, jobs):
    env = {**{k: v for k, v in os.environ.items() if not k.startswith("ZPQ_")}, "ZPQ_IO_PROFILE": "mmap"}
    p = subprocess.run([zpq, "query", "--query", sql, "-j", str(jobs), "--explain"], stdout=subprocess.PIPE,
                       stderr=subprocess.DEVNULL, env=env, timeout=60)
    return json.loads(p.stdout).get("strategy") if p.returncode == 0 else None


def build(work, seed, files, queries, zpq, duckdb):
    rng = random.Random(seed)
    cases, counts = [], []
    for f in range(files):
        path = os.path.join(work, "f%d.parquet" % f)
        rows, pools = write_file(path, rng)
        for q in range(queries):
            sql, where, fits = draw_query(rng, path, rows, pools)
            # A Parquet file has no column for a wider integer than 64 bits; text does.
            to = ["-o", "{out}"] if fits and rng.random() < 0.6 else ["--format", "jsonl"]
            cases.append({"id": "numbered-%d-%d" % (f, q), "input": path, "force": {"ZPQ_IO_PROFILE": "mmap"},
                          "cli": ["query", "--query", sql, "--summary=json", *to],
                          "oracle": {"compare": "ordered", "sql": sql + " ORDER BY min(rid)"}})
            counts.append("SELECT %d AS i, count(*) AS n FROM '%s'%s" % (len(counts), path, where))
    out = subprocess.run([duckdb, "-json", "-c", " UNION ALL ".join(counts)], stdout=subprocess.PIPE, check=True)
    kept = {row["i"]: row["n"] for row in json.loads(out.stdout)}
    with concurrent.futures.ThreadPoolExecutor(4) as ex:
        said = list(ex.map(lambda c: [strategy(zpq, c["cli"][2], j) for j in JOBS], cases))
    taken = 0
    for i, (case, plans) in enumerate(zip(cases, said)):
        # Where no row is left, no worker folds anything, and the run names no route.
        case["axes"] = [{"jobs": j, "took": [ROUTE]} if plan == ROUTE and kept[i] else {"jobs": j}
                        for j, plan in zip(JOBS, plans)]
        taken += sum("took" in point for point in case["axes"])
        if ROUTE not in plans:
            case["oracle"]["avoided"] = [ROUTE]
    return cases, taken


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--long", action="store_true")
    ap.add_argument("--seed", type=int, default=int(time.strftime("%Y%m%d")))
    ap.add_argument("--queries", type=int, default=None, help="judge about this many queries")
    ap.add_argument("--workdir", default="/tmp/numbered-groups-%d" % os.getpid())
    ap.add_argument("--duckdb", default=os.environ.get("ZPQ_DUCKDB", "duckdb"))
    ap.add_argument("--zpq", default=os.environ.get("ZPQ_BIN", "zpq"))
    ap.add_argument("--check", default=os.environ.get("ZPQ_CHECK", "zpq-check"))
    args = ap.parse_args()
    for name in ("duckdb", "zpq", "check"):  # zpq-check takes paths; a bare name is looked up on PATH
        found = shutil.which(getattr(args, name))
        if not found:
            ap.error("--%s: no program %s" % (name, getattr(args, name)))
        setattr(args, name, os.path.abspath(found))
    work = os.path.abspath(args.workdir)
    path = os.path.join(work, "cases.json")
    if os.path.isdir(work):
        if os.listdir(work) and not os.path.exists(path):
            ap.error("--workdir %s holds something else" % work)
        shutil.rmtree(work)
    os.makedirs(os.path.join(work, "judge"))
    open(path, "w").close()
    files = 24 if args.long else 6
    each = 20 if args.queries is None else max(1, args.queries // files)
    cases, taken = build(work, args.seed, files, each, args.zpq, args.duckdb)
    with open(path, "w") as f:
        json.dump({"cases": cases}, f)
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    proc = subprocess.run([args.check, "--cases", path, "--duckdb", args.duckdb, "--zpq", args.zpq, "--python",
                           sys.executable, "--work", os.path.join(work, "judge"), "--no-cache"], cwd=root,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    sys.stdout.write(proc.stdout)
    failed = re.findall(r"^FAIL (\S+)  (.*)$", proc.stdout, re.M)
    match = re.search(r"check: (\d+)/(\d+) checks match", proc.stdout)
    judged, points = int(match.group(2)) if match else 0, len(cases) * len(JOBS)
    by_id = {c["id"]: c["cli"][2] for c in cases}
    for ident in dict.fromkeys(ident.split("@")[0] for ident, _ in failed):
        print("SQL %s %s" % (ident, by_id.get(ident)))
    draw_report.write(work, args.zpq, args.seed, judged // len(JOBS), {re.sub(r"\d+", "N", why)[:80] for _, why in failed})
    print("seed %d: %d of %d checks judged, %d had to take %s" % (args.seed, judged, points, taken, ROUTE))
    if judged != points or taken * 4 < points:
        print("not every query was judged, or fewer than a quarter tested the route")
        return 2
    return proc.returncode


if __name__ == "__main__":
    sys.exit(main() or 0)
