"""Plain-row ORDER BY routes: what the run route may change and what it may not (ROWS-070 section 9).

The legacy route is what the default selects with the run forced off (`ZPQ_ROWS_RUN=0`): `row_gather` through keep
65,536, then `row_heap`, and `row_full` with no LIMIT. The candidate is the run route (`ZPQ_ROWS_RUN=1`), or the default
once the switch is on (`--candidate-env none`). It may change one outcome only: a refusal for memory becoming an answer
at the identical budget. A legacy answer never becomes a refusal, and every answer is the legacy bytes.

    python tools/check/rows_switch.py --binary zpq --workdir DIR [--candidate-env ZPQ_ROWS_RUN=1|none]
    python tools/check/rows_switch.py --binary zpq --workdir DIR --engine spine

Both routes are the earlier engine's. With `--engine spine` the new engine answers the same queries at the same budgets:
every answer is the rows of a stable sort made here, and it never refuses a budget the earlier engine answers within.

Two parts. The forced candidate (`ZPQ_ROWS_RUN=1`) against the legacy route over budgets. Then the executor's own choice
with no knob set (`row_auto.zig`): which route each keep takes, both sides of each bound of its measured region; that
the gather the default selects through keep 65,536 is left alone, divergences included, with a twin that asserts
`row_gather`; that over the region the answer and the first error are the serial heap's; and that a budget turns a
legacy refusal into an answer at most, never an answer into a refusal.
"""
import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import prepare_rows_reads as reads  # noqa: E402
from datagen import parquet as footer  # noqa: E402

ROWS = 120_000
FULL = "SELECT id, k, s FROM '{path}' ORDER BY k"
SELECT = "SELECT id, k FROM '{path}' ORDER BY k LIMIT 3000"
HEAP = "SELECT id, k FROM '{path}' ORDER BY k LIMIT 300 OFFSET 5"
MODES = {  # query, the L2 bytes that give its storage mode, the run's mark
    "heap": (HEAP, "1048576", "row_run_heap"),
    "select": (SELECT, "8192", "row_run_select"),
    "full": (FULL, "1048576", "row_run_full"),
}
MB = 1_000_000


def fixture(workdir):
    path = workdir / "rows.parquet"
    if not path.exists():
        table = pa.table({
            "id": pa.array(range(ROWS), type=pa.int64()),
            "k": pa.array([None if i % 101 == 0 else i % 13 for i in range(ROWS)], type=pa.int64()),
            "s": pa.array([None if i % 97 == 0 else "shared-prefix-" * 3 + str(i % 7) for i in range(ROWS)]),
        })
        pq.write_table(table, path, row_group_size=12288)
    return path


class Outcome:
    def __init__(self, process):
        lines = [json.loads(line) for line in process.stderr.decode().splitlines() if line.startswith("{")]
        self.out = process.stdout
        self.rc = process.returncode
        self.error = next((m for m in lines if m.get("type") == "error"), None)
        self.summary = next((m for m in lines if m.get("type") == "summary"), None)
        self.profile = next((m for m in lines if m.get("type") == "profile"), None)

    @property
    def answered(self):
        return self.rc == 0 and self.summary is not None and self.summary.get("ok")

    @property
    def paths(self):
        return set(self.summary["paths"]) if self.answered else set()

    @property
    def ledger(self):
        cpu = self.profile["cpu"]
        return cpu["ledger_peak"], cpu["ledger_limit"]


def run(binary, path, sql, jobs, force, budget=None, trace_path=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith("ZPQ_")}
    env["ZPQ_IO_PROFILE"] = "mmap"
    env["ZPQ_ENGINE"] = "today"
    env.update(force)
    cmd = [str(binary), "query", "--query", sql.replace("{path}", str(path)), "-j", str(jobs), "--summary=json",
           "--profile-summary=json"]
    if budget:
        cmd += ["--max-memory", budget]
    if trace_path:
        cmd += ["--profile", str(trace_path)]
    return Outcome(subprocess.run(cmd, capture_output=True, env=env))


def scan_workers(trace_path):
    trace = json.loads(trace_path.read_text())
    return [e["args"]["workers"] for e in trace.get("traceEvents", [])
            if e.get("ph") == "X" and e.get("name") == "scan" and "workers" in e.get("args", {})]


def need(condition, what):
    if not condition:
        raise AssertionError(what)


def refused(outcome):
    return outcome.error is not None and outcome.error.get("code") == "ExceededMemoryBudget" and not outcome.out


def within_ledger(outcome, what):
    peak, limit = outcome.ledger
    need(0 < peak <= limit, f"{what}: ledger peak {peak} is not within its limit {limit}")


def fingerprint(outcome):
    """What the user sees of a run: the exit, the printed bytes, and the error's kind and message."""
    return outcome.rc, outcome.out, outcome.error and (outcome.error["code"], outcome.error["message"])


def made(workdir, name, big=False):
    # Named by the recipe's own hash, so a fixture an edit to the recipe changed is made again, not reused.
    stamp = hashlib.sha256(Path(reads.__file__).read_bytes()).hexdigest()[:8]
    path = workdir / f"{name}-{stamp}.parquet"
    if not path.exists():
        (reads.make_big if big else reads.make)(name, path)
    return path


def gather_pins(binary, workdir):
    """The gather the default selects through keep 65,536 differs from the serial heap on damaged input, and 0.7.0
    keeps it as it is: these are its outcomes on the unset default and on the legacy switch, with an undamaged twin that
    asserts the route, since a refusal prints none."""
    sql = "SELECT id, v FROM '{path}' ORDER BY k LIMIT 10"
    decimal = "SELECT id, d FROM '{path}' ORDER BY k LIMIT 3"
    checks = 0
    for arm in ({}, {"ZPQ_ROWS_RUN": "0"}):
        for j in (1, 2, 16):
            where = f"{arm or 'unset'} -j{j}"
            # An evicted row group's damaged output: the gather answers, the heap raises.
            evicted = run(binary, made(workdir, "evicted"), sql, j, arm)
            need(evicted.answered and "row_gather" in evicted.paths and evicted.out.startswith(b'{"id":1000,'),
                 f"{where}: the gather did not answer an evicted row group's damaged output")
            twin = run(binary, made(workdir, "evicted-clean"), sql, j, arm)
            need(twin.answered and "row_gather" in twin.paths and twin.out == evicted.out, f"{where}: evicted twin")
            # A damaged key chunk in a row group statistics rule out: answered at one worker, read and raised above.
            stats = run(binary, made(workdir, "stats"), sql, j, arm)
            twin = run(binary, made(workdir, "stats-clean"), sql, j, arm)
            need(twin.answered and "row_gather" in twin.paths, f"{where}: statistics twin")
            if j == 1:
                need(stats.answered and stats.out == twin.out and "row_gather" in stats.paths, f"{where}: statistics")
            else:
                # Which it is depends on whether a worker reads the second row group before the first has published
                # its cut; the heap always answers. Either way it is the gather's: never the run's, never a replay.
                need(stats.answered and stats.out == twin.out and "row_gather" in stats.paths
                     or stats.error and stats.error["code"] == "UnexpectedPage"
                     and "row group 1, column `k`" in stats.error["message"], f"{where}: statistics: {stats.error}")
            # Competing damage: the gather's first pass reads every key chunk first, so the key error is the first.
            outkey = run(binary, made(workdir, "outkey"), sql, j, arm)
            twin = run(binary, made(workdir, "outkey-clean"), sql, j, arm)
            need(twin.answered and "row_gather" in twin.paths, f"{where}: competing twin")
            need(outkey.error and "row group 3, column `k`" in outkey.error["message"], f"{where}: competing: {outkey.error}")
            # A BYTE_ARRAY DECIMAL wider than any value, in a row no winner is: only the winners are converted.
            wide = run(binary, made(workdir, "baddecimal"), decimal, j, arm)
            twin = run(binary, made(workdir, "decimal"), decimal, j, arm)
            need(wide.answered and "row_gather" in wide.paths and twin.answered and "row_gather" in twin.paths,
                 f"{where}: DECIMAL")
            need(wide.out == twin.out, f"{where}: DECIMAL bytes")
            checks += 8
    # The serial heap, for the record: it raises on every one the gather answers.
    heap = run(binary, made(workdir, "evicted"), sql, 2, {"ZPQ_TOPN_GATHER": "0"})
    need(heap.error and heap.error["code"] == "UnexpectedPage", "the serial heap answered a damaged evicted row group")
    return checks + 1


def bounded_recovery(binary, rows_path):
    """A bounded Top-N the serial heap is refused for memory, answered by the run at the identical budget
    (`row_run_recovered` when up-front admission declines, e.g. -j1, or up-front funded `row_run` at -j2
    once keeps 65,537..99,999 and PyArrow dictionary headers are admitted). Legacy is refused at the low
    budget; the unset default answers at that identical budget within its ledger with the exact legacy bytes."""
    legacy = {"ZPQ_ROWS_RUN": "0"}
    low, high = "40MB", "128MB"
    checks = 0
    for sql in ("SELECT id, k, s FROM '{path}' ORDER BY k LIMIT 70000",
                "SELECT id, k, s FROM '{path}' ORDER BY k LIMIT 60000 OFFSET 20000"):
        reference = run(binary, rows_path, sql, 1, legacy, "512MB")
        need(reference.answered and route_of(reference) == ["row_heap"], f"{sql}: legacy with memory enough")
        for jobs in (1, 2):
            where = f"{sql[-24:]} -j{jobs}"
            first = run(binary, rows_path, sql, jobs, legacy, low)
            need(refused(first), f"{where}: legacy at {low} was not refused for memory: {first.error}")
            second = run(binary, rows_path, sql, jobs, {}, low)
            need(second.answered, f"{where}: the default at {low} did not answer: {second.error}")
            if jobs == 1:
                need({"row_run", "row_run_recovered"} <= second.paths and not {"row_heap", "row_gather", "row_full"} & second.paths,
                     f"{where}: not a recovery: {sorted(second.paths)}")
            else:
                need("row_run" in second.paths and not {"row_heap", "row_gather", "row_full"} & second.paths,
                     f"{where}: expected row_run at {low}: {sorted(second.paths)}")
            within_ledger(second, f"{where} at {low}")
            need(second.out == reference.out, f"{where}: the bytes at {low} are not legacy's")
            both = [run(binary, rows_path, sql, jobs, force, high) for force in (legacy, {})]
            if jobs == 1:
                need(all(o.answered and route_of(o) == ["row_heap"] and "row_run" not in o.paths for o in both),
                     f"{where}: at {high} -j1 the heap answers and nothing is retried")
            else:
                need(both[0].answered and route_of(both[0]) == ["row_heap"], f"{where}: legacy at {high}")
                need(both[1].answered and "row_run" in both[1].paths and "row_run_fallback" not in both[1].paths,
                     f"{where}: at {high} -j2 expected funded row_run: {sorted(both[1].paths)}")
                within_ledger(both[1], f"{where} at {high}")
            need(both[0].out == both[1].out == second.out == reference.out, f"{where}: low and high outputs differ")
            checks += 5
    return checks


def route_of(outcome):
    names = [n for n in ("row_gather", "row_heap", "row_full", "row_heap_fallback") if n in outcome.paths]
    return names + (["row_run"] if "row_run" in outcome.paths else [])


def set_distinct_count(path, col_name, counts):
    def edit(meta, _body):
        for rg_idx, rg in enumerate(footer.field(meta, 4)[2][1]):
            for chunk in footer.field(rg, 1)[2][1]:
                cmd = footer.field(chunk, 3)[2]
                if footer.field(cmd, 3)[2][1][0].decode() == col_name:
                    stats = footer.field(cmd, 12)[2]
                    stats[:] = [f for f in stats if f[0] != 4] + [[4, footer.T_I64, counts[rg_idx]]]

    footer.rewrite_footer(path, edit)


def make_dict_fixtures(workdir):
    stamp = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()[:8]
    rows_per_rg = 100_000
    n_rgs = 11
    paths = {}

    # 1. Uneven dictionary widths and cardinalities with the worst in nonrepresentative RG 3 (usable UNCOMPRESSED + distinct_count).
    p_uneven = workdir / f"dict_uneven-{stamp}.parquet"
    if not p_uneven.exists():
        schema = pa.schema([("id", pa.int64()), ("k_long", pa.string())])
        counts = [4096 if g == 3 else 64 for g in range(n_rgs)]
        with pq.ParquetWriter(p_uneven, schema, compression="NONE", use_dictionary=True,
                              write_statistics=True) as writer:
            for g in range(n_rgs):
                base = g * rows_per_rg
                ids = pa.array(range(base, base + rows_per_rg), type=pa.int64())
                if g == 3:
                    pad = "w" * 392
                    pool = [f"m{j:06d}_{pad}" for j in range(4096)]
                    vals = [pool[(i * 131 + g) % 4096] for i in range(rows_per_rg)]
                else:
                    pad = "s" * 8
                    pool = [f"k{j:06d}_{pad}" for j in range(64)]
                    vals = [pool[(i * 37 + g) % 64] for i in range(rows_per_rg)]
                writer.write_table(pa.table({"id": ids, "k_long": pa.array(vals, type=pa.string())}, schema=schema))
        set_distinct_count(p_uneven, "k_long", counts)
    paths["uneven"] = p_uneven

    # 2. L1 two-byte extrema / long interior dictionary reproducer (no distinct_count -> unknown width -> up-front heap).
    p_short_extrema = workdir / f"dict_short_extrema-{stamp}.parquet"
    if not p_short_extrema.exists():
        schema = pa.schema([("id", pa.int64()), ("k_long", pa.string())])
        pad = "x" * 190
        pool = [f"k{j:06d}_{pad}" for j in range(4096)]
        with pq.ParquetWriter(p_short_extrema, schema, compression="snappy", use_dictionary=True,
                              write_statistics=True) as writer:
            for g in range(n_rgs):
                base = g * rows_per_rg
                ids = pa.array(range(base, base + rows_per_rg), type=pa.int64())
                vals = [pool[(i * 131 + g) % 4096] for i in range(rows_per_rg)]
                vals[0] = "aa"
                vals[1] = "zz"
                writer.write_table(pa.table({"id": ids, "k_long": pa.array(vals, type=pa.string())}, schema=schema))
    paths["short_extrema"] = p_short_extrema

    # 3. L1 uniform 198-byte dictionary min/max without distinct_count -> unknown width -> up-front heap.
    p_minmax_only = workdir / f"dict_minmax_only-{stamp}.parquet"
    if not p_minmax_only.exists():
        schema = pa.schema([("id", pa.int64()), ("k_long", pa.string())])
        pad = "k" * 190
        pool = [f"k{j:06d}_{pad}" for j in range(4096)]
        with pq.ParquetWriter(p_minmax_only, schema, compression="snappy", use_dictionary=True,
                              write_statistics=True) as writer:
            for g in range(n_rgs):
                base = g * rows_per_rg
                ids = pa.array(range(base, base + rows_per_rg), type=pa.int64())
                vals = [pool[(i * 131 + g) % 4096] for i in range(rows_per_rg)]
                writer.write_table(pa.table({"id": ids, "k_long": pa.array(vals, type=pa.string())}, schema=schema))
    paths["minmax_only"] = p_minmax_only

    # 4. Dictionary-encoded long strings with statistics absent (insufficient footer metadata -> up-front heap).
    p_nostats = workdir / f"dict_nostats-{stamp}.parquet"
    if not p_nostats.exists():
        schema = pa.schema([("id", pa.int64()), ("k_long", pa.string())])
        with pq.ParquetWriter(p_nostats, schema, compression="snappy", use_dictionary=True,
                              write_statistics=False) as writer:
            pad = "x" * 190
            for g in range(n_rgs):
                base = g * rows_per_rg
                ids = pa.array(range(base, base + rows_per_rg), type=pa.int64())
                n_dict = 4096 if g in (3, 7) else 256
                pool = [f"n{j:06d}_{pad}" for j in range(n_dict)]
                vals = [pool[(i * 73 + g) % n_dict] for i in range(rows_per_rg)]
                writer.write_table(pa.table({"id": ids, "k_long": pa.array(vals, type=pa.string())}, schema=schema))
    paths["nostats"] = p_nostats

    # 5. Plain long strings and escaped embedded-NUL strings across 11 row groups.
    p_plain = workdir / f"plain_escaped-{stamp}.parquet"
    if not p_plain.exists():
        schema = pa.schema([("id", pa.int64()), ("k_long", pa.string()), ("k_zero", pa.string())])
        with pq.ParquetWriter(p_plain, schema, compression="snappy", use_dictionary=False,
                              write_statistics=True) as writer:
            pad_long = "p" * 184
            pad_zero = ("z\x00z\x00" * 38)
            for g in range(n_rgs):
                base = g * rows_per_rg
                ids = pa.array(range(base, base + rows_per_rg), type=pa.int64())
                k_long = pa.array([f"p{((base + i) * 1000003) % 999983:06d}_{pad_long}_{i % 97:03d}"
                                   for i in range(rows_per_rg)], type=pa.string())
                k_zero = pa.array([f"z{((base + i) * 123457) % 999979:06d}\x00{pad_zero}"
                                   for i in range(rows_per_rg)], type=pa.string())
                writer.write_table(pa.table({"id": ids, "k_long": k_long, "k_zero": k_zero}, schema=schema))
    paths["plain"] = p_plain
    return paths


def dictionary_estimate_checks(binary, workdir):
    """Dictionary-aware max-over-row-groups funding, worker clamping, up-front heap fallback, and plain/escaped keys."""
    legacy = {"ZPQ_ROWS_RUN": "0"}
    paths = make_dict_fixtures(workdir)
    checks = 0

    sql_k = "SELECT id, k_long FROM '{path}' ORDER BY k_long, id LIMIT 100000"
    ref_uneven = run(binary, paths["uneven"], sql_k, 1, legacy, "4GB")
    need(ref_uneven.answered and route_of(ref_uneven) == ["row_heap"], "dict_uneven: legacy reference")

    # Generous budget: runs row_run + row_run_select with zero fallback.
    o_full = run(binary, paths["uneven"], sql_k, 16, {}, "6GB")
    need(o_full.answered and o_full.out == ref_uneven.out, "dict_uneven 6GB: bytes")
    need({"row_run", "row_run_select"} <= o_full.paths and "row_run_fallback" not in o_full.paths
         and "row_heap" not in o_full.paths, f"dict_uneven 6GB: {sorted(o_full.paths)}")
    within_ledger(o_full, "dict_uneven 6GB")
    checks += 1

    # Tighter budget that funds fewer than 11 workers (>= 2): succeeds on row_run with reduced workers, no fallback.
    trace_reduced = workdir / "dict_uneven_reduced.trace.json"
    o_red = run(binary, paths["uneven"], sql_k, 16, {}, "1600MB", trace_path=trace_reduced)
    need(o_red.answered and o_red.out == ref_uneven.out, "dict_uneven 1600MB: bytes")
    need({"row_run", "row_run_select"} <= o_red.paths and "row_run_fallback" not in o_red.paths
         and "row_heap" not in o_red.paths, f"dict_uneven 1600MB: {sorted(o_red.paths)}")
    within_ledger(o_red, "dict_uneven 1600MB")
    workers = scan_workers(trace_reduced)
    need(len(workers) == 1 and 2 <= workers[0] < 11, f"dict_uneven 1600MB workers: {workers}")
    checks += 1

    # Budget where legacy row_heap answers cleanly, < 2 run workers fit: legitimately selects row_heap up front.
    o_heap = run(binary, paths["uneven"], sql_k, 16, {}, "800MB")
    need(o_heap.answered and o_heap.out == ref_uneven.out, "dict_uneven 800MB: bytes")
    need(route_of(o_heap) == ["row_heap"] and "row_run" not in o_heap.paths
         and "row_run_fallback" not in o_heap.paths, f"dict_uneven 800MB: {sorted(o_heap.paths)}")
    within_ledger(o_heap, "dict_uneven 800MB")
    checks += 1

    # PyArrow dictionary columns without distinct_count resolve width from the resident DictionaryPageHeader and run
    # honestly funded with zero row_run_fallback.
    for name in ("short_extrema", "minmax_only", "nostats"):
        ref_l1 = run(binary, paths[name], sql_k, 16, legacy, "4GB")
        need(ref_l1.answered and route_of(ref_l1) == ["row_heap"], f"dict_{name}: legacy reference")
        for budget in ("1GB", "4GB"):
            got = run(binary, paths[name], sql_k, 16, {}, budget)
            need(got.answered and got.out == ref_l1.out, f"dict_{name} {budget}: bytes")
            need("row_run_fallback" not in got.paths, f"dict_{name} {budget}: unexpected fallback {sorted(got.paths)}")
            if budget == "4GB":
                need({"row_run", "row_run_select"} <= got.paths and "row_heap" not in got.paths,
                     f"dict_{name} {budget}: expected row_run, got {sorted(got.paths)}")
            within_ledger(got, f"dict_{name} {budget}")
            checks += 1

    # Plain long strings and embedded-NUL escaped strings: run succeeds without fallback at generous and tight budgets.
    for col, budget in (("k_long", "4GB"), ("k_long", "1200MB"), ("k_zero", "4GB"), ("k_zero", "1200MB")):
        sql = f"SELECT id, {col} FROM '{{path}}' ORDER BY {col}, id LIMIT 100000"
        ref = run(binary, paths["plain"], sql, 16, legacy, budget)
        got = run(binary, paths["plain"], sql, 16, {}, budget)
        need(ref.answered and got.answered and got.out == ref.out, f"plain {col} {budget}: bytes")
        need({"row_run", "row_run_select"} <= got.paths and "row_run_fallback" not in got.paths
             and "row_heap" not in got.paths, f"plain {col} {budget}: {sorted(got.paths)}")
        within_ledger(got, f"plain {col} {budget}")
        checks += 1

    return checks


def auto_checks(binary, workdir, rows_path):
    legacy = {"ZPQ_ROWS_RUN": "0"}
    checks = gather_pins(binary, workdir)
    big = made(workdir, "bigclean", big=True)
    query = "SELECT id, k, v FROM '{path}' ORDER BY k LIMIT {limit} OFFSET {offset}"

    # Which route each keep takes, both sides of every bound, on 1.1 million rows over eleven row groups. The default
    # keeps the gather through 65,536 and admits the parallel run from 65,537 upward on unsorted inputs (closing the
    # former 65,537..99,999 dead zone and the >half-input gap).
    shapes = [(65_535, 0), (65_536, 0), (65_537, 0), (80_000, 0), (99_999, 0), (100_000, 0), (50_000, 50_000),
              (50_000, 49_999), (110_000, 0), (110_001, 0), (55_000, 55_000), (550_000, 0), (550_001, 0),
              (50_000, 700_000)]
    for limit, offset in shapes:
        keep = limit + offset
        for jobs in ((1, 2, 16) if keep in (65_537, 100_000) else (2, 16)):
            sql = query.replace("{limit}", str(limit)).replace("{offset}", str(offset))
            first = run(binary, big, sql, jobs, legacy)
            second = run(binary, big, sql, jobs, {})
            where = f"keep {keep} (offset {offset}) -j{jobs}"
            need(first.answered and second.answered and first.out == second.out, f"{where}: bytes")
            if keep <= 65_536:
                need(route_of(first) == route_of(second) == ["row_gather"], f"{where}: {route_of(second)}")
            elif jobs < 2:
                need(route_of(first) == route_of(second) == ["row_heap"], f"{where}: {route_of(second)}")
            else:
                need(route_of(first) == ["row_heap"] and "row_run" in second.paths and "row_heap" not in second.paths,
                     f"{where}: legacy {route_of(first)} auto {route_of(second)}")
                within_ledger(second, where)
            checks += 1
    # A force knob and the switch off are never overridden: the run on request, the heap when asked for it.
    sql = query.replace("{limit}", "100000").replace("{offset}", "0")
    for force, mark in (({"ZPQ_ROWS_RUN": "1"}, "row_run"), ({"ZPQ_TOPN_GATHER": "0"}, "row_heap"), (legacy, "row_heap")):
        outcome = run(binary, big, sql, 2, force)
        need(outcome.answered and mark in outcome.paths, f"{force}: {sorted(outcome.paths)}")
        checks += 1
    forced = run(binary, big, query.replace("{limit}", "10").replace("{offset}", "0"), 2, {"ZPQ_ROWS_RUN": "1"})
    need(forced.answered and "row_run" in forced.paths, "a forced run below the region")

    # The region counts what the serial heap would read: the row groups the filter's statistics leave, less those its own
    # cut passes over, which the footers prove. Overlapping row groups leave it all of them; a WHERE that rules out ten of
    # eleven, or input sorted in file order, leaves it one, and the run (which starts every worker before a cut exists)
    # would read many: the heap stays.
    sql = "SELECT id, k, v FROM '{path}'{where} ORDER BY k LIMIT 100000"
    for name, where, expected in (("bigstats", "", "row_run"), ("bigstats", " WHERE id < 100000", "row_heap"),
                                  ("bigsorted", "", "row_heap")):
        statistics = made(workdir, name, big=True)
        for jobs in (2, 16):
            first = run(binary, statistics, sql.replace("{where}", where), jobs, legacy)
            second = run(binary, statistics, sql.replace("{where}", where), jobs, {})
            need(first.answered and second.answered and first.out == second.out, f"{name}{where}: bytes")
            need(expected in second.paths and "row_heap" in first.paths, f"{name}{where} -j{jobs}: {route_of(second)}")
            checks += 1

    # Over the region the answer is the serial heap's, and so is the first error, whatever the run read.
    for name, column in (("bigevicted", "v"), ("bigdecimal", "d")):
        sql = f"SELECT id, {column} FROM '{{path}}' ORDER BY k LIMIT 100000"
        damaged = made(workdir, name, big=True)
        for jobs in (2, 16):
            first = run(binary, damaged, sql, jobs, legacy)
            second = run(binary, damaged, sql, jobs, {})
            need(first.error is not None and not first.out, f"{name}: the serial heap did not raise")
            need(fingerprint(first) == fingerprint(second), f"{name} -j{jobs}: {first.error} against {second.error}")
            checks += 1
    twin = run(binary, big, "SELECT id, v FROM '{path}' ORDER BY k LIMIT 100000", 2, {})
    need(twin.answered and "row_run" in twin.paths, "the undamaged twin of the damaged inputs did not take the run")

    # A tight budget turns a legacy refusal into an answer at most. The serial heap needs about 250 MB for this keep.
    sql = query.replace("{limit}", "100000").replace("{offset}", "0")
    rich = run(binary, big, sql, 2, legacy, "4GB")
    need(rich.answered and "row_heap" in rich.paths, "legacy at 4 GB")
    for budget in ("8MB", "16MB", "32MB", "64MB", "128MB", "256MB", "512MB"):
        for jobs in (2, 16):
            first = run(binary, big, sql, jobs, legacy, budget)
            second = run(binary, big, sql, jobs, {}, budget)
            where = f"auto at {budget} -j{jobs}"
            if first.answered:
                need(second.answered and second.out == first.out == rich.out, f"{where}: a legacy answer became {second.error}")
            else:
                need(refused(first), f"{where}: legacy failed for another reason: {first.error}")
                need(refused(second) or (second.answered and second.out == rich.out), f"{where}: {second.error}")
            if second.answered:
                within_ledger(second, where)
            checks += 1

    # Unlimited plain-row ORDER BY (no LIMIT) is admitted from full_rows_min (10,000) non-pruned rows on >= 2 funded
    # row-group workers. Verify both sides of full_rows_min, thread/RG floors, baseline rollback, damaged-input error
    # parity, and tight-budget behavior.
    for n_rows, want_run in ((9_999, False), (10_000, True)):
        p_edge = workdir / f"full_edge_{n_rows}.parquet"
        if not p_edge.exists():
            tbl = pa.table({
                "id": pa.array(range(n_rows), type=pa.int64()),
                "k": pa.array([(i * 2654435761) % 100_000 for i in range(n_rows)], type=pa.int64()),
            })
            pq.write_table(tbl, p_edge, row_group_size=2500)
        edge_sql = "SELECT id, k FROM '{path}' ORDER BY k"
        for jobs in (2, 16):
            first = run(binary, p_edge, edge_sql, jobs, legacy)
            second = run(binary, p_edge, edge_sql, jobs, {})
            need(first.answered and second.answered and first.out == second.out, f"full_edge {n_rows} -j{jobs}: bytes")
            if want_run:
                need({"row_run", "row_run_full"} <= second.paths and "row_full" not in second.paths
                     and "row_run_fallback" not in second.paths, f"full_edge {n_rows} -j{jobs}: {sorted(second.paths)}")
                within_ledger(second, f"full_edge {n_rows} -j{jobs}")
            else:
                need(route_of(first) == route_of(second) == ["row_full"] and "row_run" not in second.paths,
                     f"full_edge {n_rows} -j{jobs}: {sorted(second.paths)}")
            checks += 1

    full_big_sql = "SELECT id, k, v FROM '{path}' ORDER BY k"
    full_rich = run(binary, big, full_big_sql, 2, legacy, "4GB")
    need(full_rich.answered and route_of(full_rich) == ["row_full"], "bigclean full legacy at 4 GB")
    for jobs in (1, 2, 16):
        first = run(binary, big, full_big_sql, jobs, legacy)
        second = run(binary, big, full_big_sql, jobs, {})
        need(first.answered and second.answered and first.out == second.out == full_rich.out, f"bigclean full -j{jobs}: bytes")
        if jobs < 2:
            need(route_of(second) == ["row_full"] and "row_run" not in second.paths,
                 f"bigclean full -j1: {sorted(second.paths)}")
        else:
            need({"row_run", "row_run_full"} <= second.paths and "row_full" not in second.paths
                 and "row_run_fallback" not in second.paths, f"bigclean full -j{jobs}: {sorted(second.paths)}")
            within_ledger(second, f"bigclean full -j{jobs}")
        checks += 1
    for env_override in ({"ZPQ_TOPN_GATHER": "0"}, legacy):
        out_ctl = run(binary, big, full_big_sql, 2, env_override)
        need(out_ctl.answered and out_ctl.out == full_rich.out and route_of(out_ctl) == ["row_full"]
             and "row_run" not in out_ctl.paths, f"bigclean full {env_override}: {sorted(out_ctl.paths)}")
        checks += 1

    # Single non-pruned RG stays on row_full; unfiltered multi-RG (even sorted) admits row_run_full.
    full_stats_sql = "SELECT id, k, v FROM '{path}'{where} ORDER BY k"
    for name, where, want_run in (("bigstats", "", True), ("bigstats", " WHERE id < 100000", False), ("bigsorted", "", True)):
        statistics = made(workdir, name, big=True)
        for jobs in (2, 16):
            first = run(binary, statistics, full_stats_sql.replace("{where}", where), jobs, legacy)
            second = run(binary, statistics, full_stats_sql.replace("{where}", where), jobs, {})
            need(first.answered and second.answered and first.out == second.out, f"full {name}{where} -j{jobs}: bytes")
            if want_run:
                need({"row_run", "row_run_full"} <= second.paths and "row_full" not in second.paths,
                     f"full {name}{where} -j{jobs}: {sorted(second.paths)}")
                within_ledger(second, f"full {name}{where} -j{jobs}")
            else:
                need(route_of(second) == ["row_full"] and "row_run" not in second.paths,
                     f"full {name}{where} -j{jobs}: {sorted(second.paths)}")
            checks += 1

    # Damaged-input first-error parity on unlimited ORDER BY.
    for name, column in (("bigevicted", "v"), ("bigdecimal", "d")):
        dmg_sql = f"SELECT id, {column} FROM '{{path}}' ORDER BY k"
        damaged = made(workdir, name, big=True)
        for jobs in (2, 16):
            first = run(binary, damaged, dmg_sql, jobs, legacy)
            second = run(binary, damaged, dmg_sql, jobs, {})
            need(first.error is not None and not first.out, f"full {name}: legacy did not raise")
            need(fingerprint(first) == fingerprint(second), f"full {name} -j{jobs}: {first.error} against {second.error}")
            checks += 1

    # Tight-budget sweep on unlimited ORDER BY: legacy answer never becomes refusal, bytes match, ledger within limit.
    for budget in ("32MB", "64MB", "128MB", "256MB", "512MB"):
        for jobs in (2, 16):
            first = run(binary, big, full_big_sql, jobs, legacy, budget)
            second = run(binary, big, full_big_sql, jobs, {}, budget)
            where = f"full auto at {budget} -j{jobs}"
            if first.answered:
                need(second.answered and second.out == first.out == full_rich.out, f"{where}: a legacy answer became {second.error}")
            else:
                need(refused(first), f"{where}: legacy failed for another reason: {first.error}")
                need(refused(second) or (second.answered and second.out == full_rich.out), f"{where}: {second.error}")
            if second.answered:
                within_ledger(second, where)
            checks += 1

    # `rows.parquet` (120K rows, PyArrow dictionary `s`): at 32 MB, legacy is refused while auto answers within ledger
    # (recovering via `row_run_recovered` at -j1, and either funded up front or recovering at -j2); at 128 MB, -j1
    # stays on `row_full` while -j2/-j16 run funded `row_run_full`.
    rich = {j: run(binary, rows_path, FULL, j, legacy, "512MB") for j in (1, 2, 16)}
    for j in (1, 2, 16):
        first = run(binary, rows_path, FULL, j, legacy, "32MB")
        second = run(binary, rows_path, FULL, j, {}, "32MB")
        need(refused(first), f"legacy at 32 MB -j{j}")
        if j == 1:
            need(second.answered and {"row_run", "row_run_full", "row_run_recovered"} <= second.paths
                 and "row_full" not in second.paths, f"auto at 32 MB -j1: {second.error} {sorted(second.paths)}")
            need(second.out == rich[j].out, f"auto at 32 MB -j1: bytes")
            within_ledger(second, f"auto at 32 MB -j1")
        elif j == 2:
            need(second.answered and {"row_run", "row_run_full"} <= second.paths
                 and "row_full" not in second.paths, f"auto at 32 MB -j2: {second.error} {sorted(second.paths)}")
            need(second.out == rich[j].out, f"auto at 32 MB -j2: bytes")
            within_ledger(second, f"auto at 32 MB -j2")
        else:
            need(refused(second) or (second.answered and second.out == rich[j].out), f"auto at 32 MB -j16: {second.error}")
            if second.answered:
                within_ledger(second, "auto at 32 MB -j16")
        first = run(binary, rows_path, FULL, j, legacy, "128MB")
        second = run(binary, rows_path, FULL, j, {}, "128MB")
        need(first.answered and second.answered and first.out == second.out == rich[j].out, f"-j{j}: 128 MB control")
        if j < 2:
            need(route_of(first) == route_of(second) == ["row_full"] and "row_run" not in second.paths,
                 f"-j1: 128 MB control changed route: {sorted(second.paths)}")
        else:
            need({"row_run", "row_run_full"} <= second.paths and "row_full" not in second.paths
                 and "row_run_fallback" not in second.paths, f"-j{j}: 128 MB auto: {sorted(second.paths)}")
            within_ledger(second, f"-j{j}: 128 MB auto")
        checks += 3
    return checks + bounded_recovery(binary, rows_path) + dictionary_estimate_checks(binary, workdir)


def controls(binary, reference, workdir, rows_path):
    """The selectors the earlier release (0.6.3) answers: the unset default prints its bytes, small keeps and the
    region's own included, and never a refusal where it answered."""
    big = made(workdir, "bigclean", big=True)
    checks = 0
    queries = [(rows_path, "SELECT id, k, s FROM '{path}' ORDER BY k LIMIT 10"),
               (rows_path, "SELECT id, k, s FROM '{path}' ORDER BY k LIMIT 1000"),
               (rows_path, "SELECT id, k, s FROM '{path}' ORDER BY k"),
               (big, "SELECT id, k, v FROM '{path}' ORDER BY k LIMIT 100000"),
               (big, "SELECT id, k, v FROM '{path}' ORDER BY k LIMIT 50000 OFFSET 50000")]
    for path, sql in queries:
        for jobs in (2, 16):
            earlier = run(reference, path, sql, jobs, {})
            current = run(binary, path, sql, jobs, {})
            need(earlier.answered and current.answered and earlier.out == current.out, f"control -j{jobs}: {sql}")
            checks += 1
    return checks


def spine_checks(binary, path):
    """The new engine has one way to order rows, so there's no route to compare: its answers are held to the file's rows
    in a stable sort by the key (a NULL last, equal keys in file order), at every budget and `-j`."""
    rows = pq.read_table(path).to_pylist()
    rows.sort(key=lambda row: (row["k"] is None, row["k"] or 0))
    queries = {  # columns, OFFSET and LIMIT, the least budget the earlier engine answers within
        HEAP: ("id k", 5, 300, "2.4MB"),
        SELECT: ("id k", 0, 3000, "2.4MB"),
        FULL: ("id k s", 0, None, "32MB"),
        FULL + " LIMIT 70000": ("id k s", 0, 70000, "16MB"),
        FULL + " LIMIT 60000 OFFSET 20000": ("id k s", 20000, 60000, "16MB"),
    }
    budgets = ["1MB", "2.4MB", "4MB", "8MB", "16MB", "32MB", "128MB", "512MB"]
    checks = 0
    for query, (columns, offset, limit, least) in queries.items():
        kept = rows[offset:None if limit is None else offset + limit]
        wanted = [{name: row[name] for name in columns.split()} for row in kept]
        exact = None
        for budget in reversed(budgets):
            for jobs in (1, 2, 16):
                where = f"{query[24:]} at {budget} -j{jobs}"
                got = run(binary, path, query, jobs, {"ZPQ_ENGINE": "spine"}, budget)
                if exact is None:
                    need(got.answered, f"{where}: {got.error}")
                    need([json.loads(line) for line in got.out.splitlines()] == wanted, f"{where}: other rows")
                    exact = got.out
                if budgets.index(budget) >= budgets.index(least):
                    need(got.answered, f"{where}: refused, and the earlier engine answers: {got.error}")
                need(got.out == exact if got.answered else refused(got), f"{where}: other bytes, or {got.error}")
                if got.answered:
                    within_ledger(got, where)
                checks += 1
    return checks


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=("today", "spine"), default="today")
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    parser.add_argument("--candidate-env", default="ZPQ_ROWS_RUN=1")
    parser.add_argument("--reference-binary", type=Path)
    args = parser.parse_args()
    args.workdir.mkdir(parents=True, exist_ok=True)
    binary = args.binary.resolve()
    path = fixture(args.workdir)
    if args.engine == "spine":
        print(f"rows-switch: {spine_checks(binary, path)} checks passed")
        return
    legacy = {"ZPQ_ROWS_RUN": "0"}
    candidate = {} if args.candidate_env == "none" else dict([args.candidate_env.split("=", 1)])
    checks = 0

    # The three runs of the 32 MB full sort: legacy refused, the candidate answering at that identical budget with its
    # working memory on the ledger, and the legacy answer with memory enough: the bytes an answer must equal.
    rich = {j: run(binary, path, FULL, j, legacy, "512MB") for j in (1, 2, 16)}
    for j, outcome in rich.items():
        need(outcome.answered and "row_full" in outcome.paths, f"legacy at 512 MB -j{j} did not answer on row_full")
        within_ledger(outcome, f"legacy at 512 MB -j{j}")
        need(outcome.out == rich[1].out, "legacy bytes depend on -j")
    for j in (1, 2, 16):
        first = run(binary, path, FULL, j, legacy, "32MB")
        need(refused(first), f"legacy at 32 MB -j{j} was not refused for memory")
        second = run(binary, path, FULL, j, candidate, "32MB")
        if j == 16:
            # Sixteen workers' decode regions alone come to about the whole budget (the run has no worker reduction), so
            # whether it fits is a matter of timing: the refusal is the legacy outcome, and an answer must be its bytes.
            need(refused(second) or (second.answered and second.out == rich[1].out), f"-j16 at 32 MB: {second.error}")
            checks += 1
            continue
        need(second.answered, f"the candidate at 32 MB -j{j} did not answer: {second.error}")
        need("row_run" in second.paths and "row_run_full" in second.paths, f"-j{j}: route {sorted(second.paths)}")
        within_ledger(second, f"candidate at 32 MB -j{j}")
        need(second.out == rich[1].out, f"-j{j}: the candidate's bytes at 32 MB are not the legacy bytes")
        checks += 3

    # A budget where legacy answers: the candidate answers the same bytes, never a refusal, ledger within its limit.
    for j in (1, 2, 16):
        first = run(binary, path, FULL, j, legacy, "128MB")
        second = run(binary, path, FULL, j, candidate, "128MB")
        need(first.answered and second.answered and first.out == second.out == rich[1].out, f"-j{j}: 128 MB control")
        within_ledger(first, "legacy control")
        within_ledger(second, "candidate control")
        checks += 1

    # Declining: the selection that does not fit the run at 2.4 MB is answered by the heap with the legacy bytes, and
    # the ledgers (the run's, then the heap's) stay within the limit.
    for j in (1, 2, 16):
        first = run(binary, path, SELECT, j, legacy, "2.4MB")
        second = run(binary, path, SELECT, j, {**candidate, "ZPQ_HW_L2_BYTES": "8192"}, "2.4MB")
        need(first.answered and second.answered and first.out == second.out, f"-j{j}: 2.4 MB selection")
        if candidate:
            need("row_run_fallback" in second.paths, f"-j{j}: expected a replay, took {sorted(second.paths)}")
        within_ledger(second, f"replayed selection -j{j}")
        checks += 1

    # Whatever the budget, a legacy answer is never a refusal and every answer is the legacy bytes.
    reference = {name: run(binary, path, query, 1, legacy, "512MB").out for name, (query, _, _) in MODES.items()}
    for name, (query, l2, _) in MODES.items():
        for budget in ("1MB", "2.4MB", "4MB", "8MB", "32MB", "128MB"):
            for j in (1, 2, 16):
                first = run(binary, path, query, j, legacy, budget)
                second = run(binary, path, query, j, {**candidate, "ZPQ_HW_L2_BYTES": l2}, budget)
                where = f"{name} at {budget} -j{j}"
                if first.answered:
                    need(second.answered, f"{where}: a legacy answer became {second.error}")
                    need(first.out == second.out == reference[name], f"{where}: bytes differ")
                else:
                    need(refused(first), f"{where}: legacy failed for another reason: {first.error}")
                    need(second.answered and second.out == reference[name] or refused(second), f"{where}: {second.error}")
                if second.answered:
                    within_ledger(second, where)
                checks += 1
    checks += auto_checks(binary, args.workdir, path)
    if args.reference_binary:
        checks += controls(binary, args.reference_binary.resolve(), args.workdir, path)
    print(f"rows-switch: {checks} checks passed")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as failure:
        print(f"rows-switch: FAIL {failure}", file=sys.stderr)
        sys.exit(1)
