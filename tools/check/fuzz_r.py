#!/usr/bin/env python3
"""Differential fuzzer for the stage-rewrite layer (R).

Every generated query runs through one zpq binary twice, with `ZPQ_STAGE_REWRITE=1` and `=0`, in six cells: output
format {ndjson, arrow, parquet} x `-j {1, 16}`. The rewrites are off by default, so the "on" side forces them. Each
child runs under a timeout. Same-binary on/off isolates what the rewrites change; it cannot see a bug both paths share.

Arrow and Parquet answers are compared as a logical table plus schema (names, types, nullability), never as bytes.
NDJSON compares typed values, so `1` and `1.0`, `true` and `1`, `-0.0` and `0.0` differ. A difference is reported
with its class and severity:

  P0  `*_row_diff`, `*_order_diff`   a different row set, values or row order
  P1  `*_schema*`, `*_nullability*`  a different column name, type or nullability; `ndjson_type_diff`; unreadable
                                     output; crashes
  P2  `regression_on_fail`           the rewrite fails where the baseline answers
      `refusal_drift_on_ok`          the rewrite answers where the baseline refuses, and DuckDB cannot settle it
                                     (it refuses too, or the rows are an arbitrary LIMIT cut)
      `exit_class_diff`              both fail, with different exit classes

Three classes are accepted, named and counted apart from the findings. Each is narrow and positively identified:

  `refusal_to_answer`  the baseline refuses and the rewrite's answer has DuckDB's column names and rows (in order
                       under an ORDER BY). Where DuckDB disagrees the cell is a P0 row or order diff or a P1 schema
                       diff, not a P2.
  `count_nullability`  Rule 4 arithmetic over `count(*)` is REQUIRED where the baseline says OPTIONAL
  `literal_format`     NDJSON that differs only in text: every value has the same type and bits

`--oracle duckdb` is the other mode. It sees what the differential one cannot, the code both paths share (windows,
QUALIFY, UNION / INTERSECT / EXCEPT, CTEs, derived tables): every query runs once per cell through zpq, by default
with the stage rewrites on and again with them off (`--rewrite on|off|both`; the rewrites are off by default, so `off`
alone never tests them), and each is judged against DuckDB 2.0.1's answer, with the same classes. The summary counts
the findings per setting, and the rules the stage planner admits with the rewrites on. Its generators make the answers deterministic at the
source, so the judge is an exact comparison: a window that numbers rows, takes a neighbour or an end of its frame, or runs
a ROWS frame orders by `id` too, and a top-level ORDER BY ends in a unique key (the rows are then compared in order; with
no total ORDER BY, as a multiset). Ties stay covered by the windows that do not depend on them (rank, dense_rank,
percent_rank, cume_dist, RANGE frames) and by the differential mode. What stays open is a LIMIT no total ORDER BY fixes:
the same number of rows, each one of DuckDB's answer without the LIMIT (and, under a single-key ORDER BY, that key's
column as DuckDB's, in order), is ACCEPTED `unordered_limit`. A cell where zpq
refuses and DuckDB answers is P2 `refusal_vs_duckdb`; where zpq answers and DuckDB refuses, P2 `refusal_drift_on_ok`.
Also accepted, and counted: an unaliased aggregate's header (`header_naming_by_design`: zpq names `COUNT(*)` `COUNT`,
DuckDB `count_star()`), a DECIMAL equal to DuckDB's DOUBLE at its scale (`decimal_vs_double`, `avg` over a DECIMAL), and
the case_cols fixture (`oracle_skipped`: DuckDB folds case). Where the rows differ, two documented behaviours are
checked against DuckDB's answer to the query spelled that way, and must match it exactly: a DECIMAL `avg()` is a DECIMAL
(`avg_decimal_type`) and a NaN sorts above every number in min / max (`nan_min_max`). A harness exception is counted, not a finding, and fails the
run with exit 2.

`--engine spine` asks the new engine, which has no stage rewrites to switch, so each cell runs once. Before the random
queries come the written ones of `stage_rewrites.py`. Three more classes are accepted, each by a reason in the query and
the message that goes with it: a refusal the documentation names (`refused_by_name`), a spelling DuckDB doesn't parse
(`parsed_by_zpq_only`), and an error DuckDB raises over rows the query never reads (`fails_in_duckdb_only`). A fourth,
`duckdb_optimizer`, is a QUALIFY query whose rows are those of DuckDB without its optimizer.

Usage: fuzz_r.py --zpq BIN --out DIR [--queries N] [--seed S] [--rule RULE] [--fixtures DIR] [--oracle diff|duckdb]
Needs PyArrow and DuckDB (the Python modules; `--oracle duckdb` needs duckdb 2.0.1).
"""

import argparse
import collections
import concurrent.futures
import datetime
import decimal
import hashlib
import json
import math
import os
import random
import re
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple

import duckdb
import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pyarrow.parquet as pq

import draw_report

pa.set_cpu_count(1)
pa.set_io_thread_count(1)

HERE = os.path.dirname(os.path.abspath(__file__))
MAIN_FILES: List[str] = []
WIDEN_FILES: List[str] = []
EXTRA_FILES: List[str] = []
CASE_FILE = ""
SPECIAL_FILE = ""
# `--oracle duckdb` asks the generators for answers DuckDB must give the same way: a tie-sensitive window orders by a
# unique key as well, and a top-level ORDER BY ends in one (the query is then in TOTAL), so the judge compares exactly.
ORACLE = False
TOTAL: set = set()


FIXTURES = ["main_a", "main_b", "skew_ties", "no_stats", "tiny_1row", "empty_a", "empty_0rg", "main_c_widen", "empty_c",
            "extra_dict", "extra_plain", "extra_empty", "case_cols", "special_bin"]


def configure(fix_dir: str) -> None:
    """Point the generators at the fixtures in `fix_dir` (see `fuzz_r_fixtures.py`)."""
    global MAIN_FILES, WIDEN_FILES, EXTRA_FILES, CASE_FILE, SPECIAL_FILE
    path = lambda n: f"{fix_dir}/{n}.parquet"
    MAIN_FILES = [path(n) for n in ("main_a", "main_b", "skew_ties", "no_stats", "tiny_1row", "empty_a", "empty_0rg")]
    WIDEN_FILES = [path("main_c_widen"), path("empty_c")]
    EXTRA_FILES = [path("extra_dict"), path("extra_plain"), path("extra_empty")]
    CASE_FILE = path("case_cols")
    SPECIAL_FILE = path("special_bin")


def total(tag: str, sql: str, ordered: bool = True) -> Tuple[str, str]:
    """`(tag, sql)`, noting for the judge that `sql`'s top-level ORDER BY, when it has one (`ordered`), is a total order."""
    if ORACLE and ordered:
        TOTAL.add(sql)
    return tag, sql


ALL_MAIN_COLS = [
    "id", "k_nn", "k_opt", "k_opt_nonull", "i32_nn", "i32_opt", "u32_nn",
    "v_small", "v_opt", "v_huge", "v_extreme", "dec_nn", "dec_opt",
    "f64_nn", "f64_opt", "f32_opt", "s_nn", "s_opt", "s_nul",
    "dt_nn", "dt_opt", "ts_nn", "ts_opt", "b_nn", "b_opt", "kind", "zero_denom",
]
WIDEN_COMMON_COLS = [
    "id", "k_nn", "k_opt", "k_opt_nonull", "i32_nn", "v_small", "v_opt",
    "dec_nn", "f64_nn", "s_nn", "kind", "zero_denom",
]
ALL_EXTRA_COLS = [
    "id", "i8_nn", "i16_nn", "i32_ext", "u8_nn", "u16_nn", "u64_nn",
    "f32_nn", "f64_inf", "dec_s", "dec_m", "dec_w", "s_weird",
    "all_null_i64", "all_null_str", "all_null_dec", "all_null_f64",
]
ALL_CASE_COLS = [
    '"id"', '"ID"', '"k"', '"K"', '"v"', '"V"', '"s"', '"S"',
    '"order"', '"select"', '"a""b"', '"x y"',
    '"__zpq_bkt"', '"__zpq_cnt"', '"__zpq_g0"', '"__zpq_p0"',
]

TRACE_RE = re.compile(
    r"^stage_plan: decision=(\S+) rule=(\S+) reason=(\S+) recognize_us=(\d+)$"
)


@dataclass
class RunResult:
    rc: int
    stdout: bytes
    stderr_clean: str
    stdout_sha: str
    err_class: str
    decision: Optional[str] = None
    rule: Optional[str] = None
    reason: Optional[str] = None
    timed_out: bool = False


def classify_err(rc: int, stderr_clean: str, timed_out: bool) -> str:
    if timed_out or rc == 124:
        return "timeout_124"
    if rc == 0:
        return "ok"
    if rc < 0 or rc >= 128:
        return f"crash_sig_{rc}"
    first_line = ""
    for line in stderr_clean.splitlines():
        s = line.strip()
        if s:
            first_line = s[:140]
            break
    if "panic:" in stderr_clean or "reached unreachable" in stderr_clean or "Segmentation fault" in stderr_clean:
        return f"panic_{rc}:{first_line}"
    if rc == 2:
        return f"refusal_2:{first_line}"
    if rc == 1:
        return f"error_1:{first_line}"
    return f"exit_{rc}:{first_line}"


def run_zpq(zpq_bin: str, sql: str, fmt: str, threads: int, rewrite_on: Optional[bool], timeout_s: int = 60) -> RunResult:
    """One query through `zpq`. `rewrite_on` forces the stage rewrites on or off; None leaves the binary's defaults."""
    env = dict(os.environ)
    env.pop("ZPQ_STAGE_REWRITE", None)
    env.pop("ZPQ_STAGE_TRACE", None)
    env["ZPQ_ENGINE"] = ENGINE
    if rewrite_on is not None:
        env["ZPQ_STAGE_REWRITE"] = "1" if rewrite_on else "0"
    if rewrite_on:
        env["ZPQ_STAGE_TRACE"] = "1"
    cmd = [zpq_bin, "query", "--query", sql, "--format", fmt, "-j", str(threads)]
    timed_out = False
    try:
        # `run` kills the child when the timeout expires, so no hung zpq outlives its cell.
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, timeout=timeout_s)
        rc = proc.returncode
        stdout = proc.stdout
        stderr_raw = proc.stderr.decode("utf-8", errors="replace")
    except subprocess.TimeoutExpired:
        timed_out = True
        rc = 124
        stdout = b""
        stderr_raw = "timeout"

    decision = None
    rule = None
    reason = None
    clean_lines = []
    for line in stderr_raw.splitlines():
        m = TRACE_RE.match(line.strip())
        if m:
            # The first trace line is the top-level decision.
            if decision is None:
                decision, rule, reason = m.group(1), m.group(2), m.group(3)
        else:
            clean_lines.append(line)
    stderr_clean = "\n".join(clean_lines)
    sha = hashlib.sha256(stdout).hexdigest()[:16]
    return RunResult(
        rc=rc,
        stdout=stdout,
        stderr_clean=stderr_clean,
        stdout_sha=sha,
        err_class=classify_err(rc, stderr_clean, timed_out),
        decision=decision,
        rule=rule,
        reason=reason,
        timed_out=timed_out,
    )


def val_key(v: Any, arrow_type: pa.DataType) -> Any:
    """A hashable key that is equal exactly when two cells hold the same value, NaN and -0.0 included."""
    if v is None:
        return ("N",)
    for check, fmt in ((pa.types.is_float64, "!d"), (pa.types.is_float32, "!f"), (pa.types.is_float16, "!e")):
        if check(arrow_type):
            v = float(v)
            if math.isnan(v):
                return ("NaN",)
            return ("F", struct.pack(fmt, v))
    return ("V", v)


def compare_arrow_tables(t_on: pa.Table, t_off: pa.Table) -> Tuple[str, str]:
    s_on = t_on.schema
    s_off = t_off.schema
    schema_diffs = []
    null_diffs = []
    if len(s_on) != len(s_off):
        return "schema_diff", f"col_count {len(s_on)} vs {len(s_off)}"
    for i in range(len(s_on)):
        f1, f2 = s_on.field(i), s_off.field(i)
        if f1.name != f2.name:
            schema_diffs.append(f"col[{i}].name {f1.name!r} vs {f2.name!r}")
        if f1.type != f2.type:
            schema_diffs.append(f"col[{i}]({f1.name}).type {f1.type} vs {f2.type}")
        if f1.nullable != f2.nullable:
            null_diffs.append(f"col[{i}]({f1.name}).nullable {f1.nullable} vs {f2.nullable}")

    if t_on.num_rows != t_off.num_rows:
        return "row_diff", f"num_rows {t_on.num_rows} vs {t_off.num_rows}" + (
            f"; schema: {schema_diffs + null_diffs}" if (schema_diffs or null_diffs) else ""
        )

    cols_on = [t_on.column(i).to_pylist() for i in range(len(s_on))]
    cols_off = [t_off.column(i).to_pylist() for i in range(len(s_off))]
    types_on = [s_on.field(i).type for i in range(len(s_on))]
    types_off = [s_off.field(i).type for i in range(len(s_off))]

    rows_on = [tuple(val_key(cols_on[c][r], types_on[c]) for c in range(len(s_on))) for r in range(t_on.num_rows)]
    rows_off = [tuple(val_key(cols_off[c][r], types_off[c]) for c in range(len(s_off))) for r in range(t_off.num_rows)]

    if rows_on != rows_off:
        if collections.Counter(rows_on) == collections.Counter(rows_off):
            return "order_diff", f"same multiset ({t_on.num_rows} rows) but different row order"
        for r in range(t_on.num_rows):
            if rows_on[r] != rows_off[r]:
                raw_on = [cols_on[c][r] for c in range(len(s_on))]
                raw_off = [cols_off[c][r] for c in range(len(s_off))]
                return "row_diff", f"first diff at row {r}: on={raw_on!r} vs off={raw_off!r}"

    if schema_diffs:
        return "schema_diff", "; ".join(schema_diffs + null_diffs)
    if null_diffs:
        return "nullability_diff", "; ".join(null_diffs)
    return "equal", ""


def strict_key(v: Any) -> Any:
    """A JSON value as a key that tells `1` from `1.0`, `true` from `1` and `-0.0` from `0.0`."""
    if isinstance(v, bool):
        return ("bool", v)
    if isinstance(v, int):
        return ("int", v)
    if isinstance(v, float):
        return ("float", "nan" if math.isnan(v) else struct.pack("!d", v))
    if isinstance(v, dict):
        return ("obj", tuple((k, strict_key(x)) for k, x in v.items()))
    if isinstance(v, list):
        return ("arr", tuple(strict_key(x) for x in v))
    return (type(v).__name__, v)


def compare_ndjson(b_on: bytes, b_off: bytes) -> Tuple[str, str]:
    """`format_diff` means the same typed values in other text; `type_diff` the same numbers in other JSON types."""
    if b_on == b_off:
        return "equal", ""
    l_on = b_on.splitlines()
    l_off = b_off.splitlines()
    if len(l_on) != len(l_off):
        return "row_diff", f"ndjson lines {len(l_on)} vs {len(l_off)}"
    try:
        j_on = [json.loads(x) for x in l_on]
        j_off = [json.loads(x) for x in l_off]
    except Exception as e:
        return "row_diff", f"ndjson bytes differ (parse err {e})"
    for a, b in zip(j_on, j_off):
        if list(a.keys()) != list(b.keys()):
            return "schema_diff", f"ndjson keys {list(a.keys())!r} vs {list(b.keys())!r}"
    k_on = [strict_key(r) for r in j_on]
    k_off = [strict_key(r) for r in j_off]
    if k_on == k_off:
        return "format_diff", f"same typed values, other text: {l_on[0][:100]!r} vs {l_off[0][:100]!r}"
    if j_on == j_off:
        return "type_diff", f"equal numbers, other JSON types: {l_on[0][:100]!r} vs {l_off[0][:100]!r}"
    if collections.Counter(k_on) == collections.Counter(k_off):
        return "order_diff", f"ndjson same multiset ({len(l_on)} rows) but different row order"
    for idx, (a, b) in enumerate(zip(k_on, k_off)):
        if a != b:
            return "row_diff", f"first diff line {idx}: on={l_on[idx][:140]!r} vs off={l_off[idx][:140]!r}"
    return "row_diff", "ndjson differ"


# Accepted classes. Each is narrow and identified by a positive check, never by the shape of the SQL alone: a cell that
# merely looks like one stays a finding.

def is_count_nullability(rule: Optional[str], kind: str, detail: str, sql: str) -> bool:
    """`count_nullability`: Rule 4 arithmetic over `count(*)` is REQUIRED where the baseline says OPTIONAL."""
    if rule != "count_only_single_partition_ntile" or kind != "nullability_diff":
        return False
    parts = [p.strip() for p in detail.split(";") if p.strip()]
    if parts and all("nullable False vs True" in p for p in parts):
        return bool(
            re.search(r"count\s*\(\s*\*\s*\)\s*[\+\-\*/%]|[\+\-\*/%]\s*count\s*\(\s*\*\s*\)|-\s*count\s*\(\s*\*\s*\)", sql, re.I)
        )
    return False


_duck = threading.local()
DUCK_SECONDS = 60
DUCKDB_VERSION = "2.0.1"  # the oracle `--oracle duckdb` is pinned to


def duck_table(sql: str, optimize: bool = True) -> Optional[pa.Table]:
    """The query's answer from DuckDB, or None when DuckDB refuses it or runs out of time (`_duck.said` has why)."""
    name = "con" if optimize else "plain_con"
    con = getattr(_duck, name, None)
    if con is None:
        con = duckdb.connect()
        setattr(_duck, name, con)
        con.execute("SET threads=1")
        con.execute("SET memory_limit='1GB'")
        if not optimize:
            con.execute("PRAGMA disable_optimizer")
    _duck.said = ""
    timer = threading.Timer(DUCK_SECONDS, con.interrupt)
    timer.start()
    try:
        res = con.execute(sql)
        return res.to_arrow_table()
    except Exception as e:
        _duck.said = str(e)
        return None
    finally:
        timer.cancel()


_TOKEN = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|[A-Za-z_][A-Za-z_0-9$]*|--[^\n]*")


def case_twin_path() -> str:
    """Where the twin of the case_cols fixture is: the fixture with every column DuckDB would fold into another spelled
    apart (`"K"` is `"K__up"`). `make_case_twin` writes it, once, before any worker thread reads it."""
    return CASE_FILE[:-len(".parquet")] + "_twin.parquet"


def make_case_twin() -> None:
    """Write the twin, replacing one an earlier run left. Called from the main thread before the workers start, so
    they only read it: nothing is built, or half built, while they are at work."""
    t = pq.read_table(CASE_FILE)
    names = t.column_names
    t = t.rename_columns([n + "__up" if n != n.lower() and n.lower() in names else n for n in names])
    pq.write_table(t, case_twin_path())


def duck_case_twin(sql: str) -> Optional[pa.Table]:
    """DuckDB's answer to a query over the case_cols fixture, from the twin: each quoted column that DuckDB would fold
    into another is renamed in the query, and back in the answer. None where a column is named unquoted, or DuckDB has no
    answer: that spelling is zpq's own rule, which DuckDB cannot settle."""
    names = pq.read_schema(CASE_FILE).names
    clash = {n for n in names if n != n.lower() and n.lower() in names}
    folded = clash | {n.lower() for n in clash}
    ok = True

    def spell(m: "re.Match") -> str:
        nonlocal ok
        tok = m.group(0)
        if tok[0] == '"' and tok[1:-1] in clash:
            return '"' + tok[1:-1] + '__up"'
        if tok[0] not in "'\"-" and tok.lower() in folded:
            # A name given to a table (`AS s`, `) s`) or a qualifier (`s.`) is not a column; any other unquoted `K` is a
            # column or an output name, by rules that are zpq's own.
            before = m.string[:m.start()].rstrip()
            alias = re.search(r"(?:\bAS|\))$", before, re.I) is not None or m.string[m.end():m.end() + 1] == "."
            ok = ok and alias
        return tok

    twin_sql = _TOKEN.sub(spell, sql.replace(CASE_FILE, case_twin_path()))
    ref = duck_table(twin_sql) if ok else None
    if ref is None:
        return None
    return ref.rename_columns([n[:-len("__up")] if n.endswith("__up") and n[:-len("__up")] in clash else n
                               for n in ref.column_names])


def canon(v: Any, floating: bool, coarse: bool = False) -> Any:
    """A cell as a key equal across the two engines' Python types. In a floating column numbers compare to 12
    digits (to 5 places when `coarse`: NDJSON cannot tell a DECIMAL that rounds from a DOUBLE), whatever Python type
    the engine printed; elsewhere they compare exactly."""
    if v is None:
        return ("N",)
    if isinstance(v, bool):
        return ("B", v)
    if floating and isinstance(v, str) and v in ("NaN", "Infinity", "-Infinity"):
        v = float(v)  # NDJSON prints a non-finite double as a string
    if isinstance(v, (int, float, decimal.Decimal)) or hasattr(v, "dtype"):
        if floating:
            v = float(v)
            if math.isnan(v) or math.isinf(v):
                return ("X", str(v))
            if coarse:
                return ("X", decimal.Decimal("%.12g" % round(v, 5)).normalize())
            return ("X", decimal.Decimal("%.12g" % v).normalize())
        # NDJSON prints a DECIMAL as a JSON float: its shortest text is the exact decimal value.
        return ("X", decimal.Decimal(repr(v) if isinstance(v, float) else v).normalize())
    if isinstance(v, (bytes, bytearray)):
        return ("Y", bytes(v))
    if isinstance(v, (datetime.datetime, datetime.date, datetime.time)):
        return ("T", v.isoformat())
    return ("S", str(v))


def answer_table(fmt: str, data: bytes) -> Tuple[Optional[List[str]], List[tuple]]:
    """The names and rows of an answer. NDJSON names a column only in a row, so a 0-row answer has None."""
    if fmt == "ndjson":
        # A number keeps its digits: a DECIMAL past 15 of them is not a Python float.
        rows = [json.loads(x, parse_float=decimal.Decimal) for x in data.splitlines()]
        return (list(rows[0].keys()) if rows else None), [tuple(r.values()) for r in rows]
    t = read_table(fmt, data)
    return t.schema.names, list(zip(*[c.to_pylist() for c in t.columns]))


def top_level_text(sql: str) -> str:
    """`sql` with every quoted string and parenthesised part blanked to spaces, so an index into it is one into `sql`."""
    out, depth, quote = [], 0, None
    for ch in sql:
        if quote:
            if ch == quote:
                quote = None
            out.append(" ")
        elif ch in "'\"":
            quote = ch
            out.append(" ")
        elif ch == "(":
            depth += 1
            out.append(" ")
        elif ch == ")":
            depth -= 1
            out.append(" ")
        else:
            out.append(ch if depth == 0 else " ")
    return "".join(out)


def top_level_keywords(sql: str) -> set:
    """`ORDER BY`, `LIMIT` and `OFFSET` outside every parenthesis and quote."""
    flat = re.sub(r"\s+", " ", top_level_text(sql).upper())
    return {k for k in ("ORDER BY", "LIMIT", "OFFSET") if re.search(r"\b%s\b" % k, flat)}


def sole_sort_key(sql: str, names: List[str]) -> Optional[int]:
    """The output column a top-level `ORDER BY k [ASC|DESC] [NULLS ..]` with that one key sorts on, else None."""
    flat = top_level_text(sql)
    m = re.search(r"\bORDER\s+BY\b", flat, re.I)
    if not m:
        return None
    cut = re.search(r"\b(LIMIT|OFFSET)\b", flat[m.end():], re.I)
    tail = sql[m.end(): m.end() + cut.start()] if cut else sql[m.end():]
    k = re.fullmatch(r'\s*("(?:[^"]|"")*"|\w+)(?:\s+(?:ASC|DESC))?(?:\s+NULLS\s+(?:FIRST|LAST))?\s*;?\s*', tail, re.I)
    if not k:
        return None
    key = k.group(1)
    key = key[1:-1].replace('""', '"') if key[:1] == '"' else key
    lowered = [n.lower() for n in names]
    return lowered.index(key.lower()) if key.lower() in lowered else None


def without_limit(sql: str) -> str:
    """`sql` without its top-level LIMIT and OFFSET, which close a query: DuckDB's whole answer to it."""
    m = re.search(r"\b(LIMIT|OFFSET)\b", top_level_text(sql), re.I)
    return sql[: m.start()] if m else sql


ORDER_SENSITIVE = {"row_number", "ntile", "lag", "lead", "first_value", "last_value", "nth_value"}
UNIQUE_KEYS = {"id", '"id"'}


def tie_risk(sql: str) -> bool:
    """Whether a window's result can depend on how rows tie, so that two correct engines may differ.

    A window whose ORDER BY has no unique key (`id`) is at risk when it numbers rows, takes a neighbour or an end of
    the frame, or runs a ROWS frame; a window with no ORDER BY at all is at risk when it numbers rows or takes one.
    The differential mode's DuckDB judge needs this; `--oracle duckdb` makes its answers deterministic at the source.
    """
    for m in re.finditer(r"(\w+)\s*\([^()]*\)\s+OVER\s*\(([^()]*)\)", sql, re.I):
        func, spec = m.group(1).lower(), m.group(2)
        order = re.search(r"\bORDER\s+BY\b(.*?)(?:\b(?:ROWS|RANGE|GROUPS)\b|$)", spec, re.I | re.S)
        sensitive = func in ORDER_SENSITIVE or re.search(r"\bROWS\b", spec, re.I) is not None
        if order is None:
            if func in ORDER_SENSITIVE:
                return True
            continue
        keys = {re.split(r"\s+", k.strip())[0].lower() for k in order.group(1).split(",") if k.strip()}
        if sensitive and not keys & UNIQUE_KEYS:
            return True
    return False


def judge_by_duckdb(sql: str, fmt: str, r_on: RunResult, r_off: RunResult) -> Tuple[str, str, str]:
    """The baseline refused and the rewrite answered, so DuckDB decides. Returns (class, severity, detail):

      corrupt output                          P1  {fmt}_corrupt_on
      DuckDB refuses, runs out of time, or reads
      the case_cols fixture (it folds case)   P2  refusal_drift_on_ok
      other column names or count             P1  {fmt}_schema_diff
      rows differ, LIMIT without ORDER BY,
      or a window whose result depends on ties  P2  refusal_drift_on_ok (either engine's rows may be right)
      rows differ                             P0  {fmt}_row_diff, or {fmt}_order_diff if only the order differs
      same names and rows                     accepted refusal_to_answer, with names and rows from DuckDB's
    """
    drift = ("refusal_drift_on_ok", "P2", f"rewrite answered (rc=0) but baseline failed ({r_off.err_class})")
    # DuckDB reads `"V"` and `"v"` as one column, so a query over the case_cols fixture goes to DuckDB on a twin of it.
    ref = duck_case_twin(sql) if CASE_FILE and CASE_FILE in sql else duck_table(sql)
    if ref is None:
        return judge_rows(sql, fmt, r_on.stdout, None, drift)
    cls, sev, detail = judge_rows(sql, fmt, r_on.stdout, ref, drift)
    return ("refusal_to_answer", "ACCEPTED", f"off={r_off.err_class}") if sev == "OK" else (cls, sev, detail)


def same_to_decimal_scale(rows: List[tuple], raw_want: List[tuple], floating: List[bool], ordered: bool) -> bool:
    """Whether zpq's rows and DuckDB's agree once DuckDB's DOUBLEs are rounded to the scale of the DECIMAL zpq answered
    with, in the columns where zpq says DECIMAL and DuckDB DOUBLE (`avg` over a DECIMAL)."""
    exps = {}
    for i, fl in enumerate(floating):
        if fl:
            for row in rows:
                if isinstance(row[i], decimal.Decimal):
                    exps[i] = row[i].as_tuple().exponent
                    break
    if not exps:
        return False

    def key(row: tuple) -> tuple:
        out = []
        for i, v in enumerate(row):
            if i in exps and v is not None and not (isinstance(v, float) and not math.isfinite(v)):
                q = decimal.Decimal(1).scaleb(exps[i])
                out.append(("X", decimal.Decimal(repr(v) if isinstance(v, float) else v).quantize(q, rounding=decimal.ROUND_HALF_UP).normalize()))
            else:
                out.append(canon(v, floating[i]))
        return tuple(out)

    try:
        a, b = [key(r) for r in rows], [key(r) for r in raw_want]
    except decimal.InvalidOperation:
        return False
    return a == b if ordered else collections.Counter(a) == collections.Counter(b)


AGGREGATES = {"count", "sum", "min", "max", "avg", "stddev", "variance", "median", "first", "last", "any_value"}


def named_by_design(names: List[str], want_names: List[str], sql: str = "") -> bool:
    """Whether the names differ only where zpq names an unaliased aggregate by its function (`COUNT`, `sum`) or by the
    call as `sql` writes it (`COUNT(*)`), and DuckDB by its own spelling of the call (`count_star()`, `sum(x)`). zpq's own
    naming is the contract, as with the rewrites off."""
    if len(names) != len(want_names):
        return False
    differing = [(g, w) for g, w in zip(names, want_names) if g != w]
    for got, want in differing:
        m = re.match(r"([a-z_]+)\(", want)
        # One call: the parenthesis its name opens closes at the end, not before.
        depth, closes_at = 0, -1
        for k in range(len(m.group(1)), len(want)) if m else ():
            depth += (want[k] == "(") - (want[k] == ")")
            if depth == 0:
                closes_at = k
                break
        fn = "" if not m or closes_at != len(want) - 1 else ("count" if m.group(1) == "count_star" else m.group(1))
        written = got.lower().startswith(fn + "(") and got.endswith(")") and got in sql
        if fn not in AGGREGATES or not (got.lower() == fn or written):
            return False
    return bool(differing)


def judge_once(sql: str, fmt: str, stdout: bytes, ref: Optional[pa.Table], drift: Tuple[str, str, str],
               settled: bool = False, strict: bool = False) -> Tuple[str, str, str]:
    """An answer against DuckDB's. Returns (class, severity, detail); severity `OK` is the same names and rows.

      corrupt output                          P1  {fmt}_corrupt_on
      DuckDB has no answer                    `drift`, the caller's P2
      other column names or count             P1  {fmt}_schema_diff; names that differ only in an unaliased
                                              aggregate's header (`COUNT` for `count_star()`): ACCEPTED
                                              header_naming_by_design
      rows equal at the scale of a DECIMAL zpq
      answers where DuckDB answers a DOUBLE     ACCEPTED decimal_vs_double (`avg` over a DECIMAL)
      rows differ                             P0  {fmt}_row_diff, or {fmt}_order_diff if only the order differs

    Rows are compared as DuckDB gives them, in order where the query's ORDER BY is total. `settled` is `--oracle duckdb`,
    whose generators make every answer deterministic: the ORDER BY of a query in `TOTAL` ends in a unique key, and a window
    that ties orders by one too. What stays open there is a LIMIT no total ORDER BY fixes: the same number of rows, each
    one of DuckDB's whole answer without the LIMIT, is ACCEPTED `unordered_limit`. Without `settled` (the differential
    mode's judge of a refusal) a LIMIT with no ORDER BY, or a window whose result depends on ties, is `drift`.
    """
    try:
        names, rows = answer_table(fmt, stdout)
    except Exception as e:
        return f"{fmt}_corrupt_on", "P1", f"the {fmt} answer does not parse: {e}"
    if ref is None:
        return drift
    want_names = ref.schema.names
    ncols = len(rows[0]) if rows else None
    renamed = False
    if (names is not None and names != want_names) or (ncols is not None and ncols != len(want_names)):
        if names is None or not named_by_design(names, want_names, sql):
            return f"{fmt}_schema_diff", "P1", f"columns {names} vs DuckDB {want_names}"
        renamed = True
    floating = [pa.types.is_floating(f.type) for f in ref.schema]
    raw_want = list(zip(*[c.to_pylist() for c in ref.columns]))
    if fmt == "ndjson":
        # NDJSON prints a DATE as days and a TIMESTAMP as a count of its unit, so Arrow and Parquet judge those columns.
        keep = [i for i, f in enumerate(ref.schema) if not pa.types.is_temporal(f.type)]
        rows = [tuple(r[i] for i in keep) for r in rows]
        raw_want = [tuple(r[i] for i in keep) for r in raw_want]
        floating = [floating[i] for i in keep]
    coarse = fmt == "ndjson" and not strict
    got = [tuple(canon(v, floating[i], coarse) for i, v in enumerate(row)) for row in rows]
    want = [tuple(canon(v, floating[i], coarse) for i, v in enumerate(row)) for row in raw_want]
    keywords = top_level_keywords(sql)
    ordered = sql in TOTAL if settled else "ORDER BY" in keywords
    if (got == want) if ordered else (collections.Counter(got) == collections.Counter(want)):
        return ("header_naming_by_design", "ACCEPTED", f"columns {names} vs DuckDB {want_names}") if renamed else ("match", "OK", "")
    if not coarse and same_to_decimal_scale(rows, raw_want, floating, ordered):
        return "decimal_vs_double", "ACCEPTED", "DECIMAL answer equals DuckDB's DOUBLE at the DECIMAL's scale"
    detail = f"rows {len(got)} vs DuckDB {len(want)}"
    if settled:
        if ("LIMIT" in keywords or "OFFSET" in keywords) and not ordered and len(got) == len(want):
            # Which rows the cut keeps is open; how many, and from where, is not.
            t = None if CASE_FILE and CASE_FILE in sql else duck_table(without_limit(sql))
            if t is None or t.num_columns != len(want_names):
                return drift
            whole = list(zip(*[c.to_pylist() for c in t.columns]))
            if fmt == "ndjson":
                whole = [tuple(r[i] for i in keep) for r in whole]
            whole = [tuple(canon(v, floating[i], coarse) for i, v in enumerate(r)) for r in whole]
            judged = [want_names[i] for i in keep] if fmt == "ndjson" else want_names
            sole = sole_sort_key(sql, judged) if "ORDER BY" in keywords else None
            # Ties leave the rows open, not the sort key: a single key's column comes out as DuckDB's, in order.
            if sole is not None and [r[sole] for r in got] != [r[sole] for r in want]:
                return f"{fmt}_row_diff", "P0", f"{detail}; the sort key's column is not DuckDB's"
            if not collections.Counter(got) - collections.Counter(whole):
                return "unordered_limit", "ACCEPTED", f"{detail}; each row is one of DuckDB's whole answer"
    elif ("LIMIT" in keywords and not ordered) or tie_risk(sql):
        return drift
    if ordered and collections.Counter(got) == collections.Counter(want):
        return f"{fmt}_order_diff", "P0", f"same rows as DuckDB, other order ({detail})"
    return f"{fmt}_row_diff", "P0", f"answer differs from DuckDB ({detail})"


AVG_CALL = re.compile(r"\bavg\(\s*(\"(?:[^\"]|\"\")*\"|\w+)\s*\)(\s*OVER\s*\([^()]*\))?", re.I)
MINMAX_CALL = re.compile(r"\b(min|max)\(\s*(\"(?:[^\"]|\"\")*\"|\w+)\s*\)(?!\s*(?:OVER|FILTER)\b)", re.I)


def decimal_avg_spelling(sql: str) -> Optional[str]:
    """`sql` with each `avg()` of a DECIMAL column cast to the type zpq documents for it, DECIMAL(q, s + q - p) with
    q = min(38, p + 4), the one value every consumer of the mean reads; None when `sql` has no such avg."""
    types: Dict[str, pa.DataType] = {}
    for path in dict.fromkeys(re.findall(r"'([^']+\.parquet)'", sql)):
        empty = duck_table(f"SELECT * FROM '{path}' LIMIT 0")
        for field in empty.schema if empty is not None else ():
            types.setdefault(field.name.lower(), field.type)
    cast = 0

    def spell(m: "re.Match[str]") -> str:
        nonlocal cast
        column = m.group(1)
        column = column[1:-1].replace('""', '"') if column[:1] == '"' else column
        t = types.get(column.lower())
        if t is None or not pa.types.is_decimal(t):
            return m.group(0)
        q = min(38, t.precision + 4)
        cast += 1
        return f"CAST({m.group(0)} AS DECIMAL({q},{t.scale + q - t.precision}))"

    other = AVG_CALL.sub(spell, sql)
    return other if cast else None


def ordered_minmax_spelling(sql: str) -> Optional[str]:
    """`sql` with each aggregate `min(x)` / `max(x)` read as the first value of `x` in order, which is how DuckDB's own
    ORDER BY places a NaN (above every number) whatever plan its min / max take; None when `sql` has none."""
    other, n = MINMAX_CALL.subn(
        lambda m: f"first({m.group(2)} ORDER BY {m.group(2)} {'ASC' if m.group(1).lower() == 'min' else 'DESC'} NULLS LAST)", sql)
    return other if n else None


def nan_explains(ref: pa.Table, other: pa.Table) -> bool:
    """Whether DuckDB's two answers differ only in columns where one of them holds a NaN."""
    for a, b in zip(ref.columns, other.columns):
        x, y = a.to_pylist(), b.to_pylist()
        if collections.Counter(map(repr, x)) == collections.Counter(map(repr, y)):
            continue
        if not any(isinstance(v, float) and math.isnan(v) for v in x + y):
            return False
    return True


def judge_rows(sql: str, fmt: str, stdout: bytes, ref: Optional[pa.Table], drift: Tuple[str, str, str],
               settled: bool = False) -> Tuple[str, str, str]:
    """`judge_once`, and where that finds other rows (`--oracle duckdb`), against DuckDB's answer to the same query
    spelled as zpq's documented behaviour reads it. The answer must then match exactly (or be a LIMIT cut of it):

      ACCEPTED avg_decimal_type   a DECIMAL `avg()` cast to zpq's documented type: what a CAST, a filter or an ORDER BY
                                  over the mean sees
      ACCEPTED nan_min_max        min / max as the first value in order, only where DuckDB's two answers differ in a
                                  NaN: its own min / max over a NaN changes with the plan
      ACCEPTED duckdb_optimizer   zpq's rows are those of DuckDB without its optimizer: 2.0.1 loses rows of a NaN
                                  partition when it pushes a QUALIFY condition down
    """
    verdict = judge_once(sql, fmt, stdout, ref, drift, settled)
    if not settled or verdict[1] != "P0" or ref is None:
        return verdict
    for cls, spelling in (("avg_decimal_type", decimal_avg_spelling), ("nan_min_max", ordered_minmax_spelling)):
        other = spelling(sql)
        answer = duck_table(other) if other is not None else None
        if answer is None or answer.num_columns != ref.num_columns:
            continue
        answer = answer.rename_columns(ref.schema.names)
        if cls == "nan_min_max" and not nan_explains(ref, answer):
            continue
        if sql in TOTAL:
            TOTAL.add(other)
        found = judge_once(other, fmt, stdout, answer, drift, settled, strict=True)[0]
        if found in ("match", "header_naming_by_design", "unordered_limit"):
            return cls, "ACCEPTED", f"matches DuckDB's answer to the same query as zpq reads it ({found})"
    plain = duck_table(sql, optimize=False) if re.search(r"\bQUALIFY\b", sql, re.I) else None
    if plain is not None and judge_once(sql, fmt, stdout, plain, drift, settled, strict=True)[0] == "match":
        return "duckdb_optimizer", "ACCEPTED", "matches DuckDB without its optimizer"
    return verdict


def crashed(r: RunResult) -> bool:
    return r.timed_out or r.rc < 0 or r.rc >= 128 or r.err_class.startswith("panic_")


def compare_cell(sql: str, fmt: str, r_on: RunResult, r_off: RunResult) -> Tuple[str, str, str]:
    """Returns (class, severity, detail). Severity `OK` is a match, `ACCEPTED` a named accepted class."""
    if crashed(r_on):
        return "crash_on", "P1", f"rewrite side crashed or timed out: {r_on.err_class} (baseline={r_off.err_class})"
    if crashed(r_off):
        return "crash_off", "P1", f"baseline crashed or timed out: {r_off.err_class} (rewrite={r_on.err_class})"

    if r_on.rc != r_off.rc:
        if r_on.rc == 0:
            return judge_by_duckdb(sql, fmt, r_on, r_off)
        if r_off.rc == 0:
            return "regression_on_fail", "P2", f"rewrite failed ({r_on.err_class}) but baseline answered (rc=0)"
        return "exit_class_diff", "P2", f"both failed with different rc: on={r_on.err_class} vs off={r_off.err_class}"

    if r_on.rc != 0:
        return "match", "OK", ""

    if fmt == "ndjson":
        if r_on.stdout == r_off.stdout:
            return "match", "OK", ""
        kind, detail = compare_ndjson(r_on.stdout, r_off.stdout)
        if kind == "format_diff":
            return "literal_format", "ACCEPTED", detail
        if kind in ("schema_diff", "type_diff"):
            return f"ndjson_{kind}", "P1", detail
        return f"ndjson_{kind}", "P0", detail

    # Arrow and Parquet: the logical table plus schema, never the container bytes.
    try:
        t_on = read_table(fmt, r_on.stdout)
    except Exception as e:
        return f"{fmt}_corrupt_on", "P1", f"pyarrow failed reading the rewrite's {fmt}: {e}"
    try:
        t_off = read_table(fmt, r_off.stdout)
    except Exception as e:
        return f"{fmt}_corrupt_off", "P1", f"pyarrow failed reading the baseline's {fmt}: {e}"
    kind, detail = compare_arrow_tables(t_on, t_off)
    if kind == "equal":
        return "match", "OK", ""
    if is_count_nullability(r_on.rule, kind, detail, sql):
        return "count_nullability", "ACCEPTED", detail
    if kind in ("schema_diff", "nullability_diff"):
        return f"{fmt}_{kind}", "P1", detail
    return f"{fmt}_{kind}", "P0", detail


def read_table(fmt: str, data: bytes) -> pa.Table:
    if fmt == "arrow":
        return pa_ipc.open_stream(pa.BufferReader(data)).read_all()
    return pq.read_table(pa.BufferReader(data))


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------

def col_kind_of(c: str) -> str:
    cl = c.strip('"').lower()
    if cl.startswith("s_") or cl in ("s", "kind", "select", "all_null_str"):
        return "str"
    if cl.startswith("f64") or cl.startswith("f32") or cl == "all_null_f64":
        return "float"
    if cl.startswith("b_"):
        return "bool"
    if cl.startswith("dt_"):
        return "date"
    if cl.startswith("ts_"):
        return "ts"
    if cl.startswith("dec_") or cl == "all_null_dec":
        return "dec"
    return "int"


def rand_lit(rng: random.Random, kind: Optional[str] = None) -> str:
    if kind is None:
        kind = rng.choice(["int", "neg_int", "dec", "exp", "str", "bool", "null", "double_neg", "plus"])
    if kind == "int":
        return str(rng.choice([0, 1, 2, 3, 5, 7, 10, 42, 100, 9999999]))
    if kind == "neg_int":
        return str(rng.choice([-1, -2, -5, -10, -100]))
    if kind == "dec":
        return rng.choice(["0.00", "1.50", "-1.50", "2.000", "10.25", "999999999999.50"])
    if kind == "exp":
        return rng.choice(["1e2", "1.5e1", "2.5e-1", "-1e0"])
    if kind == "str":
        return rng.choice(["''", "'a'", "'b'", "'A'", "'it''s'", "'shared_prefix_'", "'x'", "'café'"])
    if kind == "bool":
        return rng.choice(["TRUE", "FALSE"])
    if kind == "null":
        return "NULL"
    if kind == "double_neg":
        return rng.choice(["- -1", "- -1.50", "-(-2)"])
    if kind == "plus":
        return rng.choice(["+1", "+0", "+2"])
    return "1"


def make_pred(rng: random.Random, col: str, col_kind: str) -> str:
    ops = ["=", "<>", "<", "<=", ">", ">=", "IN", "IS_NULL", "IS_NOT_NULL", "NOT"]
    ops += ["BETWEEN", "MOD", "LIKE", "CASE", "COALESCE", "CONST"]
    op = rng.choice(ops)
    if op == "CONST":
        # A predicate that reads no column: a rewrite may push it below a window or fold it into a branch.
        return rng.choice(["1 = 2", "1 = 1", "'a' = 'b'", "1 < 0", "NULL IS NOT NULL"])
    if col_kind == "str":
        if op == "LIKE":
            pat = rng.choice(["'a%'", "'shared%'", "''", "'%1'", "'it''%'"])
            return f"{col} LIKE {pat}"
        if op == "IN":
            return f"{col} IN ('', 'a', 'b', 'it''s', 'café')"
        if op == "BETWEEN":
            return f"{col} BETWEEN '' AND 'm'"
        if op == "IS_NULL":
            return f"{col} IS NULL"
        if op == "IS_NOT_NULL":
            return f"{col} IS NOT NULL"
        if op == "NOT":
            return f"NOT ({col} = 'a')"
        if op == "COALESCE":
            return f"COALESCE({col}, 'z') <> ''"
        cmp_op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
        rhs_s = rng.choice(["''", "'a'", "'b'", "'it''s'", "'A'", "'café'"])
        return f"{col} {cmp_op} {rhs_s}"
    if col_kind == "float":
        if op == "IS_NULL":
            return f"{col} IS NULL"
        if op == "IS_NOT_NULL":
            return f"{col} IS NOT NULL"
        if op == "NOT":
            return f"NOT ({col} = 0.0)"
        cmp_op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
        return f"{col} {cmp_op} {rng.choice(['0.0', '-0.0', '1.5', '-1.5', '2.0'])}"
    if col_kind == "bool":
        return rng.choice([f"{col} = TRUE", f"{col} = FALSE", f"{col} IS NULL", f"{col} IS NOT NULL", f"NOT {col}"])
    if col_kind in ("date", "ts"):
        if op == "IS_NULL":
            return f"{col} IS NULL"
        if col_kind == "date" and rng.random() < 0.5:
            return f"{col} {rng.choice(['=', '<', '>='])} DATE '2024-01-15'"
        return f"{col} IS NOT NULL"
    # numeric
    if op == "IN":
        vals = ", ".join(str(rng.choice([-2, -1, 0, 1, 2, 3, 5])) for _ in range(rng.randint(1, 3)))
        if rng.random() < 0.2:
            vals += ", NULL"
        neg = "NOT " if rng.random() < 0.3 else ""
        return f"{col} {neg}IN ({vals})"
    if op == "BETWEEN":
        lo = rng.choice([-3, -1, 0, 1])
        hi = lo + rng.choice([0, 2, 5, 50])
        neg = "NOT " if rng.random() < 0.25 else ""
        return f"{col} {neg}BETWEEN {lo} AND {hi}"
    if op == "IS_NULL":
        return f"{col} IS NULL"
    if op == "IS_NOT_NULL":
        return f"{col} IS NOT NULL"
    if op == "MOD" and col_kind == "int":
        d = rng.choice([2, 3, 5, 0, -1])
        return f"{col} % {d} = {rng.choice([-1, 0, 1])}"
    if op == "NOT":
        return f"NOT ({col} = {rng.choice([-1, 0, 1, 2])})"
    if op == "CASE":
        return f"(CASE WHEN {col} > 0 THEN 1 ELSE 0 END) = {rng.choice([0, 1])}"
    if op == "COALESCE":
        return f"COALESCE({col}, -99) >= {rng.choice([-99, 0, 1])}"
    cmp_op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
    rhs = rng.choice(["-2", "-1", "0", "1", "2", "3", "10", "50"])
    if rng.random() < 0.06:
        rhs = rand_lit(rng, rng.choice(["dec", "exp", "double_neg", "plus"]))
    return f"{col} {cmp_op} {rhs}"


def wrap_envelope(rng: random.Random, inner: str, outer_sel: str, outer_where: str = "", outer_tail: str = "") -> str:
    use_cte = rng.random() < 0.5
    alias = rng.choice(["", " s", " AS u", ' AS "Sub"', " AS w"])
    wh = f" WHERE {outer_where}" if outer_where else ""
    if use_cte:
        cname = rng.choice(["c", "w", "u", '"Cte"', '"select"'])
        sub_al = rng.choice(["", " AS s", ' AS "T"']) if rng.random() < 0.35 else ""
        return f"WITH {cname} AS ({inner}) SELECT {outer_sel} FROM {cname}{sub_al}{wh}{outer_tail}"
    return f"SELECT {outer_sel} FROM ({inner}){alias}{wh}{outer_tail}"


def rand_win_call(rng: random.Random, part_cols: List[str], ord_cols: List[str], val_cols: List[str], allow_frame: bool = True) -> str:
    fn = rng.choice([
        "row_number", "rank", "dense_rank", "ntile",
        "sum", "count", "min", "max", "avg",
        "lag", "lead", "first_value", "last_value", "nth_value",
        "percent_rank", "cume_dist",
    ])
    if fn in ("row_number", "rank", "dense_rank", "percent_rank", "cume_dist"):
        call = f"{fn}()"
    elif fn == "ntile":
        call = f"ntile({rng.choice([1, 2, 3, 4, 7])})"
    elif fn == "count":
        call = rng.choice(["count(*)", f"count({rng.choice(val_cols)})"])
    elif fn in ("sum", "avg"):
        call = f"{fn}({rng.choice(val_cols)})"
    elif fn in ("lag", "lead"):
        vc = rng.choice(val_cols)
        r = rng.random()
        if r < 0.3:
            call = f"{fn}({vc}, {rng.choice([1, 2])}, {rng.choice(['NULL', '0', '-1'])})"
        elif r < 0.6:
            call = f"{fn}({vc}, {rng.choice([1, 2])})"
        else:
            call = f"{fn}({vc})"
    elif fn == "nth_value":
        call = f"nth_value({rng.choice(val_cols)}, {rng.choice([1, 2])})"
    else:
        call = f"{fn}({rng.choice(val_cols)})"

    parts = []
    if part_cols:
        parts.append("PARTITION BY " + ", ".join(part_cols))
    oterms = []
    for oc in ord_cols:
        d = rng.choice(["", " ASC", " DESC"])
        nl = rng.choice(["", " NULLS FIRST", " NULLS LAST"]) if rng.random() < 0.25 else ""
        oterms.append(f"{oc}{d}{nl}")
    frame = ""
    if allow_frame and fn in ("sum", "count", "min", "max", "avg", "first_value", "last_value", "nth_value") and rng.random() < 0.35:
        frame = rng.choice([
            "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
            "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
            "ROWS UNBOUNDED PRECEDING",
        ])
    if ORACLE and (fn in ORDER_SENSITIVE or frame.startswith("ROWS")) and "id" not in ord_cols:
        # Which of tied rows a numbering, a neighbour, an end of the frame or a ROWS frame takes is open: `id` closes it.
        # Now and then it is the only key, as a rule's own shape (a prefix, an NTILE) is.
        oterms = ["id" + rng.choice(["", " ASC", " DESC"])] if rng.random() < 0.3 else oterms + ["id"]
    if oterms:
        parts.append("ORDER BY " + ", ".join(oterms))
    if frame:
        parts.append(frame)
    return f"{call} OVER ({' '.join(parts)})"


def pick_table_and_cols(rng: random.Random):
    r = rng.random()
    if r < 0.16:
        return CASE_FILE, ['"k"', '"K"', '"order"', '"a""b"', '"s"', '"S"'], ['"id"', '"ID"', '"v"', '"V"'], ['"v"', '"V"', '"order"'], "case"
    if r < 0.36:
        return rng.choice(EXTRA_FILES), ["i8_nn", "i16_nn", "i32_ext", "u8_nn", "u64_nn", "f32_nn", "f64_inf", "s_weird", "all_null_i64"], ["id", "i8_nn", "i16_nn"], ["i8_nn", "i16_nn", "dec_s", "dec_m", "f32_nn", "all_null_i64"], "extra"
    return rng.choice(MAIN_FILES), ["k_nn", "k_opt", "k_opt_nonull", "i32_nn", "s_nn", "b_nn", "f64_nn", "dt_nn"], ["id", "v_small", "s_nn", "k_opt"], ["v_small", "v_opt", "i32_nn", "k_nn", "dec_nn", "f64_opt", "v_extreme"], "main"


def gen_rule1_derived(rng: random.Random) -> Tuple[str, str]:
    fpath, p_pool, o_pool, v_pool, tkind = pick_table_and_cols(rng)
    pcols = rng.sample(p_pool, rng.randint(1, 2))
    ocols = [rng.choice(o_pool)]
    p0 = pcols[0]

    use_part_expr = tkind == "main" and col_kind_of(p0) == "int" and rng.random() < 0.12
    if use_part_expr:
        p0_expr = rng.choice([f"{p0} % 3", f"COALESCE({p0}, -1)", "1"])
        p0_out = rng.choice(["p_key", '"Part"'])
        inner_items = [f"{p0_expr} AS {p0_out}"]
        part_target = p0_expr
    else:
        p0_out = p0
        if rng.random() < 0.3:
            p0_out = rng.choice(["pk0", '"PartKey"', '"p""k"'])
            inner_items = [f"{p0} AS {p0_out}"]
        else:
            inner_items = [p0]
        part_target = p0
    out_names = [p0_out]

    extra_col = ocols[0]
    if extra_col.strip('"').lower() != p0_out.strip('"').lower():
        inner_items.append(extra_col)
        out_names.append(extra_col)
    if len(pcols) > 1 and pcols[1].strip('"').lower() not in {x.strip('"').lower() for x in out_names}:
        inner_items.append(pcols[1])
        out_names.append(pcols[1])

    n_wins = rng.choice([1, 1, 2])
    win_aliases = []
    for wi in range(n_wins):
        w_parts = [part_target] + (pcols[1:] if wi == 0 and len(pcols) > 1 and not use_part_expr else [])
        w_call = rand_win_call(rng, w_parts, ocols, v_pool)
        wa = f"w{wi}" if rng.random() < 0.7 else rng.choice(['"rn"', '"Rank"', '"w""0"'])
        if wa.strip('"').lower() in {x.strip('"').lower() for x in out_names}:
            wa = f"win_{wi}"
        inner_items.append(f"{w_call} AS {wa}")
        out_names.append(wa)
        win_aliases.append(wa)

    in_where = ""
    if rng.random() < 0.4:
        wc = rng.choice([p0, ocols[0]])
        p1 = make_pred(rng, wc, col_kind_of(wc))
        if rng.random() < 0.25:
            p2 = make_pred(rng, ocols[0], col_kind_of(ocols[0]))
            in_where = f" WHERE ({p1} OR {p2})"
        else:
            in_where = f" WHERE {p1}"

    if ORACLE and tkind != "case" and "id" not in {x.strip('"').lower() for x in inner_items}:
        inner_items.append("id")  # the derived table keeps the unique key the outer ORDER BY ends in
    inner = f"SELECT {', '.join(inner_items)} FROM '{fpath}'{in_where}"

    p_kind = "int" if use_part_expr else col_kind_of(p0)
    conjs = [make_pred(rng, p0_out, p_kind)]
    if rng.random() < 0.55:
        conjs.append(f"{win_aliases[0]} <= {rng.choice([1, 2, 3, 5])}")
    if rng.random() < 0.25:
        c2 = make_pred(rng, p0_out, p_kind)
        conjs[0] = f"({conjs[0]} OR {c2})" if rng.random() < 0.5 else conjs[0]
        if rng.random() < 0.5:
            conjs.append(c2)
    outer_where = " AND ".join(conjs)

    if rng.random() < 0.05 and len(out_names) >= 2:
        outer_sel = f"{out_names[0]} AS {out_names[1]}, {out_names[1]} AS {out_names[0]}"
        if len(out_names) > 2:
            outer_sel += ", " + ", ".join(out_names[2:])
    elif rng.random() < 0.18:
        outer_sel = ", ".join(out_names) + f", CAST({win_aliases[0]} AS DOUBLE) AS w_dbl"
    else:
        outer_sel = ", ".join(out_names)

    tail = ""
    ordered = rng.random() < 0.8
    if ordered:
        ord_items = [f"{out_names[0]} {rng.choice(['ASC', 'DESC'])}"]
        if len(out_names) > 1:
            ord_items.append(f"{out_names[1]} ASC")
        ord_items.append(f"{win_aliases[0]} ASC")
        if ORACLE and tkind != "case":
            ord_items.append("id")
        tail += " ORDER BY " + ", ".join(ord_items)
    if rng.random() < 0.45:
        tail += f" LIMIT {rng.choice([0, 1, 5, 10])}"
        if rng.random() < 0.35:
            tail += f" OFFSET {rng.choice([0, 1, 3])}"

    return total("gen_r1_derived", wrap_envelope(rng, inner, outer_sel, outer_where, tail), ordered and tkind != "case")


def gen_rule1_qualify(rng: random.Random) -> Tuple[str, str]:
    fpath, p_pool, o_pool, v_pool, tkind = pick_table_and_cols(rng)
    p0 = rng.choice(p_pool)
    o0 = rng.choice(o_pool)

    use_inline = rng.random() < 0.3
    sel_items = [p0]
    if o0.strip('"').lower() != p0.strip('"').lower():
        sel_items.append(o0)
    win1 = rand_win_call(rng, [p0], [o0], v_pool)
    w_alias = rng.choice(["rn", '"rn"', '"Rank"'])
    if not use_inline:
        sel_items.append(f"{win1} AS {w_alias}")
    if rng.random() < 0.35:
        win2 = rand_win_call(rng, [p0], [o0], v_pool)
        sel_items.append(f"{win2} AS w2")

    in_where = ""
    if rng.random() < 0.35:
        in_where = f" WHERE {make_pred(rng, o0, col_kind_of(o0))}"

    p_pred = make_pred(rng, p0, col_kind_of(p0))
    if use_inline:
        q_conjs = [f"{win1} <= {rng.choice([1, 2, 3])}", p_pred]
    else:
        q_conjs = [f"{w_alias} <= {rng.choice([1, 2, 3])}", p_pred] if rng.random() < 0.8 else [p_pred]
    rng.shuffle(q_conjs)
    qualify = " AND ".join(q_conjs)

    tail = ""
    ordered = rng.random() < 0.8
    if ordered:
        if not use_inline and rng.random() < 0.35:
            tail += f" ORDER BY {w_alias} {rng.choice(['ASC', 'DESC'])}, {p0}, {o0}"
        else:
            tail += f" ORDER BY {p0} {rng.choice(['ASC', 'DESC'])}, {o0}"
        if ORACLE and tkind != "case":
            tail += ", id"
    if rng.random() < 0.45:
        tail += f" LIMIT {rng.choice([0, 1, 5, 10])}"
        if rng.random() < 0.3:
            tail += f" OFFSET {rng.choice([1, 2])}"

    semi = ";" if rng.random() < 0.1 else ""
    cmt = "/* q */ " if rng.random() < 0.1 else ""
    return total("gen_r1_qualify", f"{cmt}SELECT {', '.join(sel_items)} FROM '{fpath}'{in_where} QUALIFY {qualify}{tail}{semi}", ordered and tkind != "case")


def gen_rule2_union(rng: random.Random) -> Tuple[str, str]:
    n_branches = rng.choice([2, 2, 2, 3, 4])
    r = rng.random()
    if r < 0.15:
        files = [CASE_FILE for _ in range(n_branches)]
        gb_pool = ['"k"', '"K"', '"order"', '"s"']
        agg_pool = ['"v"', '"V"', '"order"', '"a""b"']
    elif r < 0.35:
        files = [rng.choice(EXTRA_FILES) for _ in range(n_branches)]
        gb_pool = ["i8_nn", "i16_nn", "u8_nn", "s_weird", "all_null_i64"]
        agg_pool = ["i8_nn", "i16_nn", "i32_ext", "u64_nn", "f32_nn", "f64_inf", "dec_s", "dec_m", "dec_w", "all_null_i64", "all_null_dec", "all_null_str"]
    elif r < 0.50:
        files = [rng.choice(MAIN_FILES), rng.choice(WIDEN_FILES)] + [rng.choice(MAIN_FILES + WIDEN_FILES) for _ in range(n_branches - 2)]
        gb_pool = ["k_nn", "k_opt", "k_opt_nonull", "s_nn", "kind"]
        agg_pool = ["v_small", "v_opt", "i32_nn", "dec_nn", "f64_nn", "s_nn"]
    else:
        files = [rng.choice(MAIN_FILES) for _ in range(n_branches)]
        gb_pool = ["k_nn", "k_opt", "k_opt_nonull", "i32_nn", "s_nn", "b_nn", "kind", "dt_nn"]
        agg_pool = ["v_small", "v_opt", "i32_nn", "i32_opt", "dec_nn", "dec_opt", "v_huge", "f64_opt", "s_nn", "dt_opt", "ts_opt", "b_opt", "u32_nn"]

    tag_kind = rng.choice(["str", "int", "neg_int", "float", "dup_near_miss"])
    if tag_kind == "str":
        tags = [f"'br_{i}'" for i in range(n_branches)]
        if rng.random() < 0.2:
            tags[0] = "''"
            tags[1] = "'it''s'"
    elif tag_kind == "int":
        tags = [str(i + 1) for i in range(n_branches)]
    elif tag_kind == "neg_int":
        tags = [str(-(i + 1)) for i in range(n_branches)]
    elif tag_kind == "float":
        tags = [f"{i + 1}.5" for i in range(n_branches)]
    else:
        tags = rng.choice([["1", "01"], ["NULL", "'b'"], ["1", "'1'"], ["TRUE", "FALSE"]])
        tags = (tags + ["'e1'", "'e2'"])[:n_branches]

    tag_name = rng.choice(["tag", "src", "kind", '"Tag"', '"order"', '"__zpq_g0"'])
    n_non_tag_gb = rng.choice([0, 0, 1, 1, 2])
    gks: List[str] = []
    used_l = {tag_name.strip('"').lower()}
    for c in rng.sample(gb_pool, min(len(gb_pool), n_non_tag_gb + 2)):
        if len(gks) >= n_non_tag_gb:
            break
        if c.strip('"').lower() not in used_l:
            gks.append(c)
            used_l.add(c.strip('"').lower())

    val_col = rng.choice(agg_pool)
    if val_col.strip('"').lower() in used_l:
        val_col = "id"

    tag_pos_last = rng.random() < 0.25
    use_mod_gk = len(gks) == 1 and col_kind_of(gks[0]) == "int" and rng.random() < 0.15
    branches = []
    for bi in range(n_branches):
        tag_item = f"{tags[bi]} AS {tag_name}"
        gk_items = [f"{gks[0]} % 3 AS gkey"] if use_mod_gk else list(gks)
        val_item = f"NULL AS {val_col}" if (rng.random() < 0.04) else val_col
        b_items = (gk_items + [val_item, tag_item]) if tag_pos_last else ([tag_item] + gk_items + [val_item])
        bw = ""
        if rng.random() < 0.35:
            wc = gks[0] if gks else "id"
            bw = f" WHERE {make_pred(rng, wc, col_kind_of(wc))}"
        branches.append(f"SELECT {', '.join(b_items)} FROM '{files[bi]}'{bw}")

    gk_outs = ["gkey"] if use_mod_gk else list(gks)
    inner = " UNION ALL ".join(branches)

    outer_where = ""
    if rng.random() < 0.25:
        if rng.random() < 0.4:
            outer_where = rng.choice([f"{tag_name} = {tags[0]}", f"{tag_name} <> {tags[0]}"])
        elif gk_outs and not use_mod_gk:
            outer_where = make_pred(rng, gk_outs[0], col_kind_of(gks[0]))
        else:
            outer_where = make_pred(rng, val_col, col_kind_of(val_col))

    agg_specs = []
    agg_aliases = []
    chosen_aggs = rng.sample(["count_star", "count_col", "sum", "min", "max"], rng.randint(1, 3))
    for ai, ak in enumerate(chosen_aggs):
        al = rng.choice([f"agg{ai}", f'"Agg{ai}"', '"order"' if ai == 0 else f"m{ai}"])
        if al.strip('"').lower() in (used_l | {g.strip('"').lower() for g in gk_outs} | {a[1].strip('"').lower() for a in agg_aliases}):
            al = f"agg_{ai}"
        if ak == "count_star":
            agg_specs.append(f"COUNT(*) AS {al}")
        elif ak == "count_col":
            agg_specs.append(f"COUNT({val_col}) AS {al}")
        elif ak == "sum":
            agg_specs.append(f"SUM({val_col}) AS {al}")
        elif ak == "min":
            agg_specs.append(f"MIN({val_col}) AS {al}")
        elif ak == "max":
            agg_specs.append(f"MAX({val_col}) AS {al}")
        agg_aliases.append((ak, al))

    gb_cols = ([tag_name] + gk_outs) if rng.random() < 0.7 else (gk_outs + [tag_name])
    proj_gb = gb_cols if rng.random() < 0.85 else gk_outs
    outer_sel = ", ".join(proj_gb + agg_specs)
    tail = f" GROUP BY {', '.join(gb_cols)}"

    if rng.random() < 0.4:
        h_parts = []
        if rng.random() < 0.7:
            h_parts.append(f"COUNT(*) > {rng.choice([0, 1, 5, 20])}")
        if rng.random() < 0.35 and col_kind_of(val_col) in ("int", "dec"):
            h_parts.append(f"SUM({val_col}) >= {rng.choice([-100, 0, 10])}")
        if rng.random() < 0.2:
            h_parts.append(f"{tag_name} = {tags[0]}")
        if h_parts:
            tail += " HAVING " + " AND ".join(h_parts)

    ordered = rng.random() < 0.85
    if ordered:
        ord_parts = []
        if rng.random() < 0.45:
            ord_parts.append(f"{agg_aliases[0][1]} {rng.choice(['ASC', 'DESC'])}")
        for gc in gb_cols:
            d = rng.choice(["ASC", "DESC"])
            nl = rng.choice(["", " NULLS FIRST", " NULLS LAST"]) if rng.random() < 0.25 else ""
            ord_parts.append(f"{gc} {d}{nl}")
        tail += " ORDER BY " + ", ".join(ord_parts)
    if rng.random() < 0.45:
        tail += f" LIMIT {rng.choice([0, 1, 3, 8, 20])}"
        if rng.random() < 0.4:
            tail += f" OFFSET {rng.choice([0, 1, 2, 5])}"

    return total("gen_r2_union", wrap_envelope(rng, inner, outer_sel, outer_where, tail), ordered)


def gen_rule3_prefix(rng: random.Random) -> Tuple[str, str]:
    r = rng.random()
    if r < 0.16:
        fpath = CASE_FILE
        lead = rng.choice(['"id"', '"ID"', '"k"', '"K"', '"order"', '"a""b"', '"s"'])
        tie = rng.choice(['"id"', '"ID"', '"v"', '"V"'])
        vcols = ['"v"', '"V"', '"order"']
    elif r < 0.38:
        fpath = rng.choice(EXTRA_FILES)
        lead = rng.choice(["id", "i8_nn", "i16_nn", "i32_ext", "s_weird"])
        tie = rng.choice(["id", "i8_nn", "i16_nn"])
        vcols = ["i8_nn", "i16_nn", "id"]
    else:
        fpath = rng.choice(MAIN_FILES)
        lead_pool = ["id", "k_nn", "k_opt_nonull", "i32_nn", "v_small", "v_extreme", "s_nn"]
        lead_pool.append("s_nul")
        lead = rng.choice(lead_pool)
        tie = rng.choice(["id", "v_small", "i32_nn"])
        vcols = ["v_small", "v_opt", "i32_nn", "k_nn"]

    lead_desc = rng.random() < 0.5
    dir_s = "DESC" if lead_desc else "ASC"
    wrapped = rng.random() < 0.5
    partitioned = rng.random() < 0.55

    if partitioned:
        win = rand_win_call(rng, [lead], [tie], vcols, allow_frame=True)
    else:
        fn = rng.choice(["row_number", "rank", "dense_rank", "first_value", "lag", "sum", "count", "min", "max"])
        if fn in ("row_number", "rank", "dense_rank"):
            call = f"{fn}()"
        elif fn == "count":
            call = rng.choice(["count(*)", f"count({rng.choice(vcols)})"])
        elif fn == "lag":
            call = rng.choice([f"lag({rng.choice(vcols)})", f"lag({rng.choice(vcols)}, 2, -1)"])
        else:
            call = f"{fn}({rng.choice(vcols)})"
        frame = ""
        if fn in ("sum", "count", "min", "max") and rng.random() < 0.45:
            frame = " " + rng.choice([
                "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                "RANGE BETWEEN CURRENT ROW AND CURRENT ROW",
                "ROWS UNBOUNDED PRECEDING",
            ])
        ord_clause = f"{lead} {dir_s}" + (f", {tie} ASC" if tie != lead and rng.random() < 0.7 else "")
        if ORACLE and (fn in ORDER_SENSITIVE or "ROWS" in frame) and not re.search(r"\bid\b", ord_clause):
            ord_clause += ", id"
        win = f"{call} OVER (ORDER BY {ord_clause}{frame})"

    in_where = ""
    if rng.random() < 0.4:
        in_where = f" WHERE {make_pred(rng, tie, col_kind_of(tie))}"

    w_alias = rng.choice(["w1", '"rn"', '"Rank"'])
    sel_cols = [lead] + ([tie] if tie != lead else []) + [f"{win} AS {w_alias}"]
    unique = ORACLE and fpath != CASE_FILE and "id" not in (lead, tie)  # a key the ORDER BY ends in
    if rng.random() < 0.25 and partitioned:
        win2 = rand_win_call(rng, [lead], [tie], vcols, allow_frame=False)
        sel_cols.append(f"{win2} AS w2")

    lim = rng.choice([1, 3, 5, 10, 25])
    off = rng.choice([0, 0, 1, 3, 20, 200])
    lim_s = f" LIMIT {lim}" + (f" OFFSET {off}" if off > 0 else "")
    nl_s = rng.choice(["", " NULLS FIRST", " NULLS LAST"]) if rng.random() < 0.2 else ""

    # The prefix rule's own shape, ORDER BY the lead alone, stays in; its LIMIT cut is checked by what it must hold.
    lead_only = rng.random() < 0.18
    if lead_only:
        ord_tail = f" ORDER BY {lead} {dir_s}{nl_s}{lim_s}"
    else:
        ord_tail = f" ORDER BY {lead} {dir_s}{nl_s}" + (f", {tie} ASC" if tie != lead else "") + f", {w_alias} ASC"
        if unique:
            ord_tail += ", id"
        ord_tail += lim_s
    is_total = ORACLE and fpath != CASE_FILE and (not lead_only) and ("id" in (lead, tie) or unique)
    if wrapped:
        if unique and not lead_only:
            sel_cols.insert(0, "id")
        inner = f"SELECT {', '.join(sel_cols)} FROM '{fpath}'{in_where}"
        out_cols = [lead] + ([tie] if tie != lead else []) + [w_alias]
        return total("gen_r3_wrapped", wrap_envelope(rng, inner, ", ".join(out_cols), "", ord_tail), is_total)
    return total("gen_r3_bare", f"SELECT {', '.join(sel_cols)} FROM '{fpath}'{in_where}{ord_tail}", is_total)


def gen_rule4_ntile(rng: random.Random) -> Tuple[str, str]:
    r = rng.random()
    if r < 0.15:
        fpath = CASE_FILE
        ord_col = rng.choice(['"id"', '"ID"', '"k"', '"K"', '"order"'])
        wc = '"k"'
    elif r < 0.35:
        fpath = rng.choice(EXTRA_FILES)
        ord_col = rng.choice(["id", "i8_nn", "u64_nn", "f64_inf", "dec_w", "s_weird", "all_null_i64"])
        wc = "i8_nn"
    else:
        fpath = rng.choice(MAIN_FILES)
        ord_col = rng.choice(["id", "k_nn", "k_opt", "s_nn", "f64_opt", "dec_opt", "dt_opt", "ts_opt", "b_opt", "u32_nn"])
        wc = rng.choice(["k_nn", "id", "v_small", "s_nn"])

    buckets = rng.choice([1, 2, 3, 4, 7, 13, 64, 120, 121, 500, 100000, 2147483648])
    b_alias = rng.choice(["bkt", "tile_b", '"Bucket"', '"__zpq_bkt"', "k_nn"])
    dir_s = rng.choice(["", " ASC", " DESC"])
    nl_s = rng.choice(["", " NULLS FIRST", " NULLS LAST"]) if rng.random() < 0.25 else ""

    in_where = ""
    if rng.random() < 0.45:
        in_where = f" WHERE {make_pred(rng, wc, col_kind_of(wc))}"

    inner = f"SELECT NTILE({buckets}) OVER (ORDER BY {ord_col}{dir_s}{nl_s}) AS {b_alias} FROM '{fpath}'{in_where}"

    outer_where = ""
    if rng.random() < 0.45:
        outer_where = make_pred(rng, b_alias, "int")

    cnt_alias = rng.choice(["n", '"cnt"'])
    sel_items = []
    if rng.random() < 0.85:
        sel_items.append(rng.choice([b_alias, f'{b_alias} AS "b_out"']))
    sel_items.append(f"COUNT(*) AS {cnt_alias}")
    if rng.random() < 0.2:
        sel_items.append(rng.choice([
            "COUNT(*) + 1 AS c_plus",
            "COUNT(*) * 2 AS c_mul",
            "COUNT(*) % 3 AS c_mod",
            f"{b_alias} + COUNT(*) AS b_plus_c",
        ]))

    tail = f" GROUP BY {b_alias}"
    if rng.random() < 0.45:
        tail += f" HAVING COUNT(*) {rng.choice(['>', '>=', '<', '=', '<>'])} {rng.choice(['0', '1', '5', '15', '100', '2'])}"
    ordered = rng.random() < 0.85
    if ordered:
        o_first = rng.choice([cnt_alias, b_alias])
        tail += f" ORDER BY {o_first} {rng.choice(['ASC', 'DESC'])}"
        if o_first != b_alias:
            tail += f", {b_alias} ASC"
    if rng.random() < 0.45:
        tail += f" LIMIT {rng.choice([0, 1, 3, 10])}"
        if rng.random() < 0.4:
            tail += f" OFFSET {rng.choice([0, 1, 2])}"

    return total("gen_r4_ntile", wrap_envelope(rng, inner, ", ".join(sel_items), outer_where, tail), ordered)


def gen_rule7_count_distinct(rng: random.Random) -> Tuple[str, str]:
    r = rng.random()
    if r < 0.18:
        fpath = CASE_FILE
        col = rng.choice(ALL_CASE_COLS)
        wcol = rng.choice(['"k"', '"K"', '"v"', '"order"'])
    elif r < 0.42:
        fpath = rng.choice(EXTRA_FILES)
        col = rng.choice(ALL_EXTRA_COLS)
        wcol = rng.choice(["id", "i8_nn", "s_weird"])
    elif r < 0.55:
        fpath = rng.choice(WIDEN_FILES)
        col = rng.choice(WIDEN_COMMON_COLS)
        wcol = rng.choice(["id", "k_nn", "v_small"])
    else:
        fpath = rng.choice(MAIN_FILES)
        col = rng.choice(ALL_MAIN_COLS)
        wcol = rng.choice(["id", "k_nn", "v_small", "s_nn", "b_nn", "k_opt"])

    in_where = ""
    if rng.random() < 0.5:
        in_where = f" WHERE {make_pred(rng, wcol, col_kind_of(wcol))}"

    in_al = f" AS {rng.choice(['a1', '\"A1\"', 'k_al'])}" if rng.random() < 0.25 else ""
    tbl_al = rng.choice(["", " AS t", ' AS "T"']) if rng.random() < 0.25 else ""
    col_ref = f"t.{col}" if tbl_al == " AS t" and rng.random() < 0.5 else col
    inner = f"SELECT DISTINCT {col_ref}{in_al} FROM '{fpath}'{tbl_al}{in_where}"

    cnt_spell = rng.choice(["count(*)", "COUNT(*)", "Count( * )"])
    if rng.random() < 0.35:
        outer_sel = cnt_spell
    else:
        al_pool = ["n", '"N"', '"order"', '"x""q"', '""', "cnt"]
        al_pool += ["[n]", "`n`", "'n'"]
        outer_sel = f"{cnt_spell} AS {rng.choice(al_pool)}"

    tail = " LIMIT 1" if rng.random() < 0.08 else ""
    return "gen_r7_distinct", wrap_envelope(rng, inner, outer_sel, "", tail)


def gen_special_literals(rng: random.Random) -> Tuple[str, str]:
    """A literal a rewrite must print back as the same number: an overflowing one became a bare identifier."""
    lit = rng.choice(["1e309", "-1e309", "1e308", "2.5", "-0.0", "1.50"])
    op = rng.choice(["<", ">", "<=", ">=", "<>"])
    inner = f"SELECT inf, ROW_NUMBER() OVER (PARTITION BY inf ORDER BY id) AS rn FROM '{SPECIAL_FILE}'"
    if rng.random() < 0.7:
        return total("gen_special_lit", f"SELECT inf, rn FROM ({inner}) s WHERE inf {op} {lit} ORDER BY inf, rn LIMIT 5")
    return total("gen_special_lit", (
        f"SELECT inf, ROW_NUMBER() OVER (PARTITION BY inf ORDER BY id) AS rn FROM '{SPECIAL_FILE}' "
        f"QUALIFY inf {op} {lit} ORDER BY inf, rn LIMIT 5"
    ))


def gen_crash_and_parser_stress(rng: random.Random) -> Tuple[str, str]:
    choice = rng.randint(0, 12)
    if choice == 0:
        # Deeply nested parentheses in predicate
        d = rng.choice([5, 15, 35])
        pred = "(" * d + "k_nn = 1" + ")" * d
        return "gen_crash_parens", f"SELECT k_nn, rn FROM (SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY id) AS rn FROM '{MAIN_FILES[0]}') s WHERE {pred}"
    if choice == 1:
        # Many AND conjuncts in QUALIFY
        n = rng.choice([5, 15, 30])
        ps = " AND ".join(f"k_nn >= {-i}" for i in range(n))
        return total("gen_crash_many_and", f"SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY id) AS rn FROM '{MAIN_FILES[0]}' QUALIFY {ps} AND rn = 1 ORDER BY k_nn")
    if choice == 2:
        # Many UNION ALL branches (5..10)
        nb = rng.randint(5, 10)
        brs = [f"SELECT {i} AS tag, k_nn, v_small FROM '{rng.choice(MAIN_FILES)}'" for i in range(nb)]
        return total("gen_crash_many_union", f"SELECT tag, COUNT(*) AS n, SUM(v_small) AS s FROM ({' UNION ALL '.join(brs)}) u GROUP BY tag ORDER BY tag")
    if choice == 3:
        # Comments everywhere (inline, block, inside strings)
        return total("gen_crash_comments", (
            f"/* c1 */ WITH -- c2\n u AS (/* c3 */ SELECT 'a--b' AS tag, k_nn FROM '{MAIN_FILES[0]}' "
            f"/* c4 */ UNION ALL SELECT 'c/*d*/e' AS tag, k_nn FROM '{MAIN_FILES[1]}') "
            f"SELECT tag, COUNT(*) AS n FROM u -- c5\n GROUP BY tag ORDER BY tag /* c6 */"
        ))
    if choice == 4:
        # Derived table with inner ORDER BY / LIMIT / OFFSET
        lim = rng.choice([0, 1, 5, 20])
        off = rng.choice([0, 2, 10])
        inner = f"SELECT id, k_nn, v_small FROM '{MAIN_FILES[0]}' ORDER BY k_nn DESC, id ASC LIMIT {lim} OFFSET {off}"
        return total("gen_crash_derived_lim", wrap_envelope(rng, inner, "k_nn, COUNT(*) AS n, SUM(v_small) AS s", "v_small > -50", " GROUP BY k_nn ORDER BY k_nn"))
    if choice == 5:
        # Aggregates with FILTER
        inner = f"SELECT 'a' AS tag, k_nn, v_small FROM '{MAIN_FILES[0]}' UNION ALL SELECT 'b' AS tag, k_nn, v_small FROM '{MAIN_FILES[1]}'"
        return total("gen_crash_filter", wrap_envelope(rng, inner, "tag, COUNT(*) FILTER (WHERE v_small > 0) AS p, SUM(v_small) FILTER (WHERE k_nn >= 0) AS s", "", " GROUP BY tag ORDER BY tag"))
    if choice == 6:
        # Weird / near-invalid syntax & huge literals
        bad = rng.choice([
            f"SELECT k_nn, rn FROM (SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY id) AS rn FROM '{MAIN_FILES[0]}') s WHERE k_nn = 999999999999999999999999999999",
            f"SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY id) AS rn FROM '{MAIN_FILES[0]}' QUALIFY",
            f"SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY id) AS rn FROM '{MAIN_FILES[0]}' ORDER BY k_nn QUALIFY k_nn = 1",
            f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(0) OVER (ORDER BY id) AS bkt FROM '{MAIN_FILES[0]}') s GROUP BY bkt",
            f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(-5) OVER (ORDER BY id) AS bkt FROM '{MAIN_FILES[0]}') s GROUP BY bkt",
            f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(99999999999999) OVER (ORDER BY id) AS bkt FROM '{MAIN_FILES[0]}') s GROUP BY bkt",
            f"SELECT k_nn, id, row_number() OVER (PARTITION BY k_nn ORDER BY id) AS rn FROM '{MAIN_FILES[0]}' ORDER BY k_nn LIMIT 9223372036854775807 OFFSET 1",
            f"SELECT k_nn, id, row_number() OVER (PARTITION BY k_nn ORDER BY id) AS rn FROM '{MAIN_FILES[0]}' ORDER BY k_nn LIMIT 5 OFFSET 9223372036854775807",
            f"SELECT count(*) AS n FROM (SELECT DISTINCT * FROM '{MAIN_FILES[0]}')",
            f"SELECT tag, COUNT(*) AS n FROM (SELECT 'a' AS tag FROM '{MAIN_FILES[0]}' UNION ALL SELECT 'b' AS tag, k_nn FROM '{MAIN_FILES[1]}') u GROUP BY tag",
            f"SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY id) AS rn FROM '{MAIN_FILES[0]}' QUALIFY k_nn = 1 AND 100 / zero_denom > 0",
        ])
        return "gen_crash_invalid", bad
    if choice == 7:
        # Mixed-case keywords + mixed-case columns on case_cols
        return "gen_crash_mixed_case", (
            f'sElEcT "K", "ID", RoW_nUmBeR() oVeR (PaRtItIoN bY "K" OrDeR bY "ID" DeSc) As "Rn" '
            f'FrOm \'{CASE_FILE}\' QuAlIfY "K" >= 100 aNd "Rn" <= 2 oRdEr By "K", "ID" LiMiT 5'
        )
    if choice == 8:
        # Setops + ROLLUP/CUBE/GROUPING SETS
        op = rng.choice(["UNION", "INTERSECT", "EXCEPT"])
        return total("gen_crash_setop", f"SELECT tag, COUNT(*) AS n FROM (SELECT 'a' AS tag, k_nn FROM '{MAIN_FILES[0]}' {op} SELECT 'b' AS tag, k_nn FROM '{MAIN_FILES[1]}') u GROUP BY tag ORDER BY tag")
    if choice == 9:
        # Rule 1 with multiple windows + frames + QUALIFY
        return total("gen_crash_multi_win_q", (
            f"SELECT k_nn, id, sum(v_small) OVER (PARTITION BY k_nn ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s1, "
            f"avg(v_small) OVER (PARTITION BY k_nn) AS a1, "
            f"lag(v_small, 2, -1) OVER (PARTITION BY k_nn ORDER BY id) AS l1 "
            f"FROM '{rng.choice(MAIN_FILES)}' QUALIFY k_nn IN (-1, 0, 1) AND row_number() OVER (PARTITION BY k_nn ORDER BY id) <= 3 ORDER BY k_nn, id"
        ))
    if choice == 10:
        # Rule 3 with multiple windows (1 partitioned + 1 unpartitioned!)
        return total("gen_crash_r3_mixed_wins", (
            f"SELECT k_nn, id, row_number() OVER (PARTITION BY k_nn ORDER BY id) AS r1, "
            f"sum(v_small) OVER (ORDER BY k_nn ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s2 "
            f"FROM '{rng.choice(MAIN_FILES)}' ORDER BY k_nn ASC, id ASC LIMIT {rng.choice([1, 5, 20])} OFFSET {rng.choice([0, 3, 50])}"
        ))
    if choice == 11:
        # Named WINDOW clause (near-miss: must decline!)
        return "gen_crash_named_win", (
            f"SELECT k_nn, row_number() OVER w AS rn FROM '{MAIN_FILES[0]}' "
            f"WINDOW w AS (PARTITION BY k_nn ORDER BY id) QUALIFY k_nn = 1"
        )
    # 12: Multi-CTE where CTE 2 references CTE 1
    return total("gen_crash_multi_cte", (
        f"WITH a AS (SELECT k_nn, v_small, row_number() OVER (PARTITION BY k_nn ORDER BY id) AS rn FROM '{rng.choice(MAIN_FILES)}'), "
        f"b AS (SELECT k_nn, v_small FROM a WHERE k_nn >= 0 AND rn <= 2) "
        f"SELECT k_nn, COUNT(*) AS n, SUM(v_small) AS s FROM b GROUP BY k_nn ORDER BY k_nn"
    ))


def gen_rule56_derived(rng: random.Random) -> Tuple[str, str]:
    """A projection-only derived table or CTE (Rules 5 and 6), with the shapes that trap an inliner: outer names that
    are source columns, items that fault (overflow, division by zero) read once, twice or not at all, decimal
    literals, an inner ORDER BY under consumers that can and cannot see order, and outer WHERE, HAVING and LIMIT."""
    fpath = rng.choice(MAIN_FILES)
    exprs = ["id", "k_nn", "v_small", "v_opt", "k_opt", "dec_nn", "f64_nn", "s_nn", "id * 1", "v_small + 1",
             "k_nn * 2 + v_small", "v_huge * 3", "id / zero_denom", "dec_nn * 1.10", "f64_nn * 2", "1.50", "-0.10",
             "coalesce(v_opt, 0)", "CASE WHEN k_nn > 2 THEN v_small ELSE 0 END", "s_nn || 'x'"]
    names = ["x", "y", '"Z z"', "id", "k_nn", "v_small", '"K_NN"']
    picked = rng.sample(exprs, rng.randint(1, 3))
    items = [(e, rng.choice(names) if (rng.random() < 0.7 or " " in e or "(" in e or not e.isidentifier()) else None)
             for e in picked]
    if len({(a or e).strip('"').lower() for e, a in items}) < len(items):
        items = items[:1]
    outs = [a or e for e, a in items]
    inner = "SELECT " + ", ".join(f"{e} AS {a}" if a else e for e, a in items) + f" FROM '{fpath}'"
    if rng.random() < 0.4:
        inner += f" WHERE {make_pred(rng, 'k_nn', 'int')}"
    if rng.random() < 0.4:
        inner += f" ORDER BY {rng.choice(['id', 'k_nn', 'v_small DESC', 'f64_nn'])}"
    o = rng.choice(outs)
    shape = rng.random()
    where = f"{o} > 1" if rng.random() < 0.25 else ""
    if shape < 0.4:
        aggs = [rng.choice(["count(*)", "COUNT(*)"]), f"sum({o})", f"min({o})", f"max({o})", f"avg({o})",
                f"count(DISTINCT {o})", f"count({o})"]
        sel = ", ".join(f"{a} AS {rng.choice(['n', 's', 'k_nn', 'id', 'm' + str(i)])}" if rng.random() < 0.5 else a
                        for i, a in enumerate(rng.sample(aggs, rng.randint(1, 3))))
        sel = ", ".join(dict.fromkeys(sel.split(", ")))
        tail = f" HAVING count(*) > {rng.choice([0, 5])}" if rng.random() < 0.15 else ""
    elif shape < 0.7:
        sel = ", ".join(f"{c} AS {rng.choice(['b', 'id', 'k_nn', 'q' + str(i)])}" if rng.random() < 0.4 else c
                        for i, c in enumerate(outs))
        tail = f" ORDER BY {rng.choice(outs)}" + (", " + rng.choice(outs) if rng.random() < 0.3 else "")
        tail += f" LIMIT {rng.choice([3, 20])}" if rng.random() < 0.5 else ""
    else:
        sel = f"{o}, count(*) AS n, sum({rng.choice(outs)}) AS s"
        tail = f" GROUP BY {o} ORDER BY {o}"
    return "gen_r56_derived", wrap_envelope(rng, inner, sel, where, tail)


def gen_opt_pushdown(rng: random.Random) -> Tuple[str, str]:
    """Pass 1 optimizer shapes: nested CTEs, derived tables, UNION [ALL], LEFT JOIN ON eq, multi-reader CTEs."""
    f1 = rng.choice(MAIN_FILES)
    f2 = rng.choice(MAIN_FILES)
    k = rng.choice(["k_nn", "k_opt", "i32_nn", "kind", "f64_nn", "s_nn"])
    val = (f"'{rng.choice(['k_0', 'k_1', 's_0', 's_1'])}'" if k in ("kind", "s_nn")
           else (f"{rng.choice([0.0, 1.5, -0.0])}" if k == "f64_nn"
                 else rng.choice(["1", "2", "2 - 1", "3 + 1", "0"])))
    val2 = (f"'{rng.choice(['k_2', 'k_3', 's_2'])}'" if k in ("kind", "s_nn")
            else ("2.5" if k == "f64_nn" else rng.choice(["2", "3", "4 - 1"])))
    if k == "s_nn" and rng.random() < 0.35:
        val = "1"  # text compared with number control
    agg = rng.choice(["count(*) AS c", "sum(v_small) AS c", "min(v_opt) AS c"])
    if rng.random() < 0.15:
        agg = "count(*) AS c, avg(100 // zero_denom) AS bad"
    ord_k = f" ORDER BY {k} NULLS LAST" if ORACLE or rng.random() < 0.4 else ""
    kind_s = rng.random()
    if kind_s < 0.22:
        # Nested CTEs (2-level) + optional literal folding / NULL key / empty input
        pred = f"{k} = {val}" if rng.random() < 0.75 else f"{k} IS NULL"
        sql = (f"WITH a AS (SELECT {k}, {agg} FROM '{f1}' GROUP BY {k}), "
               f"b AS (SELECT {k}, c FROM a) SELECT {k}, c FROM b WHERE {pred}{ord_k}")
        return total("opt_nested_cte", sql, bool(ord_k))
    if kind_s < 0.42:
        # Grouped derived table or moving-predicate fault guard
        if rng.random() < 0.25:
            sql = (f"SELECT k_nn, zero_denom FROM (SELECT k_nn, zero_denom FROM '{f1}' "
                   f"WHERE zero_denom <> 0 GROUP BY k_nn, zero_denom) d "
                   f"WHERE 100 // zero_denom > 1 ORDER BY k_nn, zero_denom")
            return total("opt_moving_fault", sql, True)
        pred = f"{k} = {val}" if rng.random() < 0.7 else f"{k} IN ({val}, {val2})"
        sql = f"SELECT {k}, c FROM (SELECT {k}, {agg} FROM '{f1}' GROUP BY {k}) d WHERE {pred}{ord_k}"
        return total("opt_derived", sql, bool(ord_k))
    if kind_s < 0.62:
        # UNION / UNION ALL branches: same-type pushdown + mixed-type / 2^53 precision widening guards
        op = rng.choice(["UNION ALL", "UNION"])
        if rng.random() < 0.35:
            rhs = rng.choice(["avg(v_huge)", "v_huge / 2", "f64_nn", "i32_nn", "v_huge + 1"])
            tv = rng.choice(["9007199254740992", "9007199254740993", "0"])
            ord_u = " ORDER BY k NULLS LAST" if ORACLE or rng.random() < 0.5 else ""
            sql = (f"SELECT k FROM (SELECT v_huge AS k FROM '{f1}' {op} SELECT {rhs} AS k FROM '{f2}') u "
                   f"WHERE k = {tv}{ord_u}")
            return total("opt_union_mixed", sql, bool(ord_u))
        sql = (f"SELECT {k}, count(*) AS n FROM ("
               f"SELECT {k}, v_small FROM '{f1}' {op} SELECT {k}, v_small FROM '{f2}'"
               f") u WHERE {k} = {val} GROUP BY {k}{ord_k}")
        return total("opt_union", sql, bool(ord_k))
    if kind_s < 0.82:
        # LEFT JOIN with ON equivalence vs WHERE on NULL-filled side (incl. derived LEFT JOIN)
        if rng.random() < 0.25:
            ord_d = " ORDER BY i NULLS LAST" if ORACLE or rng.random() < 0.5 else ""
            sql = (f"SELECT i FROM (SELECT a.id AS i, b.id AS j FROM '{f1}' a "
                   f"LEFT JOIN '{f2}' b ON a.k_nn = b.k_nn) q WHERE j IS NULL{ord_d}")
            return total("opt_derived_left_null", sql, bool(ord_d))
        w = rng.choice([f"l.{k} = {val}", f"r.{k} IS NULL", f"r.{k} = {val2}", f"l.{k} = {val} AND r.{k} IS NULL"])
        ord_l = f" ORDER BY l.{k} NULLS LAST" if ORACLE or rng.random() < 0.5 else ""
        sql = (f"WITH l AS (SELECT {k}, count(*) AS lc FROM '{f1}' GROUP BY {k}), "
               f"r AS (SELECT {k}, count(*) AS rc FROM '{f2}' GROUP BY {k}) "
               f"SELECT l.{k}, l.lc, r.rc FROM l LEFT JOIN r ON l.{k} = r.{k} WHERE {w}{ord_l}")
        return total("opt_left_join", sql, bool(ord_l))
    if kind_s < 0.88:
        # Window derived table with string-vs-number implicit cast guard
        ord_w = " ORDER BY id" if ORACLE or rng.random() < 0.5 else ""
        sql = (f"SELECT id FROM (SELECT id, s_nn, row_number() OVER (PARTITION BY s_nn ORDER BY id) AS rn "
               f"FROM '{f1}') t WHERE rn = 1 AND s_nn = 1 + 1{ord_w}")
        return total("opt_win_str_cast", sql, bool(ord_w))
    # Multi-reader CTE (same/different filters -> OR pushdown, or self LEFT JOIN)
    j = rng.choice(["JOIN", "LEFT JOIN"])
    w = rng.choice([f"q1.{k} = {val} AND q2.{k} = {val2}", f"q1.{k} = {val}", f"q2.{k} IS NULL"])
    ord_q = f" ORDER BY q1.{k} NULLS LAST, q2.{k} NULLS LAST" if ORACLE or rng.random() < 0.5 else ""
    sql = (f"WITH q AS (SELECT {k}, count(*) AS c FROM '{f1}' GROUP BY {k}) "
           f"SELECT q1.{k} AS k1, q1.c AS c1, q2.c AS c2 FROM q q1 {j} q q2 "
           f"ON q1.{k} = q2.{k} WHERE {w}{ord_q}")
    return total("opt_multi_cte", sql, bool(ord_q))


RULES = {
    "r1": gen_rule1_derived,
    "r1q": gen_rule1_qualify,
    "r2": gen_rule2_union,
    "r3": gen_rule3_prefix,
    "r4": gen_rule4_ntile,
    "r7": gen_rule7_count_distinct,
    "r56": gen_rule56_derived,
    "opt": gen_opt_pushdown,
    "special": gen_special_literals,
    "crash": gen_crash_and_parser_stress,
}
# The mix `--rule all` draws from.
WEIGHTS = {"r1": 20, "r1q": 18, "r2": 24, "r3": 16, "r4": 12, "r7": 12, "opt": 22, "crash": 10, "special": 3}


def generate_batch(seed: int, count: int, rule: str = "all") -> List[Tuple[str, str]]:
    rng = random.Random(seed)
    weights = WEIGHTS if rule == "all" else {rule: 1}
    funcs = [RULES[k] for k in weights]
    return [rng.choices(funcs, weights=list(weights.values()), k=1)[0](rng) for _ in range(count)]


CELLS = [(fmt, threads) for fmt in ("ndjson", "arrow", "parquet") for threads in (1, 16)]


def same_answer(fmt: str, a: RunResult, b: RunResult) -> bool:
    """Whether two runs of one side answered alike: by logical value, not by bytes."""
    if a.rc != b.rc:
        return False
    if a.rc != 0 or a.stdout == b.stdout:
        return True
    if fmt == "ndjson":
        return compare_ndjson(a.stdout, b.stdout)[0] == "equal"
    try:
        return compare_arrow_tables(read_table(fmt, a.stdout), read_table(fmt, b.stdout))[0] == "equal"
    except Exception:
        return False


def eval_query(args_tuple) -> Dict[str, Any]:
    idx, tag, sql, zpq_bin, timeout_s = args_tuple
    cells = []
    first: Optional[RunResult] = None
    on_runs: Dict[Tuple[str, int], RunResult] = {}
    for fmt, threads in CELLS:
        r_on = run_zpq(zpq_bin, sql, fmt, threads, rewrite_on=True, timeout_s=timeout_s)
        on_runs[(fmt, threads)] = r_on
        first = first or r_on
        r_off = run_zpq(zpq_bin, sql, fmt, threads, rewrite_on=False, timeout_s=timeout_s)
        cls, sev, detail = compare_cell(sql, fmt, r_on, r_off)
        cells.append({"fmt": fmt, "threads": threads, "cls": cls, "sev": sev, "detail": detail,
                      "rc_on": r_on.rc, "rc_off": r_off.rc, "err_on": r_on.err_class, "err_off": r_off.err_class})

    # With the rewrite forced on, -j 1 and -j 16 must answer alike in every format.
    thread_mismatch = None
    for fmt in ("ndjson", "arrow", "parquet"):
        if not same_answer(fmt, on_runs[(fmt, 1)], on_runs[(fmt, 16)]):
            thread_mismatch = f"{fmt}: -j1 (rc={on_runs[(fmt, 1)].rc}) vs -j16 (rc={on_runs[(fmt, 16)].rc})"
            break

    return {
        "idx": idx,
        "tag": tag,
        "sql": sql,
        "decision": first.decision or "bypass",
        "rule": first.rule or "none",
        "reason": first.reason or "none",
        "thread_mismatch": thread_mismatch,
        "cells": cells,
    }


# What the new engine refuses by name and DuckDB answers: the start of the error, and what the query has to have in it.
REFUSED_BY_NAME = (
    (r"refusal_2:sql: column \d+ of the set operation has different types on its two sides", r"\bUNION\b|\bINTERSECT\b|\bEXCEPT\b"),
    (r"refusal_2:zpq query: the default of lag / lead does not fit the type of its column", r"\b(lag|lead)\("),
    (r"refusal_2:zpq query: arithmetic and functions over a UINT64 column are not", r"\bu64_nn\b"),
    (r"refusal_2:sql: a WINDOW clause is not supported", r"\bWINDOW\b"),
    # A value that DuckDB doesn't work out, since nobody reads it or another condition is false.
    (r"error_1:zpq query: division by zero", r"\bzero_denom\b|% 0\b"),
    (r"error_1:zpq query: a DECIMAL value needs more digits than its type holds", r"\* 9{20}"),
    (r"error_1:zpq query: a SUM over integers exceeds INT64 \(AggIntTooWide\)", r"\bv_(huge|extreme)\b|\bhuge_i64\b|\bu64_nn\b|/big\.parquet"),
    (r"refusal_2:sql: a frame on ntile is not supported", r"\bntile\("),
    (r"refusal_2:sql: the number of buckets of ntile is out of range", r"\bNTILE\(99999999999999\)"),
    # Two columns of a derived table whose names differ in case only.
    (r"refusal_2:zpq query: output column `\w+` is defined more than once", r"\bv AS tag\b|\bk, K\b"),
)
# What zpq's parser takes and DuckDB's doesn't: an empty name, a name in brackets, QUALIFY as the name of a table.
PARSED_BY_ZPQ_ONLY = re.compile(r'\bAS ""|\bAS \[\w+\]|\bQUALIFY\s*$', re.IGNORECASE)


# The other way round: a value that zpq doesn't work out, and DuckDB fails on. What DuckDB says, and what the query has.
FAILS_IN_DUCKDB = (
    (r"Invalid Input Error: Division by zero", r"\bzero_denom\b|% 0\b"),
    (r"Conversion Error: Could not convert string", r"\bs_nn = 1\b"),
)


def known_difference(sql: str, r: RunResult, duck_said: str) -> Optional[str]:
    """The name of the accepted class if one of the two refuses what it is known to refuse, else None."""
    if r.rc == 0:
        if PARSED_BY_ZPQ_ONLY.search(sql):
            return "parsed_by_zpq_only"
        fails = any(re.match(said, duck_said) and re.search(has, sql, re.IGNORECASE) for said, has in FAILS_IN_DUCKDB)
        return "fails_in_duckdb_only" if fails else None
    known = any(re.match(said, r.err_class) and re.search(has, sql, re.IGNORECASE) for said, has in REFUSED_BY_NAME)
    return "refused_by_name" if known else None


def compare_to_duckdb(sql: str, fmt: str, r: RunResult, ref: Optional[pa.Table], skipped: bool,
                      duck_said: str) -> Tuple[str, str, str]:
    """One zpq cell against DuckDB's answer (`ref`, None when DuckDB has none). Returns (class, severity, detail):

      zpq crashed or timed out                 P1  crash
      both refuse                              OK
      zpq answers, DuckDB has no answer        P2  refusal_drift_on_ok
      zpq refuses, DuckDB answers              P2  refusal_vs_duckdb
      zpq answers: names and rows are judged as `judge_rows` does, with the same accepted classes
      the case_cols fixture (DuckDB folds case) is `oracle_skipped`, ACCEPTED, and counted
      with `--engine spine`, what one of the two is known to refuse is ACCEPTED and counted (`known_difference`)
    """
    if crashed(r):
        return "crash", "P1", f"zpq crashed or timed out: {r.err_class}"
    if skipped:
        return "oracle_skipped", "ACCEPTED", "DuckDB folds case, so it cannot judge this fixture"
    if ENGINE == "spine" and (r.rc == 0) == (ref is None):
        known = known_difference(sql, r, duck_said)
        if known:
            return known, "ACCEPTED", r.err_class
    if r.rc != 0:
        if ref is None:
            return "match", "OK", ""
        return "refusal_vs_duckdb", "P2", f"zpq refused ({r.err_class}) where DuckDB answers"
    drift = ("refusal_drift_on_ok", "P2", "zpq answered where DuckDB refused or ran out of time")
    return judge_rows(sql, fmt, r.stdout, ref, drift, settled=True)


REWRITE = "both"  # `--rewrite`: which stage-rewrite settings `--oracle duckdb` runs zpq under
ENGINE = "today"  # `--engine`: what zpq runs the queries with. The stage rewrites are the earlier engine's alone


def eval_query_duckdb(args_tuple) -> Dict[str, Any]:
    """`eval_query` for `--oracle duckdb`: zpq with the stage rewrites on and/or off, in every cell, against DuckDB's one
    answer. The decision the stage planner traces for the query (the first cell with rewrites on) is the fire rate."""
    idx, tag, sql, zpq_bin, timeout_s = args_tuple
    skipped = "/case_cols.parquet" in sql  # `CASE_FILE`, or the written queries' own file of that kind
    ref = None if skipped else duck_table(sql)
    duck_said = "" if skipped else _duck.said
    cells, thread_mismatch, first = [], None, None
    for mode in ("new engine",) if ENGINE == "spine" else ("on", "off") if REWRITE == "both" else (REWRITE,):
        runs = {}
        for fmt, threads in CELLS:
            r = runs[(fmt, threads)] = run_zpq(zpq_bin, sql, fmt, threads, rewrite_on=None if ENGINE == "spine" else mode == "on", timeout_s=timeout_s)
            first = first or (r if mode == "on" else None)
            cls, sev, detail = compare_to_duckdb(sql, fmt, r, ref, skipped, duck_said)
            cells.append({"mode": mode, "fmt": fmt, "threads": threads, "cls": cls, "sev": sev, "detail": detail,
                          "rc_on": r.rc, "rc_off": None, "err_on": r.err_class, "err_off": None})
        for fmt in ("ndjson", "arrow", "parquet"):
            if not thread_mismatch and not same_answer(fmt, runs[(fmt, 1)], runs[(fmt, 16)]):
                thread_mismatch = f"{mode}, {fmt}: -j1 (rc={runs[(fmt, 1)].rc}) vs -j16 (rc={runs[(fmt, 16)].rc})"
    admitted = first is not None and first.decision == "admit"
    return {"idx": idx, "tag": tag, "sql": sql, "decision": (first.decision if first else None) or "none",
            "rule": (first.rule if admitted else None) or "none", "reason": "none",
            "thread_mismatch": thread_mismatch, "cells": cells}


def self_test() -> None:
    """The accepted classes against answers made wrong on purpose: each must stay a finding, and each right one pass."""
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        path = f"{d}/t.parquet"
        pq.write_table(pa.table({"k": [1, 1, 1, 2, 3, 4], "v": [10, 20, 30, 40, 50, 60], "id": [1, 2, 3, 4, 5, 6]}), path)
        decs = pa.table({"x": pa.array([1, 2, 3], pa.int64()), "d": pa.array([decimal.Decimal("1.10"), decimal.Decimal("2.20"), decimal.Decimal("4.40")], pa.decimal128(10, 2))})
        pq.write_table(decs, f"{d}/d.parquet")

        def judge(sql: str, rows: List[tuple], names=("k", "v"), is_total: bool = False) -> tuple:
            out = b"".join(json.dumps(dict(zip(names, r))).encode() + b"\n" for r in rows)
            ref = duck_table(sql)
            assert ref is not None, sql
            TOTAL.discard(sql)
            if is_total:
                TOTAL.add(sql)
            return judge_rows(sql, "ndjson", out, ref, ("refusal_drift_on_ok", "P2", ""), True)[0:2]

        ROW_DIFF, ORDER_DIFF, P0 = "ndjson_row_diff", "ndjson_order_diff", "P0"
        # A total ORDER BY is compared in order and exactly.
        q = f"SELECT k, v FROM '{path}' ORDER BY k, v"
        rows = [(1, 10), (1, 20), (1, 30), (2, 40), (3, 50), (4, 60)]
        assert judge(q, rows, is_total=True) == ("match", "OK")
        assert judge(q, rows[:5] + [(4, 999)], is_total=True) == (ROW_DIFF, P0)  # the last row invented
        assert judge(q, [(999, 999)] + rows[1:], is_total=True) == (ROW_DIFF, P0)
        assert judge(q, rows[:5], is_total=True) == (ROW_DIFF, P0)  # a row short
        assert judge(q, rows + [(4, 60)], is_total=True) == (ROW_DIFF, P0)  # a row too many
        assert judge(q, [rows[1], rows[0]] + rows[2:], is_total=True) == (ORDER_DIFF, P0)
        assert judge(q + " LIMIT 4", rows[:4], is_total=True) == ("match", "OK")
        assert judge(q + " LIMIT 4", rows[:3] + [(2, 999)], is_total=True) == (ROW_DIFF, P0)
        assert judge(q + " LIMIT 2 OFFSET 1", rows[1:3], is_total=True) == ("match", "OK")
        assert judge(q + " LIMIT 2 OFFSET 1", [rows[0], rows[2]], is_total=True) == (ROW_DIFF, P0)
        assert judge(q + " LIMIT 3", [(1, 10), (1, 10), (1, 20)], is_total=True) == (ROW_DIFF, P0)  # a valid row twice
        # Without a total ORDER BY the rows are a multiset.
        assert judge(q, rows[::-1]) == ("match", "OK")
        assert judge(q, rows[:5] + [(4, 999)]) == (ROW_DIFF, P0)
        # A LIMIT no total ORDER BY fixes: how many, and from where, is not open.
        for tail in (" LIMIT 3", f" ORDER BY k LIMIT 3", " LIMIT 2 OFFSET 1"):
            u = f"SELECT k FROM '{path}'{tail}"
            n = 2 if "OFFSET" in tail else 3
            assert judge(u, [(1,)] * n, ("k",)) == ("unordered_limit", "ACCEPTED") or judge(u, [(1,)] * n, ("k",)) == ("match", "OK")
            assert judge(u, [], ("k",)) == (ROW_DIFF, P0)
            assert judge(u, [(999,)] * n, ("k",)) == (ROW_DIFF, P0)
            assert judge(u, [(1,)] * (n + 1), ("k",)) == (ROW_DIFF, P0)
            assert judge(u, [(2,)] * n, ("k",)) == (ROW_DIFF, P0)  # a valid row past its multiplicity
        # A single sort key's column comes out as DuckDB's even where ties leave the rows open: a wrong prefix is a finding.
        k3 = f"SELECT k, v FROM '{path}' ORDER BY k LIMIT 3"
        assert judge(k3, [(1, 30), (1, 10), (1, 20)]) == ("unordered_limit", "ACCEPTED") or judge(k3, [(1, 30), (1, 10), (1, 20)]) == ("match", "OK")
        assert judge(k3, [(1, 10), (2, 40), (3, 50)]) == (ROW_DIFF, P0)  # every row exists, the prefix is wrong
        assert judge(k3 + " OFFSET 1", [(2, 40), (3, 50), (4, 60)]) == (ROW_DIFF, P0)
        assert judge(f"SELECT k, v FROM '{path}' ORDER BY k DESC LIMIT 2", [(4, 60), (2, 40)]) == (ROW_DIFF, P0)
        # The header an unaliased aggregate gets is zpq's own; the value is still judged.
        c = f"SELECT count(*) FROM '{path}'"
        assert judge(c, [(6,)], ("count",)) == ("header_naming_by_design", "ACCEPTED")
        assert judge(c, [(7,)], ("count",)) == (ROW_DIFF, P0)
        assert judge(c, [(6,)], ("total",))[1] == "P1"
        # avg over a DECIMAL answers a DECIMAL where DuckDB answers a DOUBLE; equal at the scale, nothing else, passes.
        dsql = f"SELECT avg(d) AS a FROM '{d}/d.parquet'"
        ref = duck_table(dsql)
        for fmt in ("arrow", "parquet"):
            for value, want in ((decimal.Decimal("2.566667"), ("decimal_vs_double", "ACCEPTED")), (decimal.Decimal("2.5"), None)):
                table = pa.table({"a": pa.array([value], pa.decimal128(18, 6))})
                sink = pa.BufferOutputStream()
                if fmt == "arrow":
                    with pa_ipc.new_stream(sink, table.schema) as w_:
                        w_.write_table(table)
                else:
                    pq.write_table(table, sink)
                got = judge_rows(dsql, fmt, sink.getvalue().to_pybytes(), ref, ("refusal_drift_on_ok", "P2", ""), True)[0:2]
                assert (got == want) if want else got[1] == "P0", (fmt, value, got)
        assert top_level_keywords(f"SELECT * FROM (SELECT * FROM t LIMIT 1 OFFSET 2) ORDER BY k") == {"ORDER BY"}
        # A header that is the item's own text is zpq's; another call's text, or a wrong value under it, is not.
        star = f"SELECT COUNT(*) FROM '{path}'"
        assert judge(star, [(6,)], ("COUNT(*)",)) == ("header_naming_by_design", "ACCEPTED")
        assert judge(star, [(7,)], ("COUNT(*)",)) == (ROW_DIFF, P0)
        assert judge(star, [(6,)], ("COUNT(k)",))[1] == "P1"
        # A DECIMAL avg is a DECIMAL downstream too: exactly DuckDB's answer with the mean cast to that type, else a finding.
        pq.write_table(pa.table({"id": [1, 2, 3], "m": pa.array([decimal.Decimal(x) for x in ("1.00", "1.00", "2.00")], pa.decimal128(10, 2))}), f"{d}/m.parquet")

        def typed(sql: str, **columns: list) -> tuple:
            """An Arrow answer (compared to 12 digits, where NDJSON rounds to 5 places) judged against DuckDB's."""
            table, sink = pa.table(columns), pa.BufferOutputStream()
            with pa_ipc.new_stream(sink, table.schema) as w_:
                w_.write_table(table)
            TOTAL.discard(sql)
            return judge_rows(sql, "arrow", sink.getvalue().to_pybytes(), duck_table(sql), ("refusal_drift_on_ok", "P2", ""), True)[0:2]

        wrong = ("arrow_row_diff", P0)
        cast = f"SELECT CAST(avg(m) AS DOUBLE) AS a FROM '{d}/m.parquet'"
        assert typed(cast, a=[1.333333]) == ("avg_decimal_type", "ACCEPTED")
        assert typed(cast, a=[1.333334]) == wrong  # not the mean at any type
        kept = f"SELECT id FROM (SELECT id, avg(m) OVER (ORDER BY id) AS a FROM '{d}/m.parquet') s WHERE a <= 1.333333"
        assert typed(kept, id=[1, 2, 3]) == ("avg_decimal_type", "ACCEPTED")
        assert typed(kept, id=[1, 3]) == wrong
        cut = f"SELECT CAST(avg(m) OVER (ORDER BY id) AS DOUBLE) AS a FROM '{d}/m.parquet' LIMIT 1 OFFSET 2"
        assert typed(cut, a=[1.333333]) == ("avg_decimal_type", "ACCEPTED")
        assert typed(cut, a=[9.0]) == wrong
        assert decimal_avg_spelling(f"SELECT avg(k) FROM '{path}'") is None  # no DECIMAL avg, no other spelling
        # NaN in min / max: zpq's is the value DuckDB's own ORDER BY puts first, accepted only where a NaN is what differs.
        pq.write_table(pa.table({"f": [1.0, float("nan"), 10.0]}), f"{d}/n.parquet")
        pq.write_table(pa.table({"f": [1.0, 10.0]}), f"{d}/p.parquet")

        def against(sql: str, duck: float, got: Any) -> tuple:
            out = json.dumps({"m": got}).encode() + b"\n"
            return judge_rows(sql, "ndjson", out, pa.table({"m": [duck]}), ("refusal_drift_on_ok", "P2", ""), True)[0:2]

        top = f"SELECT max(f) AS m FROM '{d}/n.parquet'"  # DuckDB's own max() here is 10.0 in one plan, NaN in another
        assert against(top, 10.0, "NaN") == ("nan_min_max", "ACCEPTED")
        assert against(top, 10.0, 11.0) == (ROW_DIFF, P0)
        assert against(top, float("nan"), 10.0) == (ROW_DIFF, P0)  # not what the ordering gives either
        assert against(f"SELECT max(f) AS m FROM '{d}/p.parquet'", 9.0, 10.0) == (ROW_DIFF, P0)  # no NaN to explain it
        # A refusal turned answer (the baseline refuses, the rewrite answers) is accepted only where DuckDB gives the same
        # answer: a right one passes, a wrong one is a finding, and what DuckDB cannot settle stays a P2.
        def refusal_turned_answer(sql: str, rows: List[tuple]) -> tuple:
            out = b"".join(json.dumps({"k": r[0], "v": r[1]}).encode() + b"\n" for r in rows)
            on = RunResult(0, out, "", "", "ok")
            off = RunResult(2, b"", "unexpected character in expression", "", "other")
            return judge_by_duckdb(sql, "ndjson", on, off)[0:2]

        q = f"SELECT k, v FROM '{path}' ORDER BY k, v"
        good = [(1, 10), (1, 20), (1, 30), (2, 40), (3, 50), (4, 60)]
        assert refusal_turned_answer(q, good) == ("refusal_to_answer", "ACCEPTED")
        assert refusal_turned_answer(q, good[:-1] + [(4, 61)]) == (ROW_DIFF, P0)
        assert refusal_turned_answer(q, good[:-1]) == (ROW_DIFF, P0)
        # The case_cols fixture (columns DuckDB folds into one) is judged on its twin: the same rule for a right answer
        # and a wrong one, and no answer where a folded column is named unquoted.
        global CASE_FILE
        saved_case, CASE_FILE = CASE_FILE, f"{d}/c.parquet"
        try:
            pq.write_table(pa.table({"k": [1, 1, 2], "K": [10, 20, 30], "id": [1, 2, 3]}), CASE_FILE)
            make_case_twin()

            def case(sql: str, rows: List[tuple]) -> tuple:
                out = b"".join(json.dumps({"K": r[0], "id": r[1]}).encode() + b"\n" for r in rows)
                return judge_by_duckdb(sql, "ndjson", RunResult(0, out, "", "", "ok"),
                                       RunResult(2, b"", "refused", "", "other"))[0:2]

            cq = f"SELECT \"K\", \"id\" FROM '{CASE_FILE}' WHERE \"k\" = 1 ORDER BY \"id\""
            # The twin is written once, ahead of the workers: sixteen threads judging at once all read the whole file.
            with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
                got = list(pool.map(lambda _: case(cq, [(10, 1), (20, 2)]), range(64)))
            assert got == [("refusal_to_answer", "ACCEPTED")] * 64, set(got)
            assert case(cq, [(10, 1), (20, 2)]) == ("refusal_to_answer", "ACCEPTED")
            assert case(cq, [(1, 1), (1, 2)])[1] == "P0"  # the lower-case k read as "K"
            assert case(cq, [(10, 1), (21, 2)])[1] == "P0"
            assert case(cq.replace('"K"', "K"), [(10, 1), (20, 2)]) == ("refusal_drift_on_ok", "P2")
        finally:
            CASE_FILE = saved_case
    assert named_by_design(["COUNT"], ["count_star()"]) and named_by_design(["Sum"], ["sum(x)"])
    assert not named_by_design(["sum"], ["sum(x) + min(y)"]) and not named_by_design(["sum"], ["sum(x) + sum(y)"])
    assert named_by_design(["COUNT(*)"], ["count_star()"], "SELECT COUNT(*) FROM t")
    assert not named_by_design(["COUNT(*)"], ["count_star()"], "SELECT count(*) FROM t")
    # Only the refusal that is known, in a query that has the reason for it, is accepted.
    def known(sql: str, rc: int, said: str, duck_said: str = "") -> Optional[str]:
        return known_difference(sql, RunResult(rc, b"", "", "", said), duck_said)

    named = "refusal_2:sql: a WINDOW clause is not supported"
    assert known("SELECT 1 WINDOW w AS ()", 2, named) == "refused_by_name"
    assert known("SELECT 1", 2, named) is None
    assert known("SELECT 1 WINDOW w AS ()", 1, "error_1:zpq query: division by zero") is None
    assert known("SELECT a % 0", 0, "ok", "Invalid Input Error: Division by zero in it") == "fails_in_duckdb_only"
    assert known("SELECT a % 0", 0, "ok", "Binder Error: no such column") is None
    assert known("SELECT a", 0, "ok", "Invalid Input Error: Division by zero in it") is None
    # What the generators make deterministic: a window that depends on ties orders by `id` too, and one that does not
    # does not.
    global ORACLE
    saved, ORACLE = ORACLE, True
    try:
        rng = random.Random(7)
        sensitive = ("row_number(", "ntile(", "lag(", "lead(", "first_value(", "last_value(", "nth_value(")
        for _ in range(400):
            call = rand_win_call(rng, ["k_nn"], ["v_small"], ["v_opt"])
            if call.startswith(sensitive) or "ROWS" in call:
                assert re.search(r"\bid\b", call), call
            else:
                assert " id" not in call and "id " not in call.replace("OVER", ""), call
    finally:
        ORACLE = saved
    print("[fuzz_r] self-test ok")


def guarded(evaluate):
    """`evaluate` that reports its own failure as a record instead of ending the run: a harness error is not a finding."""
    def run(task):
        try:
            return evaluate(task)
        except Exception as e:
            return {"idx": task[0], "tag": task[1], "sql": task[2], "decision": "none", "rule": "none", "reason": "none",
                    "thread_mismatch": None, "cells": [], "harness_error": f"{type(e).__name__}: {e}"[:300]}
    return run


def is_finding(sev: str) -> bool:
    return sev in ("P0", "P1", "P2")


def ensure_fixtures(fix_dir: str, timeout_s: int) -> None:
    """Build the fixtures unless every one `configure` names is already there."""
    needed = [f"{fix_dir}/{n}.parquet" for n in FIXTURES]
    if not all(os.path.exists(f) for f in needed):
        subprocess.run([sys.executable, os.path.join(HERE, "fuzz_r_fixtures.py"), "--out", fix_dir],
                       check=True, timeout=timeout_s)


def written_queries(out: str) -> List[Tuple[str, str]]:
    """The queries that `stage_rewrites.py` holds the earlier engine to, over files of their own. Its tight budget for one
    of them isn't kept: that is about the earlier engine."""
    import stage_rewrites as written

    folder = Path(out, "written")
    folder.mkdir(exist_ok=True)
    written.build_reviewer_fixtures(folder)
    written.build_matrix_fixtures(folder)
    matrix, declined = written.portable_61_plus_3_cases(folder)
    cases = [*written.reviewer_cases(folder), *written.duckdb_cases(folder), *matrix, *declined, *written.generated_cases(folder)]
    return [(f"written_{case[0]}", case[1]) for case in cases]


def check_indexed_pages(args):
    """A conjunct can prove a page passes while another reader still needs every value."""
    from fuzz_r_fixtures import make_main_rows

    rng = random.Random(args.seed)
    dim = os.path.join(args.out, "page_keys.parquet")
    pq.write_table(pa.table({"k": [1, 3, 5]}), dim)
    facts = make_main_rows(4096, args.seed).select(["id", "k_nn", "k_opt_nonull", "s_nn", "v_opt"])
    for coded in (False, True):
        path = os.path.join(args.out, f"pages_{coded}.parquet")
        pq.write_table(facts, path, row_group_size=1024, use_dictionary=coded,
                       write_page_index=True, data_page_size=512, write_batch_size=128)
        for i in range(48):
            k = rng.choice(["k_nn", "k_opt_nonull"])
            guard = rng.choice([f"{k} IS NOT NULL", f"{k} >= -3"])
            reader = rng.choice([f"{k} % 3 = 1", f"{k} = id", f"{k} IN (SELECT k FROM '{dim}')",
                                 f"({k} = 2 OR v_opt > 20)", f"{k} + 1 > 3"])
            if i % 4 == 0:
                guard = "s_nn IS NOT NULL"
                reader = rng.choice(["length(s_nn) = 1", "s_nn LIKE 'a%'", "upper(s_nn) = 'A'"])
            terms = [guard, reader]
            if rng.randrange(2):
                terms.append(rng.choice(["id < 3500", "v_opt IS NOT NULL", "v_opt >= -25"]))
            rng.shuffle(terms)
            sql = f"SELECT count(*) AS n, sum(id) AS s FROM '{path}' WHERE " + " AND ".join(terms)
            cmd = [args.zpq, "query", "--query", sql, "-j", rng.choice(["1", "4", "16"]), "--format", "ndjson"]
            ref = subprocess.check_output(cmd + ["--scan-all"], timeout=args.timeout)
            for flags in ([], ["--trust-stats"]):
                got = subprocess.check_output(cmd + flags, timeout=args.timeout)
                if got != ref:
                    raise AssertionError(f"{cmd + flags} returned {got!r}, --scan-all returned {ref!r}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--zpq", default=os.path.join(HERE, "../../zig-out/bin/zpq"), help="the zpq binary under test")
    ap.add_argument("--out", help="directory for all.jsonl, findings.jsonl and summary.json")
    ap.add_argument("--self-test", action="store_true", help="check the accepted classes against wrong answers and exit")
    ap.add_argument("--check-pages", action="store_true", help="also compare indexed scans with --scan-all")
    ap.add_argument("--queries", type=int, default=5000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--rule", choices=["all", *RULES], default="all", help="restrict to one generator")
    ap.add_argument("--fixtures", help="fixture directory (default: OUT/fixtures, built by fuzz_r_fixtures.py)")
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 8)
    ap.add_argument("--timeout", type=int, default=60, help="seconds each zpq child may run")
    ap.add_argument("--oracle", choices=["diff", "duckdb"], default="diff",
                    help="diff: stage rewrites on vs off (default); duckdb: zpq against DuckDB %s" % DUCKDB_VERSION)
    ap.add_argument("--rewrite", choices=["on", "off", "both"], default="both",
                    help="with --oracle duckdb: the stage-rewrite settings zpq runs under (default: both, each judged "
                         "against DuckDB's answer; the rewrites are off by default, so `off` alone never tests them)")
    ap.add_argument("--engine", choices=["spine", "today"], default="today",
                    help="spine: the engine that zpq uses, against DuckDB (needs --oracle duckdb); today: the earlier "
                         "engine, which only a zpq built with -Dengine-switch can be told to use")
    args = ap.parse_args()
    if args.engine == "spine" and args.oracle != "duckdb":
        ap.error("--engine spine has no stage rewrites to compare: give --oracle duckdb")
    if args.self_test:
        self_test()
        return 0
    if not args.out:
        ap.error("--out is required")
    if args.oracle == "duckdb" and duckdb.__version__ != DUCKDB_VERSION:
        print(f"[fuzz_r] --oracle duckdb needs the duckdb module at {DUCKDB_VERSION}, found {duckdb.__version__}",
              file=sys.stderr)
        return 2

    os.makedirs(args.out, exist_ok=True)
    if args.check_pages:
        check_indexed_pages(args)
    fix_dir = os.path.abspath(args.fixtures or os.path.join(args.out, "fixtures"))
    ensure_fixtures(fix_dir, 300)
    configure(fix_dir)
    make_case_twin()

    global ORACLE, REWRITE, ENGINE
    ENGINE = args.engine
    ORACLE = args.oracle == "duckdb"
    REWRITE = args.rewrite
    t0 = time.time()
    queries = generate_batch(args.seed, args.queries, args.rule)
    if args.engine == "spine" and args.rule == "all":
        queries = written_queries(args.out) + queries
    total_q = len(queries)
    print(f"[fuzz_r] {total_q} queries (rule={args.rule}, seed={args.seed}, workers={args.workers})", flush=True)

    rules = collections.Counter()
    classes = collections.Counter()
    by_mode: Dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    finding_queries = 0
    thread_mismatches = 0
    harness_errors: List[str] = []
    examples: Dict[str, Dict[str, Any]] = {}
    judged = 0
    causes = set()

    evaluate = guarded(eval_query_duckdb if args.oracle == "duckdb" else eval_query)
    tasks = [(i, tag, sql, os.path.abspath(args.zpq), args.timeout) for i, (tag, sql) in enumerate(queries)]
    with open(os.path.join(args.out, "all.jsonl"), "w") as fout, \
            open(os.path.join(args.out, "findings.jsonl"), "w") as ffind, \
            concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as ex:
        for done_i, res in enumerate(ex.map(evaluate, tasks), 1):
            fout.write(json.dumps(res) + "\n")
            rules[res["rule"]] += 1
            if "harness_error" in res:
                harness_errors.append(f"{res['idx']}: {res['harness_error']}")
            found = False
            if res["thread_mismatch"]:
                thread_mismatches += 1
                found = True
                causes.add(res["rule"] + "/threads")
            # Two runs that fail alike match, so a binary that answers nothing would too.
            judged += any(cell["rc_on"] == 0 or cell["rc_off"] == 0 for cell in res["cells"])
            for cell in res["cells"]:
                key = f"{cell['sev']}:{cell['cls']}"
                classes[key] += 1
                if "mode" in cell:
                    by_mode[cell["mode"]][key] += 1
                if is_finding(cell["sev"]):
                    found = True
                    causes.add("/".join((res["rule"], cell["sev"], cell["cls"])))
                    examples.setdefault(key, {"sql": res["sql"], "fmt": cell["fmt"], "threads": cell["threads"],
                                              "detail": cell["detail"][:300]})
            if found:
                finding_queries += 1
                ffind.write(json.dumps(res) + "\n")
            if done_i % 2500 == 0 or done_i == total_q:
                print(f"[fuzz_r] {done_i}/{total_q} ({time.time() - t0:.1f}s) finding_queries={finding_queries} "
                      f"thread_mismatches={thread_mismatches}", flush=True)

    elapsed = time.time() - t0
    findings = {k: v for k, v in classes.items() if is_finding(k.split(":")[0])}
    summary = {
        "queries": total_q, "seed": args.seed, "rule": args.rule, "oracle": args.oracle, "seconds": round(elapsed, 1),
        "rules": dict(rules), "classes": dict(classes), "finding_queries": finding_queries,
        "rewrite": args.rewrite if args.oracle == "duckdb" else None, "by_mode": {m: dict(c) for m, c in by_mode.items()},
        "thread_mismatches": thread_mismatches, "harness_errors": harness_errors, "examples": examples,
    }
    with open(os.path.join(args.out, "summary.json"), "w") as f:
        json.dump(summary, f, indent=1, sort_keys=True)
    draw_report.write(args.out, args.zpq, args.seed, judged, causes)
    print(f"[fuzz_r] done in {elapsed:.1f}s: {total_q} queries, {judged} answered", flush=True)
    if by_mode:
        print("  rules the stage planner admitted (rewrites on):")
        for rule, n in sorted(rules.items()):
            if rule != "none":
                print(f"    {rule:46s} {n:6d}")
    else:
        print("  rules:", dict(rules))
    for mode, counts in sorted(by_mode.items(), reverse=True) or [("", classes)]:
        if mode:
            print(f"  -- {mode}" if args.engine == "spine" else f"  -- rewrite {mode}")
        for key, n in sorted(counts.items()):
            print(f"  {key:44s} {n:8d}" + ("   <- finding" if is_finding(key.split(":")[0]) else ""))
    print(f"  thread_mismatches {thread_mismatches}")
    print(f"  harness_errors {len(harness_errors)}" + "".join(f"\n    {e}" for e in harness_errors[:5]))
    # Findings and nondeterminism fail the run; accepted classes and matches do not.
    if harness_errors:
        return 2
    return 1 if findings or thread_mismatches else 0


if __name__ == "__main__":
    sys.exit(main())
