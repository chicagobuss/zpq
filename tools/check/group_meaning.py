"""Pin single-table GROUP BY and scalar aggregate behavior from the outside (CLI in -> exit, stdout, stderr out).

Covers three groups against the built `zpq` binary:
1. Local SQL-vs-flags differences across temporal SUM/AVG, VARCHAR comparisons, temporal integer ticks,
   FLOAT vs DOUBLE literals, filter expressiveness, output names and aggregate spelling, integer SUM > i64,
   and CSV vs Parquet / SQL-on-CSV vs flags-on-CSV. (Lambda fan-out and C ABI / Lambda service runtime
   defaults are outside local CLI scope.)
2. Double-error precedence (queries with two mistakes at once) at default Linux I/O profile.
3. Tight `--max-memory` boundaries for four representative flag queries (checking exact exit status,
   exact stderr on refusal, and byte-identical stdout against unconstrained runs on success).
"""
import argparse
import datetime
import os
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

REPO = Path(__file__).resolve().parents[2]
MEM_ERR = "zpq query: the query needs more memory than --max-memory allows\n"


def make_fixtures(workdir: Path) -> None:
    workdir.mkdir(parents=True, exist_ok=True)
    t = pa.table({
        "k": pa.array(["a", "a", "b", "b"], type=pa.string()),
        "s": pa.array(["2", "02", "abc", None], type=pa.string()),
        "v": pa.array([10, 20, 30, 40], type=pa.int64()),
        "big": pa.array([9223372036854775800, 100, 5, 5], type=pa.int64()),
        "d": pa.array([
            datetime.date(2024, 1, 1),
            datetime.date(2024, 1, 2),
            datetime.date(2024, 1, 3),
            datetime.date(2024, 1, 4),
        ], type=pa.date32()),
        "tm": pa.array([
            datetime.time(0, 0, 1),
            datetime.time(0, 0, 2),
            datetime.time(0, 0, 3),
            datetime.time(0, 0, 4),
        ], type=pa.time64("us")),
        "ts": pa.array([
            datetime.datetime(2024, 1, 1, 0, 0, 1),
            datetime.datetime(2024, 1, 1, 0, 0, 2),
            datetime.datetime(2024, 1, 1, 0, 0, 3),
            datetime.datetime(2024, 1, 1, 0, 0, 4),
        ], type=pa.timestamp("us")),
    })
    pq.write_table(t, workdir / "t.parquet", compression="NONE")

    s_num = pa.table({
        "k": pa.array(["a", "b", "c"], type=pa.string()),
        "s": pa.array(["2", "02", "10"], type=pa.string()),
        "v": pa.array([1, 2, 3], type=pa.int64()),
    })
    pq.write_table(s_num, workdir / "s_num.parquet", compression="NONE")

    (workdir / "t.csv").write_text(
        "k,v,d\n"
        "a,10,2024-01-01\n"
        "a,20,2024-01-02\n"
        "b,30,2024-01-03\n"
        "b,40,2024-01-04\n"
    )
    (workdir / "t_dec.csv").write_text(
        "k,s,amt\n"
        "a,02,1.25\n"
        "a,02,2.75\n"
        "b,10,3.50\n"
    )

    n = 200_000
    tight = pa.table({
        "g": pa.array([f"grp-{i % 4096:04d}" for i in range(n)], type=pa.string()),
        "k": pa.array([i % 1024 for i in range(n)], type=pa.int64()),
        "v": pa.array([(i * 17) % 10000 for i in range(n)], type=pa.int64()),
        "f": pa.array([(i % 500) * 0.25 for i in range(n)], type=pa.float64()),
        "s": pa.array([f"val-{i % 64:02d}" for i in range(n)], type=pa.string()),
    })
    pq.write_table(tight, workdir / "tight.parquet", compression="NONE", row_group_size=25_000)

    half = pa.table({
        "h": pa.array([1.0, 0.5, -1.0, 0.0, None], type=pa.float16()),
    })
    pq.write_table(half, workdir / "half.parquet", compression="NONE")

    j = pa.table({
        "k": pa.array(["a", "a", "b", "b"], type=pa.string()),
        "v": pa.array([1, 1, 2, 2], type=pa.int64()),
    })
    pq.write_table(j, workdir / "j.parquet", compression="NONE")

    dim = pa.table({
        "v": pa.array([1, 2], type=pa.int64()),
        "label": pa.array(["one", "two"], type=pa.string()),
    })
    pq.write_table(dim, workdir / "dim.parquet", compression="NONE")


def normalize(text: str, workdir: Path) -> str:
    for path, tag in ((str(workdir), "<workdir>"), (workdir.as_posix(), "<workdir>"),
                      (str(REPO), "<repo>"), (REPO.as_posix(), "<repo>")):
        text = text.replace(path, tag)
    return text


def run_cli(binary: Path, args, workdir: Path, out_check: Path = None):
    if out_check is not None and out_check.exists():
        out_check.unlink()
    env = {k: v for k, v in os.environ.items() if not k.startswith("ZPQ_")}
    p = subprocess.run([str(binary), "query", *args], capture_output=True, env=env, timeout=60)
    out_exists = out_check.exists() if out_check is not None else None
    if out_check is not None and out_check.exists():
        out_check.unlink()
    return (
        p.returncode,
        p.stdout.decode("utf-8", errors="replace"),
        normalize(p.stderr.decode("utf-8", errors="replace"), workdir),
        out_exists,
    )


def behavior_cases(workdir: Path):
    tp = str(workdir / "t.parquet")
    tp_sql = (workdir / "t.parquet").as_posix()
    sn = str(workdir / "s_num.parquet")
    sn_sql = (workdir / "s_num.parquet").as_posix()
    tc = str(workdir / "t.csv")
    tc_sql = (workdir / "t.csv").as_posix()
    td = str(workdir / "t_dec.csv")
    td_sql = (workdir / "t_dec.csv").as_posix()
    mp = str(workdir / "missing.parquet")
    mp_sql = (workdir / "missing.parquet").as_posix()
    nm = str(REPO / "ci/fixtures/parquet/nullable_mix.parquet")
    nm_sql = (REPO / "ci/fixtures/parquet/nullable_mix.parquet").as_posix()
    ws = workdir / "wide_sql.parquet"
    wf = workdir / "wide_flags.parquet"
    nv = workdir / "never.parquet"
    return [
        ('s21:sql:sum_d', ['--query', f"SELECT k, sum(d) AS sd FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: type mismatch in expression `sum(DATE)`:\n  not supported for these types\n', None),
        ('s21:flags:sum_d', [tp, '--group-by', 'k', '--aggregate', 'sum(d) AS sd', '-j', '1'], None, 0, '{"k":"a","sd":39447}\n{"k":"b","sd":39451}\n', '', None),
        ('s21:sql:sum_tm', ['--query', f"SELECT k, sum(tm) AS stm FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: type mismatch in expression `sum(TIME)`:\n  not supported for these types\n', None),
        ('s21:flags:sum_tm', [tp, '--group-by', 'k', '--aggregate', 'sum(tm) AS stm', '-j', '1'], None, 0, '{"k":"a","stm":3000000}\n{"k":"b","stm":7000000}\n', '', None),
        ('s21:sql:sum_ts', ['--query', f"SELECT k, sum(ts) AS sts FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: type mismatch in expression `sum(TIMESTAMP)`:\n  not supported for these types\n', None),
        ('s21:flags:sum_ts', [tp, '--group-by', 'k', '--aggregate', 'sum(ts) AS sts', '-j', '1'], None, 0, '{"k":"a","sts":3408134403000000}\n{"k":"b","sts":3408134407000000}\n', '', None),
        ('s21:sql:avg_d', ['--query', f"SELECT k, avg(d) AS ad FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: type mismatch in expression `avg(DATE)`:\n  not supported for these types\n', None),
        ('s21:flags:avg_d', [tp, '--group-by', 'k', '--aggregate', 'avg(d) AS ad', '-j', '1'], None, 0, '{"k":"a","ad":19723.5}\n{"k":"b","ad":19725.5}\n', '', None),
        ('s21:sql:avg_tm', ['--query', f"SELECT k, avg(tm) AS atm FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: type mismatch in expression `avg(TIME)`:\n  not supported for these types\n', None),
        ('s21:flags:avg_tm', [tp, '--group-by', 'k', '--aggregate', 'avg(tm) AS atm', '-j', '1'], None, 0, '{"k":"a","atm":1500000}\n{"k":"b","atm":3500000}\n', '', None),
        ('s21:sql:avg_ts', ['--query', f"SELECT k, avg(ts) AS ats FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: type mismatch in expression `avg(TIMESTAMP)`:\n  not supported for these types\n', None),
        ('s21:flags:avg_ts', [tp, '--group-by', 'k', '--aggregate', 'avg(ts) AS ats', '-j', '1'], None, 0, '{"k":"a","ats":1704067201500000}\n{"k":"b","ats":1704067203500000}\n', '', None),
        ('s21:sql:scalar_sum_d', ['--query', f"SELECT sum(d) AS sd FROM '{tp_sql}'", '-j', '1'], None, 2, '', 'zpq query: type mismatch in expression `sum(DATE)`:\n  not supported for these types\n', None),
        ('s21:flags:scalar_sum_d', [tp, '--aggregate', 'sum(d) AS sd', '-j', '1'], None, 0, '{"sd":78898}\n', '', None),
        ('s22:sql:s_eq_2_snum', ['--query', f"SELECT k, count(*) AS n FROM '{sn_sql}' WHERE s = 2 GROUP BY k", '-j', '1'], None, 0, '{"k":"a","n":1}\n{"k":"b","n":1}\n', '', None),
        ('s22:flags:s_eq_2_snum', [sn, '--group-by', 'k', '--filter', 's = 2', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"k":"a","n":1}\n', '', None),
        ('s22:sql:s_eq_2_t', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE s = 2 GROUP BY k", '-j', '1'], None, 1, '', 'zpq query: a CAST text is no number of the type it casts to (TRY_CAST makes it NULL)\n', None),
        ('s22:flags:s_eq_2_t', [tp, '--group-by', 'k', '--filter', 's = 2', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"k":"a","n":1}\n', '', None),
        ('s22:sql:s_gt_2_snum', ['--query', f"SELECT k, count(*) AS n FROM '{sn_sql}' WHERE s > 2 GROUP BY k", '-j', '1'], None, 2, '', "zpq query: type mismatch in expression `VARCHAR compared with a number`:\n  quote the number to compare as text (e.g. '2'), or CAST the column to a number\n", None),
        ('s22:flags:s_gt_2_snum', [sn, '--group-by', 'k', '--filter', 's > 2', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '', '', None),
        ('s22:sql:s_eq_true', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE s = true GROUP BY k", '-j', '1'], None, 2, '', "zpq query: type mismatch in expression `VARCHAR compared with a boolean`:\n  quote the value to compare as text (e.g. 'true')\n", None),
        ('s22:flags:s_eq_true', [tp, '--group-by', 'k', '--filter', 's = true', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '', '', None),
        ('s22:sql:s_eq_abc', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE s = abc GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('s22:flags:s_eq_abc', [tp, '--group-by', 'k', '--filter', 's = abc', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"k":"b","n":1}\n', '', None),
        ('s23:sql:d_gt_int', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE d > 19724 GROUP BY k", '-j', '1'], None, 2, '', "zpq query: type mismatch in expression `DATE compared with a number`:\n  compare a DATE or TIMESTAMP with one of its own type (`ts > TIMESTAMP '2024-01-31 12:00:00'`)\n  and a TIME with its text (`t > '12:00:00'`); epoch_us(ts) is a TIMESTAMP as a number\n", None),
        ('s23:flags:d_gt_int', [tp, '--group-by', 'k', '--filter', 'd > 19724', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"k":"b","n":2}\n', '', None),
        ('s23:sql:d_gt_qint', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE d > '19724' GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: invalid value in filter\n', None),
        ('s23:flags:d_gt_qint', [tp, '--group-by', 'k', '--filter', "d > '19724'", '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"k":"b","n":2}\n', '', None),
        ('s23:sql:ts_gt_int', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE ts > 1704067202000000 GROUP BY k", '-j', '1'], None, 2, '', "zpq query: type mismatch in expression `TIMESTAMP compared with a number`:\n  compare a DATE or TIMESTAMP with one of its own type (`ts > TIMESTAMP '2024-01-31 12:00:00'`)\n  and a TIME with its text (`t > '12:00:00'`); epoch_us(ts) is a TIMESTAMP as a number\n", None),
        ('s23:flags:ts_gt_int', [tp, '--group-by', 'k', '--filter', 'ts > 1704067202000000', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"k":"b","n":2}\n', '', None),
        ('s24:sql:f_eq_1e_1', ['--query', f"SELECT g, count(*) AS n FROM '{nm_sql}' WHERE f = 1e-1 GROUP BY g", '-j', '1'], None, 0, '', '', None),
        ('s24:flags:f_eq_1e_1', [nm, '--group-by', 'g', '--filter', 'f = 1e-1', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"g":1,"n":1}\n', '', None),
        ('s24:sql:f_in_mixed', ['--query', f"SELECT g, count(*) AS n FROM '{nm_sql}' WHERE f IN (0.1, 2e0) GROUP BY g", '-j', '1'], None, 0, '{"g":2,"n":1}\n', '', None),
        ('s24:flags:f_in_mixed', [nm, '--group-by', 'g', '--filter', 'f IN (0.1, 2e0)', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"g":1,"n":1}\n{"g":2,"n":1}\n', '', None),
        ('s24:sql:f_eq_01', ['--query', f"SELECT g, count(*) AS n FROM '{nm_sql}' WHERE f = 0.1 GROUP BY g", '-j', '1'], None, 0, '{"g":1,"n":1}\n', '', None),
        ('s24:flags:f_eq_01', [nm, '--group-by', 'g', '--filter', 'f = 0.1', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"g":1,"n":1}\n', '', None),
        ('s24:sql:f_between_mixed', ['--query', f"SELECT g, count(*) AS n FROM '{nm_sql}' WHERE f BETWEEN 0.1 AND 2e0 GROUP BY g", '-j', '1'], None, 0, '{"g":1,"n":1}\n{"g":2,"n":2}\n', '', None),
        ('s24:flags:f_between_mixed', [nm, '--group-by', 'g', '--filter', 'f BETWEEN 0.1 AND 2e0', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"g":1,"n":1}\n{"g":2,"n":2}\n', '', None),
        ('s24:sql:f_between_0e0_01', ["--query", f"SELECT g, count(*) AS n FROM '{nm_sql}' WHERE f BETWEEN 0e0 AND 0.1 GROUP BY g", "-j", "1"], None, 0, '', '', None),
        ('s24:flags:f_between_0e0_01', [nm, "--group-by", "g", "--filter", "f BETWEEN 0e0 AND 0.1", "--aggregate", "count(*) AS n", "-j", "1"], None, 0, '{"g":1,"n":1}\n', '', None),
        ('s25:sql:v_lt_big', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE v < big GROUP BY k", '-j', '1'], None, 0, '{"k":"a","n":2}\n', '', None),
        ('s25:flags:v_lt_big', [tp, '--group-by', 'k', '--filter', 'v < big', '--aggregate', 'count(*) AS n', '-j', '1'], None, 2, '', 'zpq query: invalid value in filter\n', None),
        ('s25:sql:k_ilike', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE k ILIKE 'A' GROUP BY k", '-j', '1'], None, 0, '{"k":"a","n":2}\n', '', None),
        ('s25:flags:k_ilike', [tp, '--group-by', 'k', '--filter', "k ILIKE 'A'", '--aggregate', 'count(*) AS n', '-j', '1'], None, 2, '', 'zpq query: invalid operator in filter\n', None),
        ('s25:sql:v_eq_fold', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE v = 5 + 5 GROUP BY k", '-j', '1'], None, 0, '{"k":"a","n":1}\n', '', None),
        ('s25:flags:v_eq_fold', [tp, '--group-by', 'k', '--filter', 'v = 5 + 5', '--aggregate', 'count(*) AS n', '-j', '1'], None, 2, '', 'zpq query: invalid value in filter\n', None),
        ('s25:sql:d_eq_interval', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE d = DATE '2024-01-02' - INTERVAL '1' DAY GROUP BY k", '-j', '1'], None, 0, '{"k":"a","n":1}\n', '', None),
        ('s25:flags:d_eq_interval', [tp, '--group-by', 'k', '--filter', "d = DATE '2024-01-02' - INTERVAL '1' DAY", '--aggregate', 'count(*) AS n', '-j', '1'], None, 2, '', 'zpq query: invalid value in filter\n', None),
        ('s25:sql:v_mod', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE v % 20 = 10 GROUP BY k", '-j', '1'], None, 0, '{"k":"a","n":1}\n{"k":"b","n":1}\n', '', None),
        ('s25:flags:v_mod', [tp, '--group-by', 'k', '--filter', 'v % 20 = 10', '--aggregate', 'count(*) AS n', '-j', '1'], None, 2, '', 'zpq query: operator % is not supported\n', None),
        ('s25:sql:v_idiv', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE v // 10 = 2 GROUP BY k", '-j', '1'], None, 0, '{"k":"a","n":1}\n', '', None),
        ('s25:flags:v_idiv', [tp, '--group-by', 'k', '--filter', 'v // 10 = 2', '--aggregate', 'count(*) AS n', '-j', '1'], None, 2, '', 'zpq query: `v // 10` is an expression; a predicate compares a column with a literal\n', None),
        ('s26:sql:lone_sum', ['--query', f"SELECT k, sum(v) FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 0, '{"k":"a","sum(v)":30}\n{"k":"b","sum(v)":70}\n', '', None),
        ('s26:flags:lone_sum', [tp, '--group-by', 'k', '--aggregate', 'sum(v)', '-j', '1'], None, 0, '{"k":"a","sum":30}\n{"k":"b","sum":70}\n', '', None),
        ('s26:sql:two_sums', ['--query', f"SELECT k, sum(v), sum(big) FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 0, '{"k":"a","sum(v)":30,"sum(big)":9223372036854775900}\n{"k":"b","sum(v)":70,"sum(big)":10}\n', '', None),
        ('s26:flags:two_sums', [tp, '--group-by', 'k', '--aggregate', 'sum(v), sum(big)', '-j', '1'], None, 0, '{"k":"a","sum(v)":30,"sum(big)":9223372036854775900}\n{"k":"b","sum(v)":70,"sum(big)":10}\n', '', None),
        ('s26:sql:scalar_lone_sum', ['--query', f"SELECT sum(v) FROM '{tp_sql}'", '-j', '1'], None, 0, '{"sum":100}\n', '', None),
        ('s26:flags:scalar_lone_sum', [tp, '--aggregate', 'sum(v)', '-j', '1'], None, 0, '{"sum":100}\n', '', None),
        ('s26:sql:unaliased_expr_key', ['--query', f"SELECT v + 1, count(*) FROM '{tp_sql}' GROUP BY v + 1", '-j', '1'], None, 0, '{"v + 1":11,"count(*)":1}\n{"v + 1":21,"count(*)":1}\n{"v + 1":31,"count(*)":1}\n{"v + 1":41,"count(*)":1}\n', '', None),
        ('s26:flags:unaliased_expr_key', [tp, '--group-by', 'v + 1', '--aggregate', 'count(*)', '-j', '1'], None, 2, '', 'zpq query: non-trivial GROUP BY key requires AS alias\n', None),
        ('s26:sql:aliased_expr_key', ['--query', f"SELECT v + 1 AS vp, count(*) AS n FROM '{tp_sql}' GROUP BY v + 1", '-j', '1'], None, 0, '{"vp":11,"n":1}\n{"vp":21,"n":1}\n{"vp":31,"n":1}\n{"vp":41,"n":1}\n', '', None),
        ('s26:flags:aliased_expr_key', [tp, '--group-by', 'v + 1 AS vp', '--aggregate', 'count(*) AS n', '-j', '1'], None, 0, '{"vp":11,"n":1}\n{"vp":21,"n":1}\n{"vp":31,"n":1}\n{"vp":41,"n":1}\n', '', None),
        ('s26:sql:count_distinct', ['--query', f"SELECT k, count_distinct(v) AS cd FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 2, '', "sql: column 'v' must be in the GROUP BY list or aggregated (in count_distinct(v))\nzpq query: ColumnMustBeGrouped\n", None),
        ('s26:flags:count_distinct', [tp, '--group-by', 'k', '--aggregate', 'count_distinct(v) AS cd', '-j', '1'], None, 0, '{"k":"a","cd":2}\n{"k":"b","cd":2}\n', '', None),
        ('s26:sql:squote_alias', ['--query', f"SELECT k, sum(v) AS 'tot' FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 0, '{"k":"a","tot":30}\n{"k":"b","tot":70}\n', '', None),
        ('s26:flags:squote_alias', [tp, '--group-by', 'k', '--aggregate', "sum(v) AS 'tot'", '-j', '1'], None, 2, '', 'zpq query: expected column identifier in expression\n', None),
        ('s27:sql:wide_ndjson', ['--query', f"SELECT k, sum(big) AS sb FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 0, '{"k":"a","sb":9223372036854775900}\n{"k":"b","sb":10}\n', '', None),
        ('s27:flags:wide_ndjson', [tp, '--group-by', 'k', '--aggregate', 'sum(big) AS sb', '-j', '1'], None, 0, '{"k":"a","sb":9223372036854775900}\n{"k":"b","sb":10}\n', '', None),
        ('s27:sql:wide_parquet', ['--query', f"SELECT k, sum(big) AS sb FROM '{tp_sql}' GROUP BY k", '-o', str(ws), '-j', '1'], ws, 1, '', 'zpq query: a SUM over integers exceeds INT64 (AggIntTooWide), the type of its typed output;\nuse SUM(CAST(x AS DECIMAL(38,0))) for a wider result.\n', False),
        ('s27:flags:wide_parquet', [tp, '--group-by', 'k', '--aggregate', 'sum(big) AS sb', '-o', str(wf), '-j', '1'], wf, 1, '', 'zpq query: a SUM over integers exceeds INT64 (AggIntTooWide), the type of its typed output;\nuse SUM(CAST(x AS DECIMAL(38,0))) for a wider result.\n', False),
        ('s28:sql:orderby_pq', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' GROUP BY k ORDER BY k", '-j', '1'], None, 0, '{"k":"a","n":2}\n{"k":"b","n":2}\n', '', None),
        ('s28:sql:orderby_csv', ['--query', f"SELECT k, count(*) AS n FROM '{tc_sql}' GROUP BY k ORDER BY k", '-j', '1'], None, 1, '', "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n  whole, by column, filtered or with expressions (--filter, --select, or\n  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n", None),
        ('s28:flags:limit_pq', [tp, '--group-by', 'k', '--aggregate', 'count(*) AS n', '--limit', '1', '-j', '1'], None, 0, '{"k":"a","n":2}\n', '', None),
        ('s28:flags:limit_csv', [tc, '--group-by', 'k', '--aggregate', 'count(*) AS n', '--limit', '1', '-j', '1'], None, 1, '', "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n  whole, by column, filtered or with expressions (--filter, --select, or\n  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n", None),
        ('s28:sql:limit_csv', ['--query', f"SELECT k, count(*) AS n FROM '{tc_sql}' GROUP BY k LIMIT 1", '-j', '1'], None, 1, '', "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n  whole, by column, filtered or with expressions (--filter, --select, or\n  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n", None),
        ('s28:sql:reorder_csv', ['--query', f"SELECT count(*) AS n, k FROM '{tc_sql}' GROUP BY k", '-j', '1'], None, 0, '{"n":2,"k":"a"}\n{"n":2,"k":"b"}\n', '', None),
        ('s28:flags:reorder_csv', [tc, '--group-by', 'k', '--aggregate', 'count(*) AS n', '--column-order', 'n,k', '-j', '1'], None, 1, '', "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n  whole, by column, filtered or with expressions (--filter, --select, or\n  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n", None),
        ('s28:sql:unknown_col_pq', ['--query', f"SELECT nope, count(*) AS n FROM '{tp_sql}' GROUP BY nope", '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('s28:sql:unknown_col_csv', ['--query', f"SELECT nope, count(*) AS n FROM '{tc_sql}' GROUP BY nope", '-j', '1'], None, 1, '', 'zpq query: unknown column referenced in expression\n', None),
        ('s28:flags:unknown_col_pq', [tp, '--group-by', 'nope', '--aggregate', 'count(*) AS n', '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('s28:flags:unknown_col_csv', [tc, '--group-by', 'nope', '--aggregate', 'count(*) AS n', '-j', '1'], None, 1, '', 'zpq query: unknown column referenced in expression\n', None),
        ('s28:sql:sum_d_pq', ['--query', f"SELECT k, sum(d) AS sd FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: type mismatch in expression `sum(DATE)`:\n  not supported for these types\n', None),
        ('s28:sql:sum_d_csv', ['--query', f"SELECT k, sum(d) AS sd FROM '{tc_sql}' GROUP BY k", '-j', '1'], None, 1, '', 'zpq query: type mismatch in expression `sum(DATE)`:\n  not supported for these types\n', None),
        ('s28:flags:sum_d_csv', [tc, '--group-by', 'k', '--aggregate', 'sum(d) AS sd', '-j', '1'], None, 0, '{"k":"a","sd":39447}\n{"k":"b","sd":39451}\n', '', None),
        ('s28:sql:dec_csv', ['--query', f"SELECT k, avg(amt) AS aa FROM '{td_sql}' WHERE s = '02' GROUP BY k", '-j', '1'], None, 0, '{"k":"a","aa":2.000000}\n', '', None),
        ('s28:flags:dec_csv', [td, '--group-by', 'k', '--filter', "s = '02'", '--aggregate', 'avg(amt) AS aa', '-j', '1'], None, 0, '{"k":"a","aa":2.000000}\n', '', None),
        ('err:flags:missing_and_bad_filter', [mp, '--group-by', 'k', '--aggregate', 'count(*)', '--filter', 'k ===', '-j', '1'], None, 1, '', 'zpq query: failed to open input file <workdir>/missing.parquet (FileNotFound)\n', None),
        ('err:sql:missing_and_bad_filter', ['--query', f"SELECT k, count(*) FROM '{mp_sql}' WHERE k === GROUP BY k", '-j', '1'], None, 2, '', f'sql parse error: 1:{len(mp_sql) + 38}: near "=": syntax error\nzpq query: invalid SQL; check the syntax shown above\n', None),
        ('err:flags:missing_and_bad_agg', [mp, '--group-by', 'k', '--aggregate', 'bogus(v)', '-j', '1'], None, 1, '', 'zpq query: failed to open input file <workdir>/missing.parquet (FileNotFound)\n', None),
        ('err:sql:missing_and_bad_agg', ['--query', f"SELECT k, bogus(v) FROM '{mp_sql}' GROUP BY k", '-j', '1'], None, 2, '', "sql: column 'v' must be in the GROUP BY list or aggregated (in bogus(v))\nzpq query: ColumnMustBeGrouped\n", None),
        ('err:flags:missing_and_unaliased_expr', [mp, '--group-by', 'v + 1', '--aggregate', 'count(*)', '-j', '1'], None, 1, '', 'zpq query: failed to open input file <workdir>/missing.parquet (FileNotFound)\n', None),
        ('err:sql:missing_and_ungrouped', ['--query', f"SELECT k, v, count(*) FROM '{mp_sql}' GROUP BY k", '-j', '1'], None, 2, '', "sql: result column 'v' must be in the GROUP BY list\nzpq query: ColumnMustBeGrouped\n", None),
        ('err:flags:missing_and_bad_format', [mp, '--format', 'bogus', '-j', '1'], None, 2, '', 'zpq query: invalid format: bogus\n', None),
        ('err:sql:broken_and_bad_format', ['--query', 'SELECT broken(', '--format', 'bogus', '-j', '1'], None, 2, '', 'zpq query: invalid format: bogus\n', None),
        ('err:flags:unknown_key_and_bad_agg', [tp, '--group-by', 'nope', '--aggregate', 'bogus(v)', '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:sql:unknown_key_and_sum_d', ['--query', f"SELECT nope, sum(d) FROM '{tp_sql}' GROUP BY nope", '-j', '1'], None, 2, '', 'zpq query: type mismatch in expression `sum(DATE)`:\n  not supported for these types\n', None),
        ('err:sql:unknown_key_and_bad_agg', ['--query', f"SELECT nope, bogus(v) FROM '{tp_sql}' GROUP BY nope", '-j', '1'], None, 2, '', "sql: column 'v' must be in the GROUP BY list or aggregated (in bogus(v))\nzpq query: ColumnMustBeGrouped\n", None),
        ('err:flags:unknown_filter_and_agg', [tp, '--group-by', 'k', '--filter', 'bad_f = 1', '--aggregate', 'sum(bad_a)', '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:sql:unknown_filter_and_agg', ['--query', f"SELECT k, sum(bad_a) FROM '{tp_sql}' WHERE bad_f = 1 GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:flags:unknown_filter_and_key', [tp, '--group-by', 'bad_g', '--filter', 'bad_f = 1', '--aggregate', 'count(*)', '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:sql:unknown_filter_and_key', ['--query', f"SELECT bad_g, count(*) FROM '{tp_sql}' WHERE bad_f = 1 GROUP BY bad_g", '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:flags:ilike_and_unknowns', [tp, '--group-by', 'nope', '--filter', "k ILIKE 'a'", '--aggregate', 'sum(nope2)', '-j', '1'], None, 2, '', 'zpq query: invalid operator in filter\n', None),
        ('err:flags:mod_and_bad_agg', [tp, '--group-by', 'k', '--filter', 'v % 2 = 0', '--aggregate', 'bogus(nope)', '-j', '1'], None, 2, '', 'zpq query: operator % is not supported\n', None),
        ('err:sql:filter_mismatch_and_unknown_agg', ['--query', f"SELECT k, sum(nope) FROM '{tp_sql}' WHERE d > 19724 GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:flags:filter_mismatch_and_unknown_agg', [tp, '--group-by', 'k', '--filter', "v = 'notanint'", '--aggregate', 'sum(nope)', '-j', '1'], None, 2, '', 'zpq query: invalid value in filter\n', None),
        ('err:flags:unaliased_expr_and_dup_unknown', [tp, '--group-by', 'v + 1', '--aggregate', 'sum(nope) AS x, count(*) AS x', '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:flags:unaliased_expr_and_bad_agg', [tp, '--group-by', 'v + 1', '--aggregate', 'bogus(v)', '-j', '1'], None, 2, '', 'zpq query: unknown aggregate function in expression\n', None),
        ('err:flags:dup_alias_and_bad_colorder', [tp, '--group-by', 'k', '--aggregate', 'count(*) AS dup, sum(v) AS dup', '--column-order', 'missing_col', '-j', '1'], None, 2, '', 'zpq query: output column `dup` is defined more than once;\n  give each output column (aggregate, GROUP BY key or select item) a distinct name\n', None),
        ('err:sql:dup_alias_and_unknown_agg', ['--query', f"SELECT k, count(*) AS dup, sum(nope) AS dup FROM '{tp_sql}' GROUP BY k", '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:flags:bad_colorder_and_unknown_filter', [tp, '--group-by', 'k', '--filter', 'nope = 1', '--aggregate', 'count(*) AS n', '--column-order', 'missing', '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:flags:unknown_where_filter_and_key', [tp, '--group-by', 'nope', '--aggregate', 'count(*) FILTER (WHERE bad_f = 1)', '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:sql:unknown_where_filter_and_key', ['--query', f"SELECT nope, count(*) FILTER (WHERE bad_f = 1) FROM '{tp_sql}' GROUP BY nope", '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        ('err:sql:csv_orderby_and_unknown_sum_d', ['--query', f"SELECT nope, sum(d) FROM '{tc_sql}' GROUP BY nope ORDER BY nope", '-j', '1'], None, 1, '', "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n  whole, by column, filtered or with expressions (--filter, --select, or\n  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n", None),
        ('err:flags:csv_limit_and_unknown_key', [tc, '--group-by', 'nope', '--aggregate', 'count(*) AS n', '--limit', '1', '-j', '1'], None, 1, '', "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n  whole, by column, filtered or with expressions (--filter, --select, or\n  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n", None),
        ('err:flags:csv_colorder_and_unknown_key', [tc, '--group-by', 'nope', '--aggregate', 'count(*) AS n', '--column-order', 'n,nope', '-j', '1'], None, 1, '', "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n  whole, by column, filtered or with expressions (--filter, --select, or\n  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n", None),
        ('err:sql:unknown_where_and_having', ['--query', f"SELECT k, count(*) AS n FROM '{tp_sql}' WHERE bad_w = 1 GROUP BY k HAVING bad_h > 0", '-j', '1'], None, 2, '', 'sql: HAVING bad_h must be in the GROUP BY list or aggregated\nzpq query: ColumnMustBeGrouped\n', None),
        ('err:sql:unknown_where_and_ungrouped', ['--query', f"SELECT k, v, count(*) AS n FROM '{tp_sql}' WHERE bad_w = 1 GROUP BY k", '-j', '1'], None, 2, '', "sql: result column 'v' must be in the GROUP BY list\nzpq query: ColumnMustBeGrouped\n", None),
        ('err:flags:wide_and_unknown_col', [tp, '--group-by', 'k', '--aggregate', 'sum(big) AS sb, sum(nope) AS sn', '-o', str(nv), '-j', '1'], nv, 2, '', 'zpq query: unknown column referenced in expression\n', False),
        ('err:sql:wide_and_unknown_col', ['--query', f"SELECT k, sum(big) AS sb, sum(nope) AS sn FROM '{tp_sql}' GROUP BY k", '-o', str(nv), '-j', '1'], nv, 2, '', 'zpq query: unknown column referenced in expression\n', False),
        ('err:flags:sum_missing_and_bogus', [tp, '--aggregate', 'sum(nope), bogus(v)', '-j', '1'], None, 2, '', 'zpq query: unknown column referenced in expression\n', None),
        # FLOAT16 comparison precision: flags compare in DOUBLE (never rounded to f32); SQL keeps DOUBLE.
        ('f16:flags:eq:count', [str(workdir / "half.parquet"), '-f', 'h=1.00000001', '-a', 'count(*) AS n', '-j', '1'], None, 0, '{"n":0}\n', '', None),
        ('f16:flags:eq:rows', [str(workdir / "half.parquet"), '-f', 'h=1.00000001', '-s', 'h', '-j', '1'], None, 0, '', '', None),
        ('f16:flags:in:count', [str(workdir / "half.parquet"), '-f', 'h IN (1.00000001, 5)', '-a', 'count(*) AS n', '-j', '1'], None, 0, '{"n":0}\n', '', None),
        ('f16:flags:in:rows', [str(workdir / "half.parquet"), '-f', 'h IN (1.00000001, 5)', '-s', 'h', '-j', '1'], None, 0, '', '', None),
        ('f16:flags:between:count', [str(workdir / "half.parquet"), '-f', 'h BETWEEN 1.00000001 AND 2', '-a', 'count(*) AS n', '-j', '1'], None, 0, '{"n":0}\n', '', None),
        ('f16:flags:between:rows', [str(workdir / "half.parquet"), '-f', 'h BETWEEN 1.00000001 AND 2', '-s', 'h', '-j', '1'], None, 0, '', '', None),
        ('f16:flags:eq_f64:count', [str(workdir / "half.parquet"), '-f', 'h=1.0000000000000002', '-a', 'count(*) AS n', '-j', '1'], None, 0, '{"n":0}\n', '', None),
        ('f16:flags:eq_exp:count', [str(workdir / "half.parquet"), '-f', 'h=1.00000001e0', '-a', 'count(*) AS n', '-j', '1'], None, 0, '{"n":0}\n', '', None),
        ('f16:sql:eq:count', ['-q', f"SELECT count(*) AS n FROM '{(workdir / 'half.parquet').as_posix()}' WHERE h=1.00000001", '-j', '1'], None, 0, '{"n":1}\n', '', None),
        ('f16:sql:eq:rows', ['-q', f"SELECT h FROM '{(workdir / 'half.parquet').as_posix()}' WHERE h=1.00000001", '-j', '1'], None, 0, '{"h":1}\n', '', None),
        ('f16:sql:in:count', ['-q', f"SELECT count(*) AS n FROM '{(workdir / 'half.parquet').as_posix()}' WHERE h IN (1.00000001, 5)", '-j', '1'], None, 0, '{"n":1}\n', '', None),
        ('f16:sql:in:rows', ['-q', f"SELECT h FROM '{(workdir / 'half.parquet').as_posix()}' WHERE h IN (1.00000001, 5)", '-j', '1'], None, 0, '{"h":1}\n', '', None),
        ('f16:sql:between:count', ['-q', f"SELECT count(*) AS n FROM '{(workdir / 'half.parquet').as_posix()}' WHERE h BETWEEN 1.00000001 AND 2", '-j', '1'], None, 0, '{"n":1}\n', '', None),
        ('f16:sql:between:rows', ['-q', f"SELECT h FROM '{(workdir / 'half.parquet').as_posix()}' WHERE h BETWEEN 1.00000001 AND 2", '-j', '1'], None, 0, '{"h":1}\n', '', None),
        # --limit and SQL LIMIT across single table, unique/hash join, duplicate-key join, staged query, and CSV.
        ('limit:single:flags_grp_1', [tp, '--group-by', 'k', '--aggregate', 'count(*) AS n', '--limit', '1', '-j', '1'], None, 0, '{"k":"a","n":2}\n', '', None),
        ('limit:single:flags_scalar_0', [tp, '--aggregate', 'count(*) AS n', '--limit', '0', '-j', '1'], None, 0, '', '', None),
        ('limit:single:flags_scalar_1', [tp, '--aggregate', 'count(*) AS n', '--limit', '1', '-j', '1'], None, 0, '{"n":4}\n', '', None),
        ('limit:single:sql_flag_1', ['--limit', '1', '-q', f"SELECT k, count(*) AS n FROM '{tp_sql}' GROUP BY k ORDER BY k", '-j', '1'], None, 0, '{"k":"a","n":2}\n', '', None),
        ('limit:single:sql_inline_1', ['-q', f"SELECT k, count(*) AS n FROM '{tp_sql}' GROUP BY k ORDER BY k LIMIT 1", '-j', '1'], None, 0, '{"k":"a","n":2}\n', '', None),
        ('limit:single:sql_conflict', ['--limit', '1', '-q', f"SELECT k, count(*) AS n FROM '{tp_sql}' GROUP BY k ORDER BY k LIMIT 1", '-j', '1'], None, 2, '', 'zpq query: --limit conflicts with SQL LIMIT\n', None),
        ('limit:hashjoin:sql_flag_1', ['--limit', '1', '-q', f"SELECT d.label, count(*) AS n FROM '{(workdir / 'j.parquet').as_posix()}' x JOIN '{(workdir / 'dim.parquet').as_posix()}' d ON x.v=d.v GROUP BY d.label ORDER BY d.label", '-j', '1'], None, 0, '{"label":"one","n":2}\n', '', None),
        ('limit:hashjoin:sql_inline_1', ['-q', f"SELECT d.label, count(*) AS n FROM '{(workdir / 'j.parquet').as_posix()}' x JOIN '{(workdir / 'dim.parquet').as_posix()}' d ON x.v=d.v GROUP BY d.label ORDER BY d.label LIMIT 1", '-j', '1'], None, 0, '{"label":"one","n":2}\n', '', None),
        ('limit:hashjoin:sql_conflict', ['--limit', '1', '-q', f"SELECT d.label, count(*) AS n FROM '{(workdir / 'j.parquet').as_posix()}' x JOIN '{(workdir / 'dim.parquet').as_posix()}' d ON x.v=d.v GROUP BY d.label ORDER BY d.label LIMIT 1", '-j', '1'], None, 2, '', 'zpq query: --limit conflicts with SQL LIMIT\n', None),
        ('limit:dupjoin:sql_flag_1', ['--limit', '1', '-q', f"SELECT x.k, count(*) AS n FROM '{(workdir / 'j.parquet').as_posix()}' x JOIN '{(workdir / 'j.parquet').as_posix()}' y ON x.v=y.v GROUP BY x.k HAVING count(*)>1 ORDER BY x.k", '-j', '1'], None, 0, '{"k":"a","n":4}\n', '', None),
        ('limit:dupjoin:sql_inline_1', ['-q', f"SELECT x.k, count(*) AS n FROM '{(workdir / 'j.parquet').as_posix()}' x JOIN '{(workdir / 'j.parquet').as_posix()}' y ON x.v=y.v GROUP BY x.k HAVING count(*)>1 ORDER BY x.k LIMIT 1", '-j', '1'], None, 0, '{"k":"a","n":4}\n', '', None),
        ('limit:dupjoin:sql_conflict', ['--limit', '1', '-q', f"SELECT x.k, count(*) AS n FROM '{(workdir / 'j.parquet').as_posix()}' x JOIN '{(workdir / 'j.parquet').as_posix()}' y ON x.v=y.v GROUP BY x.k HAVING count(*)>1 ORDER BY x.k LIMIT 1", '-j', '1'], None, 2, '', 'zpq query: --limit conflicts with SQL LIMIT\n', None),
        ('limit:staged:sql_flag_1_ord', ['--limit', '1', '-q', f"WITH c AS (SELECT k, sum(v) AS s FROM '{tp_sql}' GROUP BY k) SELECT k, s FROM c GROUP BY k, s ORDER BY k", '-j', '1'], None, 0, '{"k":"a","s":30}\n', '', None),
        ('limit:staged:sql_inline_1_ord', ['-q', f"WITH c AS (SELECT k, sum(v) AS s FROM '{tp_sql}' GROUP BY k) SELECT k, s FROM c GROUP BY k, s ORDER BY k LIMIT 1", '-j', '1'], None, 0, '{"k":"a","s":30}\n', '', None),
        ('limit:staged:sql_conflict', ['--limit', '1', '-q', f"WITH c AS (SELECT k, sum(v) AS s FROM '{tp_sql}' GROUP BY k) SELECT k, s FROM c GROUP BY k, s ORDER BY k LIMIT 1", '-j', '1'], None, 2, '', 'zpq query: --limit conflicts with SQL LIMIT\n', None),
        ('limit:staged:sql_flag_1_pipe', ['--limit', '1', '-q', f"WITH c AS (SELECT k, count(*) AS n FROM '{tp_sql}' GROUP BY k) SELECT n, count(*) AS g FROM c GROUP BY n", '-j', '1'], None, 0, '{"n":2,"g":2}\n', '', None),
        ('limit:csv:flags_grp_1', [tc, '--group-by', 'k', '--aggregate', 'count(*) AS n', '--limit', '1', '-j', '1'], None, 1, '', "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n  whole, by column, filtered or with expressions (--filter, --select, or\n  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n", None),
        ('limit:csv:flags_scalar_1', [tc, '--aggregate', 'count(*) AS n', '--limit', '1', '-j', '1'], None, 0, '{"n":4}\n', '', None),
        ('limit:csv:sql_flag_1', ['--limit', '1', '-q', f"SELECT k, count(*) AS n FROM '{tc_sql}' GROUP BY k", '-j', '1'], None, 1, '', "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n  whole, by column, filtered or with expressions (--filter, --select, or\n  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n", None),
        ('limit:csv:sql_inline_1', ['-q', f"SELECT k, count(*) AS n FROM '{tc_sql}' GROUP BY k LIMIT 1", '-j', '1'], None, 1, '', "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n  whole, by column, filtered or with expressions (--filter, --select, or\n  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n", None),
        ('limit:csv:sql_conflict', ['--limit', '1', '-q', f"SELECT k, count(*) AS n FROM '{tc_sql}' GROUP BY k LIMIT 1", '-j', '1'], None, 2, '', 'zpq query: --limit conflicts with SQL LIMIT\n', None),
    ]


def tight_memory_cases(workdir: Path):
    tq = str(workdir / "tight.parquet")
    return [
        ('int_grp', 1, [tq, "--group-by", "k", "--filter", "v >= 1000 AND s != 'val-00'", "--aggregate", "count(*) AS n, sum(v) AS sv, avg(f) AS af"], [('16KB', 1, MEM_ERR), ('32KB', 1, MEM_ERR), ('64KB', 1, MEM_ERR), ('128KB', 1, MEM_ERR), ('256KB', 1, MEM_ERR), ('512KB', 0, ""), ('1MB', 0, ""), ('2MB', 0, ""), ('4MB', 0, ""), ('8MB', 0, "")]),
        ('int_grp', 4, [tq, "--group-by", "k", "--filter", "v >= 1000 AND s != 'val-00'", "--aggregate", "count(*) AS n, sum(v) AS sv, avg(f) AS af"], [('16KB', 1, MEM_ERR), ('32KB', 1, MEM_ERR), ('64KB', 1, MEM_ERR), ('128KB', 1, MEM_ERR), ('256KB', 1, MEM_ERR), ('512KB', 0, ""), ('1MB', 0, ""), ('2MB', 0, ""), ('4MB', 0, ""), ('8MB', 0, "")]),
        ('str_grp', 1, [tq, "--group-by", "g", "--filter", "v > 500", "--aggregate", "count(*) AS n, sum(v) AS sv"], [('16KB', 1, MEM_ERR), ('32KB', 1, MEM_ERR), ('64KB', 1, MEM_ERR), ('128KB', 1, MEM_ERR), ('256KB', 1, MEM_ERR), ('512KB', 0, ""), ('1MB', 0, ""), ('2MB', 0, ""), ('4MB', 0, ""), ('8MB', 0, "")]),
        ('str_grp', 4, [tq, "--group-by", "g", "--filter", "v > 500", "--aggregate", "count(*) AS n, sum(v) AS sv"], [('16KB', 1, MEM_ERR), ('32KB', 1, MEM_ERR), ('64KB', 1, MEM_ERR), ('128KB', 1, MEM_ERR), ('256KB', 1, MEM_ERR), ('512KB', 0, ""), ('1MB', 0, ""), ('2MB', 0, ""), ('4MB', 0, ""), ('8MB', 0, "")]),
        ('scalar', 1, [tq, "--filter", "v >= 2000 AND k < 500", "--aggregate", "count(*) AS n, sum(v) AS sv, min(f) AS lo, max(f) AS hi"], [('512B', 0, ""), ('1KB', 0, ""), ('2KB', 0, ""), ('4KB', 0, ""), ('8KB', 0, ""), ('16KB', 0, ""), ('32KB', 0, ""), ('64KB', 0, ""), ('128KB', 0, ""), ('256KB', 0, ""), ('512KB', 0, ""), ('1MB', 0, ""), ('2MB', 0, ""), ('4MB', 0, ""), ('8MB', 0, "")]),
        ('expr_grp', 1, [tq, "--group-by", "k + 1 AS k1", "--filter", "v > 100", "--aggregate", "sum(v * 2) AS sv2, count(*) AS n"], [('16KB', 1, MEM_ERR), ('32KB', 1, MEM_ERR), ('64KB', 1, MEM_ERR), ('128KB', 0, ""), ('256KB', 0, ""), ('512KB', 0, ""), ('1MB', 0, ""), ('2MB', 0, ""), ('4MB', 0, ""), ('8MB', 0, "")]),
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--workdir", required=True, type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    workdir = args.workdir.resolve()
    make_fixtures(workdir)

    checks = 0
    failures = []
    for cid, cli_args, out_check, exp_rc, exp_out, exp_err, exp_exists in behavior_cases(workdir):
        checks += 1
        got = run_cli(binary, cli_args, workdir, out_check=out_check)
        want = (exp_rc, exp_out, exp_err, exp_exists)
        if got != want:
            failures.append(f"{cid}: got={got!r} want={want!r}")

    for qname, jobs, qargs, limits in tight_memory_cases(workdir):
        base_rc, base_out, base_err, _ = run_cli(binary, qargs + ["-j", str(jobs)], workdir)
        checks += 1
        if base_rc != 0 or base_err != "" or not base_out:
            failures.append(f"tight:{qname}:j{jobs}:base: rc={base_rc} err={base_err!r} out_len={len(base_out)}")
            continue
        for limit, exp_rc, exp_err in limits:
            checks += 1
            got_rc, got_out, got_err, _ = run_cli(
                binary, qargs + ["-j", str(jobs), "--max-memory", limit], workdir
            )
            want_out = base_out if exp_rc == 0 else ""
            if (got_rc, got_out, got_err) != (exp_rc, want_out, exp_err):
                failures.append(
                    f"tight:{qname}:j{jobs}:{limit}: got=({got_rc}, out_match={got_out == want_out}, {got_err!r}) "
                    f"want=({exp_rc}, out_match=True, {exp_err!r})"
                )

    print(f"group-meaning: {checks - len(failures)}/{checks} checks passed")
    for f in failures:
        print(f"group-meaning: FAIL {f}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
