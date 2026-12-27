"""Arrow streams, by SQL and by the fields of a request: names, types and rows, or the name of the refusal.

DuckDB says which rows are right and SQL says the same thing for a request without it. The types are written out here:
DuckDB gives some sums and averages others. Run from the repository root (tests/libzpq/run.sh does).
"""
from decimal import Decimal
import os
from pathlib import Path
import re
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "python"))
import zpq
import duckdb
import pyarrow as pa

COLUMNS = ("i int64, k int32, f double, s string, d decimal128(12, 2), m decimal128(30, 3), day date32[day], "
           "ts timestamp[us], b bool, u uint8, g float, bin binary, a,b int64")


def requests(path, twin):
    """The request, what DuckDB is asked for the same rows (None: the request's own SQL), and the types of its columns or
    the refusal's name."""
    one = {"inputs": [path]}
    two = {"inputs": [path, twin]}
    both = "(SELECT * FROM '{t}' UNION ALL SELECT * FROM '{twin}')"
    by_sql = [
        ("SELECT * FROM '{t}'", COLUMNS),
        ("SELECT i, s FROM '{t}' WHERE i % 7 = 3 ORDER BY i DESC LIMIT 100", "i int64, s string"),
        ("SELECT * FROM '{t}' WHERE i < 0", COLUMNS),
        ("SELECT i FROM '{t}' LIMIT 0", "i int64"),
        ("SELECT count(*) AS n, sum(i) AS si, sum(d) AS sd, avg(f) AS af, min(day) AS lo, max(ts) AS hi FROM '{t}'",
         "n int64, si int64, sd decimal128(38, 2), af double, lo date32[day], hi timestamp[us]"),
        ("SELECT k, count(*) AS n, sum(m) AS m, max(s) AS s FROM '{t}' GROUP BY k ORDER BY k",
         "k int32, n int64, m decimal128(38, 3), s string"),
        ("SELECT s, count(*) AS n FROM '{t}' GROUP BY s ORDER BY n DESC, s NULLS LAST LIMIT 9", "s string, n int64"),
        ("SELECT i + 1 AS j, d * 2 AS e, upper(s) AS u, CASE WHEN i > 5 THEN TRUE ELSE FALSE END AS b "
         "FROM '{t}' ORDER BY i",
         "j int64, e decimal128(22, 2), u string, b bool"),
        ("SELECT nobody FROM '{t}'", "UnknownColumn"),
        ("SELECT", "SqlParseError"),
    ]
    by_field = [
        (one, "SELECT * FROM '{t}'", COLUMNS),
        (two, "SELECT * FROM " + both, COLUMNS),
        ({**one, "columns": ["s", "i"]}, "SELECT i, s FROM '{t}'", "i int64, s string"),  # in the file's order
        ({**one, "columns": ["a,b"]}, """SELECT "a,b" FROM '{t}'""", "a,b int64"),
        ({**one, "columns": ["i", "d"], "filter": "i > 4000"}, "SELECT i, d FROM '{t}' WHERE i > 4000",
         "i int64, d decimal128(12, 2)"),
        ({**one, "filter": "s = 'n3' AND k != 2"}, "SELECT * FROM '{t}' WHERE s = 'n3' AND k != 2", COLUMNS),
        ({**one, "filter": "i < 0"}, "SELECT * FROM '{t}' WHERE i < 0", COLUMNS),
        ({**one, "select": "i, i * 2 AS twice, s", "filter": "k = 1"}, "SELECT i, i * 2 AS twice, s FROM '{t}' WHERE k = 1",
         "i int64, twice int64, s string"),
        ({**one, "aggregate": "count(*) AS n, sum(i) AS s, min(f) AS lo, max(d) AS hi"},
         "SELECT count(*) AS n, sum(i) AS s, min(f) AS lo, max(d) AS hi FROM '{t}'",
         "n int64, s int64, lo double, hi decimal128(12, 2)"),
        ({**one, "aggregate": "sum(i)"}, "SELECT sum(i) FROM '{t}'", "sum int64"),
        ({**one, "aggregate": "sum(i) AS s", "filter": "i < 0"}, "SELECT sum(i) AS s FROM '{t}' WHERE i < 0", "s int64"),
        ({**one, "group_by": "k", "aggregate": "count(*) AS n, sum(d) AS d"},
         "SELECT k, count(*) AS n, sum(d) AS d FROM '{t}' GROUP BY k", "k int32, n int64, d decimal128(38, 2)"),
        ({**two, "group_by": "k,s", "aggregate": "count(*) AS n", "filter": "i >= 10"},
         "SELECT k, s, count(*) AS n FROM " + both + " WHERE i >= 10 GROUP BY k, s", "k int32, s string, n int64"),
        ({**one, "group_by": "k", "aggregate": "count(*) AS n, sum(i) AS s", "column_order": "s,k"},
         "SELECT sum(i) AS s, k FROM '{t}' GROUP BY k", "s int64, k int32"),
        ({**one, "group_by": "s"}, "SELECT s FROM '{t}' GROUP BY s", "s string"),
        ({**one, "columns": ["nobody"]}, None, "UnknownColumn"),
        ({**one, "filter": "nobody = 1"}, None, "UnknownColumn"),
        ({**one, "filter": "i ="}, None, "BadOperator"),
        ({**one, "columns": ["i"], "select": "i"}, None, "AggregateMutexWithSelect"),
        ({**one, "columns": ["i"], "aggregate": "count(*) AS n"}, None, "AggregateMutexWithSelect"),
        ({"inputs": ["no/such.parquet"], "columns": ["i"]}, None, "OpenFailed"),
    ]
    fill = lambda sql: sql and sql.replace("{t}", path).replace("{twin}", twin)
    return [({"sql": fill(sql)}, fill(sql), what) for sql, what in by_sql] + [(r, fill(sql), what) for r, sql, what in by_field]


def ask(z, request):
    """The table, or what the refusal is called."""
    try:
        with z.arrow(request) as reader:
            return reader.read_all()
    except (zpq.ZpqError, pa.ArrowException, OSError) as e:
        # While rows are read an error is a text with the response in it.
        found = re.search(r'"reason": ?"(\w+)"', str(e))
        return found[1] if found else str(e)


def rows(columns, ordered):
    """Text that is the same for the same value. In an order of their own where the query promises none."""
    out = [tuple(str(v.normalize()) if isinstance(v, Decimal) else repr(v) for v in row) for row in columns]
    return out if ordered else sorted(out)


def main():
    with tempfile.TemporaryDirectory(dir=os.environ.get("ZPQ_TEST_PARQUET_DIR"), prefix="zpq-arrow-") as d:
        path, twin = str(Path(d) / "a.parquet"), str(Path(d) / "b.parquet")
        con = duckdb.connect()
        for to, begin in ((path, 0), (twin, 5000)):
            con.execute(f"""COPY (SELECT i::BIGINT AS i, (i % 5)::INTEGER AS k, (i % 101 - 50)::DOUBLE / 4 AS f,
                CASE WHEN i % 11 = 0 THEN NULL ELSE 'n' || (i % 17) END AS s, (i % 503 - 250)::DECIMAL(12,2) AS d,
                (i * 1000000007)::DECIMAL(30,3) AS m, DATE '2020-01-01' + (i % 900)::INTEGER AS day,
                TIMESTAMP '2021-03-04 05:06:07' + INTERVAL (i) SECOND AS ts, CASE WHEN i % 3 = 0 THEN NULL ELSE i % 2 = 0 END AS b,
                (i % 200)::UTINYINT AS u, i::FLOAT AS g, encode('x' || i) AS bin, i AS "a,b"
                FROM range({begin}, {begin} + 5000) t(i)) TO '{to}' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)""")
        asked, differ = requests(path, twin), []
        with zpq.Zpq(max_memory="512MB") as z:
            for request, sql, what in asked:
                ordered = "ORDER BY" in (sql or "")
                want = None if " " not in what else rows(con.execute(sql).fetchall(), ordered)
                for j in (1, 3):
                    got = ask(z, {**request, "parallelism": j})
                    if isinstance(got, str):
                        if got != what:
                            differ.append((request, j, f"answered {got}", f"expected {what}"))
                        continue
                    types = ", ".join(f"{field.name} {field.type}" for field in got.schema)
                    if types != what:
                        differ.append((request, j, types, f"expected {what}"))
                    elif rows(zip(*(column.to_pylist() for column in got.columns)), ordered) != want:
                        differ.append((request, j, f"{got.num_rows} rows that aren't DuckDB's {len(want)}"))
    for one in differ:
        print(*one, sep="\n  ", file=sys.stderr)
    assert not differ, f"{len(differ)} of {2 * len(asked)} answers differ"
    print(f"Arrow answers: {len(asked)} requests at 1 and 3 workers, with DuckDB's rows", flush=True)


if __name__ == "__main__":
    main()
