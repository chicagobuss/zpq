"""Arrow streams from both engines: the same requests give the same columns, types and rows, or the same error.

Run from the repository root with a libzpq built with -Dengine-switch, else both turns run the one engine it has.
"""
import os
from pathlib import Path
import re
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "python"))
import zpq
import duckdb
import pyarrow as pa

ENGINES = ("today", "spine")


def requests(path, twin):
    """SQL, and the same kinds of query without it."""
    one = {"inputs": [path]}
    two = {"inputs": [path, twin]}
    by_sql = [
        "SELECT * FROM '{t}'",
        "SELECT i, s FROM '{t}' WHERE i % 7 = 3 ORDER BY i DESC LIMIT 100",
        "SELECT * FROM '{t}' WHERE i < 0",
        "SELECT i FROM '{t}' LIMIT 0",
        "SELECT count(*) AS n, sum(i) AS si, sum(d) AS sd, avg(f) AS af, min(day) AS lo, max(ts) AS hi FROM '{t}'",
        "SELECT k, count(*) AS n, sum(m) AS m, max(s) AS s FROM '{t}' GROUP BY k ORDER BY k",
        "SELECT s, count(*) AS n FROM '{t}' GROUP BY s ORDER BY n DESC, s NULLS LAST LIMIT 9",
        "SELECT i + 1 AS j, d * 2 AS e, upper(s) AS u, i > 5 AS b FROM '{t}' ORDER BY i",
        "SELECT nobody FROM '{t}'",
        "SELECT",
    ]
    return [{"sql": sql.replace("{t}", path)} for sql in by_sql] + [
        one,
        two,
        {**one, "columns": ["s", "i"]},
        {**one, "columns": ["a,b"]},
        {**one, "columns": ["i", "d"], "filter": "i > 4000"},
        {**one, "filter": "s = 'n3' AND k != 2"},
        {**one, "filter": "i < 0"},
        {**one, "select": "i, i * 2 AS twice, s", "filter": "k = 1"},
        {**one, "aggregate": "count(*) AS n, sum(i) AS s, min(f) AS lo, max(d) AS hi"},
        {**one, "aggregate": "sum(i)"},
        {**one, "aggregate": "sum(i) AS s", "filter": "i < 0"},
        {**one, "group_by": "k", "aggregate": "count(*) AS n, sum(d) AS d"},
        {**two, "group_by": "k,s", "aggregate": "count(*) AS n", "filter": "i >= 10"},
        {**one, "group_by": "k", "aggregate": "count(*) AS n, sum(i) AS s", "column_order": "s,k"},
        {**one, "group_by": "s"},
        {**one, "columns": ["nobody"]},
        {**one, "filter": "nobody = 1"},
        {**one, "filter": "i ="},
        {**one, "columns": ["i"], "select": "i"},
        {**one, "columns": ["i"], "aggregate": "count(*) AS n"},
        {"inputs": ["no/such.parquet"], "columns": ["i"]},
        {"inputs": []},
    ]


def ask(z, engine, request, **more):
    """The table, or what the error is called."""
    os.environ["ZPQ_ENGINE"] = engine
    try:
        with z.arrow({**request, **more}) as reader:
            return reader.read_all()
    except (zpq.ZpqError, pa.ArrowException, OSError) as e:
        # While rows are read an error is a text with the response in it.
        found = re.search(r'"reason": ?"(\w+)"', str(e))
        return "error " + (found[1] if found else str(e))


def rows(table):
    """In an order of their own: nobody promises one for groups. NaN is the same as NaN here."""
    return sorted(map(repr, zip(*(column.to_pylist() for column in table.columns))))


def main():
    saved = os.environ.get("ZPQ_ENGINE")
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
        differ = []
        try:
            with zpq.Zpq(max_memory="512MB") as z:
                asked = requests(path, twin)
                for request in asked:
                    for j in (1, 3):
                        today, new = (ask(z, engine, request, parallelism=j) for engine in ENGINES)
                        if isinstance(today, str) or isinstance(new, str):
                            same = today == new if isinstance(today, str) and isinstance(new, str) else False
                        else:
                            same = today.schema.equals(new.schema) and rows(today) == rows(new)
                        if not same:
                            differ.append((request, j, *(x if isinstance(x, str) else (x.schema, x.num_rows) for x in (today, new))))
        finally:
            if saved is None:
                os.environ.pop("ZPQ_ENGINE", None)
            else:
                os.environ["ZPQ_ENGINE"] = saved
    for one in differ:
        print(*one, sep="\n  ", file=sys.stderr)
    assert not differ, f"{len(differ)} of {2 * len(asked)} answers differ"
    print(f"Arrow differential: {len(asked)} requests, the same from both engines at 1 and 3 workers", flush=True)


if __name__ == "__main__":
    main()
