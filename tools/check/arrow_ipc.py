"""CLI Arrow IPC read-back, with an optional large-offset regression, and the output names of delimited aliases, a NULL branch of a UNION ALL, and the TRUE, FALSE and NULL literals."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq


def wide_batch(cli, work):
    n = 65_536
    strings = [c * 34_000 for c in "abcd"]
    values = pa.DictionaryArray.from_arrays(pa.array(list(range(4)) * (n // 4)), pa.array(strings))
    source = work / "wide.parquet"
    output = work / "wide.arrows"
    pq.write_table(pa.table({"s": values}), source, row_group_size=n)
    assert pq.ParquetFile(source).num_row_groups == 1
    subprocess.run([cli, "query", source, "--format", "arrow", "--max-memory", "16GB", "-o", output], check=True)
    with pa.memory_map(str(output)) as mapped:
        rows = batches = 0
        for batch in pa.ipc.open_stream(mapped):
            assert batch.num_rows > 0
            col = batch.column(0)
            assert col.type == pa.string()
            assert col[0].as_py() == strings[rows % 4]
            rows += batch.num_rows
            assert col[-1].as_py() == strings[(rows - 1) % 4]
            batches += 1
        assert rows == n and batches >= 2, (rows, batches)


def smoke(cli, work):
    source = work / "rows.parquet"
    table = pa.table({"n": [1, None, 3], "label": ["one", None, "bad-marker"]})
    pq.write_table(table, source, row_group_size=2, compression="NONE", use_dictionary=False,
                   write_statistics=False)
    cmd = [cli, "query", source, "--format", "arrow", "-j", "1"]
    assert pa.ipc.open_stream(subprocess.check_output(cmd)).read_all().equals(table)

    # Damage only the last row's UTF-8 data, keeping the length and footer intact. By then a batch is out, and what
    # follows it has to look broken off.
    n = 150_000
    table = pa.table({"n": range(n), "label": ["good"] * (n - 1) + ["bad-marker"]})
    pq.write_table(table, source, row_group_size=70_000, compression="NONE", use_dictionary=False,
                   write_statistics=False)
    data = source.read_bytes()
    assert data.count(b"bad-marker") == 1
    source.write_bytes(data.replace(b"bad-marker", b"\xffad-marker"))
    result = subprocess.run(cmd, capture_output=True)
    assert result.returncode and b"label" in result.stderr, result.stderr
    with pa.ipc.open_stream(result.stdout) as stream:
        first = stream.read_next_batch()
        assert first.num_rows and pa.table(first).equals(table.slice(0, first.num_rows))
        try:
            stream.read_all()
        except (OSError, pa.ArrowInvalid):
            pass
        else:
            raise AssertionError("reader accepted a truncated stream")


# What a SELECT item's alias names, spelled with each delimiter. DuckDB reads "n", `n` and 'n' as n and "a""b" as a"b;
# it refuses [n] and zpq reads it as n.
ALIASES = [("n", "n"), ('"n"', "n"), ("`n`", "n"), ("'n'", "n"), ("[n]", "n"), ('"a""b"', 'a"b'), ("'it''s'", "it's")]
ALIAS_SHAPES = [
    "SELECT v AS {a} FROM '{p}'",
    "SELECT count(*) AS {a} FROM '{p}'",
    "SELECT v + 1 AS {a}, sum(v) OVER (ORDER BY v) AS w FROM '{p}'",
    "WITH t AS (SELECT v FROM '{p}') SELECT v AS {a} FROM t",
    "SELECT v AS {a} FROM '{p}' UNION ALL SELECT v FROM '{p}'",
    "SELECT v AS {a} FROM (SELECT v FROM '{p}') ORDER BY {a}",
]


def alias_headers(cli, work):
    """Every output format names an aliased column by the alias's text, and DuckDB agrees where it reads the alias."""
    import duckdb

    source = work / "alias.parquet"
    pq.write_table(pa.table({"v": [3, 1, 2]}), source)
    for spelled, name in ALIASES:
        for shape in ALIAS_SHAPES:
            sql = shape.format(a=spelled, p=source)
            out = work / "alias.out.parquet"
            ndjson = subprocess.check_output([cli, "query", "--query", sql, "--format", "ndjson"])
            arrow = pa.ipc.open_stream(subprocess.check_output([cli, "query", "--query", sql, "--format", "arrow"])).schema.names
            out.unlink(missing_ok=True)
            subprocess.run([cli, "query", "--query", sql, "-o", out], check=True)
            names = {
                "ndjson": list(json.loads(ndjson.splitlines()[0])),
                "arrow": arrow,
                "parquet": pq.read_schema(out).names,
            }
            for fmt, got in names.items():
                assert got[0] == name, (fmt, sql, got)
            try:
                duck = [d[0] for d in duckdb.connect().execute(sql).description]
            except duckdb.Error:
                continue  # DuckDB refuses the spelling ([n]): nothing to agree with
            assert duck[0] == name and names["arrow"] == duck, (sql, duck, names["arrow"])


def union_null(cli, work):
    """A NULL literal in any branch of a UNION ALL takes the other branches' type, in every output format, as DuckDB's."""
    import duckdb

    source = work / "union_null.parquet"
    pq.write_table(pa.table({"id": [1, 2, 3], "d": [1.5, 2.5, None], "s": ["a", "b", "c"]}), source)
    for column in ("d", "s"):
        for position in range(3):
            branches = [f"SELECT id, {i} AS b, {'NULL' if i == position else column} AS x FROM '{source}'" for i in range(3)]
            sql = "SELECT id, b, x FROM (" + " UNION ALL ".join(branches) + ") ORDER BY id, b"
            out = work / "union_null.out.parquet"
            out.unlink(missing_ok=True)
            subprocess.run([cli, "query", "--query", sql, "-o", out], check=True)
            result = duckdb.connect().execute(sql)
            want = result.to_arrow_table().to_pylist()
            arrow = pa.ipc.open_stream(subprocess.check_output([cli, "query", "--query", sql, "--format", "arrow"])).read_all()
            ndjson = [json.loads(line) for line in subprocess.check_output([cli, "query", "--query", sql, "--format", "ndjson"]).splitlines()]
            for fmt, got in (("arrow", arrow.to_pylist()), ("parquet", pq.read_table(out).to_pylist()), ("ndjson", ndjson)):
                assert got == want, (fmt, sql, got[:3], want[:3])
            assert arrow.schema.field("x").nullable


# SUM over integers is INT64 in typed output and refuses past it (AggIntTooWide); `SUM(CAST(x AS DECIMAL(38,0)))` is the
# lossless escape, and answers as DuckDB does in every shape the engine runs a sum through.
HUGEINT_SHAPES = {
    "plain": "SELECT sum(CAST(w AS DECIMAL(38,0))) AS s FROM '{p}'",
    "cancel": "SELECT sum(CAST(c AS DECIMAL(38,0))) AS s, sum(CAST(v AS DECIMAL(38,0))) AS t FROM '{p}'",
    "group": "SELECT g, sum(CAST(w AS DECIMAL(38,0))) AS s FROM '{p}' GROUP BY g ORDER BY g",
    "group-cancel": "SELECT g, sum(CAST(c AS DECIMAL(38,0))) AS s FROM '{p}' GROUP BY g ORDER BY g",
    "group-wide": "SELECT id % 5000 AS k, sum(CAST(w AS DECIMAL(38,0))) AS s FROM '{p}' GROUP BY k ORDER BY k",
    "cte": "WITH c AS (SELECT g, CAST(w AS DECIMAL(38,0)) AS d FROM '{p}') SELECT g, sum(d) AS s FROM c GROUP BY g ORDER BY g",
    "derived": "SELECT sum(d) AS s FROM (SELECT CAST(w AS DECIMAL(38,0)) AS d FROM '{p}' WHERE g < 10)",
    "union": "SELECT g, sum(d) AS s FROM (SELECT g, CAST(w AS DECIMAL(38,0)) AS d FROM '{p}' UNION ALL "
             "SELECT g, CAST(v AS DECIMAL(38,0)) AS d FROM '{p}') GROUP BY g ORDER BY g",
    "window": "SELECT id, sum(CAST(w AS DECIMAL(38,0))) OVER (PARTITION BY g) AS s FROM '{p}' WHERE id < 2000 ORDER BY id",
    "window-running": "SELECT id, sum(CAST(c AS DECIMAL(38,0))) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s "
                      "FROM '{p}' WHERE id < 200 ORDER BY id",
    "nested": "WITH c AS (SELECT g, sum(CAST(w AS DECIMAL(38,0))) AS s FROM '{p}' GROUP BY g) SELECT sum(s) AS t, max(s) AS m FROM c",
    "filter": "SELECT sum(CAST(w AS DECIMAL(38,0))) FILTER (WHERE g < 100) AS s FROM '{p}'",
    "u64-plain": "SELECT sum(CAST(u AS DECIMAL(38,0))) AS s, max(CAST(u AS DECIMAL(38,0))) AS m FROM '{p}'",
    "u64-group": "SELECT g, sum(CAST(u AS DECIMAL(38,0))) AS s FROM '{p}' GROUP BY g ORDER BY g",
}


def hugeint_escape(cli, work):
    import duckdb

    source = work / "hugeint.parquet"
    con = duckdb.connect()
    con.execute(f"""COPY (SELECT (i % 997)::INTEGER AS g, i::BIGINT AS id,
        (CASE i % 3 WHEN 0 THEN 3000000000000000000 WHEN 1 THEN -2999999999999999999 ELSE i END)::BIGINT AS v,
        (CASE WHEN i % 11 = 0 THEN NULL ELSE 4000000000000000000 END)::BIGINT AS w,
        (CASE WHEN i % 7 = 0 THEN NULL WHEN i % 5 = 0 THEN 18446744073709551615::UBIGINT - (i % 13)::UBIGINT
              WHEN i % 5 = 1 THEN 9223372036854775808::UBIGINT + (i % 101)::UBIGINT ELSE (i % 1000)::UBIGINT END) AS u,
        (CASE i % 4 WHEN 0 THEN 9000000000000000000 WHEN 1 THEN -9000000000000000000 WHEN 2 THEN 9000000000000000000
                    ELSE -8999999999999999990 END)::BIGINT AS c
        FROM range(30000) t(i)) TO '{source}' (FORMAT PARQUET, ROW_GROUP_SIZE 10000)""")
    for name, shape in HUGEINT_SHAPES.items():
        sql = shape.format(p=source)
        want = con.execute(sql).to_arrow_table()
        for env in ({}, {"ZPQ_DIRECT_HASH_FOLD": "1"}):
            out = subprocess.run([cli, "query", "--query", sql, "--format", "arrow"], capture_output=True,
                                 env={**os.environ, **env})
            assert out.returncode == 0, (name, env, out.stderr)
            got = pa.ipc.open_stream(out.stdout).read_all()
            assert got.column_names == want.column_names, (name, got.column_names, want.column_names)
            for field, ref in zip(got.schema, want.schema):
                if pa.types.is_decimal(ref.type):
                    assert field.type == ref.type, (name, env, field.name, field.type, ref.type)
            for have, expect in zip(got.to_pylist(), want.to_pylist()):
                for key, value in expect.items():
                    if isinstance(value, float):
                        assert abs(have[key] - value) <= abs(value) * 1e-12, (name, env, key, have[key], value)
                    else:
                        assert have[key] == value, (name, env, key, have[key], value)
            assert got.num_rows == want.num_rows, (name, env, got.num_rows, want.num_rows)
    # A SUM over integers past INT64 still refuses in typed output, naming the cast that does not.
    refused = subprocess.run([cli, "query", "--query", f"SELECT sum(w) AS s FROM '{source}'", "--format", "arrow"],
                             capture_output=True)
    assert refused.returncode != 0 and b"DECIMAL(38,0)" in refused.stderr, refused.stderr


def literal_kinds(cli, work):
    """TRUE, FALSE and NULL as select items: DuckDB's values and, in Arrow and Parquet, a BOOLEAN and an all-NULL integer."""
    import duckdb

    source = work / "literals.parquet"
    pq.write_table(pa.table({"id": [1, 2, 3], "g": [1, 2, 1]}), source)
    for items in ("TRUE AS t, FALSE AS f, NULL AS n", "true AS t, null AS n", "CASE WHEN g = 1 THEN TRUE ELSE FALSE END AS t, CASE WHEN g = 1 THEN TRUE END AS u"):
        sql = f"SELECT id, {items} FROM '{source}' ORDER BY id"
        out = work / "literals.out.parquet"
        out.unlink(missing_ok=True)
        subprocess.run([cli, "query", "--query", sql, "-o", out], check=True)
        result = duckdb.connect().execute(sql)
        want = (result.to_arrow_table if hasattr(result, "to_arrow_table") else result.fetch_arrow_table)().to_pylist()
        arrow = pa.ipc.open_stream(subprocess.check_output([cli, "query", "--query", sql, "--format", "arrow"])).read_all()
        ndjson = [json.loads(line) for line in subprocess.check_output([cli, "query", "--query", sql, "--format", "ndjson"]).splitlines()]
        for fmt, got in (("arrow", arrow.to_pylist()), ("parquet", pq.read_table(out).to_pylist()), ("ndjson", ndjson)):
            assert got == want, (fmt, sql, got, want)
        for field in arrow.schema:
            if field.name in ("t", "f", "u"):
                assert field.type == pa.bool_(), (sql, field)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wide", action="store_true")
    parser.add_argument("--lib", help="Run the mixed-type matrix against this libzpq build")
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.work) as tmp:
        smoke(args.cli, Path(tmp))
        alias_headers(args.cli, Path(tmp))
        union_null(args.cli, Path(tmp))
        hugeint_escape(args.cli, Path(tmp))
        literal_kinds(args.cli, Path(tmp))
        if args.wide:
            wide_batch(args.cli, Path(tmp))
        if args.lib:
            subprocess.run(
                [sys.executable, "python/check_arrow_ipc.py", "--cli", args.cli, "--out", tmp],
                env={**os.environ, "ZPQ_LIB": args.lib}, check=True,
            )


if __name__ == "__main__":
    main()
