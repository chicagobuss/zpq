"""CLI Arrow IPC read-back, with an optional large-offset regression, and the output names of delimited aliases, and a NULL branch of a UNION ALL."""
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

    # Damage only the second row group's UTF-8 data, keeping the length and footer intact.
    data = source.read_bytes()
    assert data.count(b"bad-marker") == 1
    source.write_bytes(data.replace(b"bad-marker", b"\xffad-marker"))
    result = subprocess.run(cmd, capture_output=True)
    assert result.returncode and b"label" in result.stderr, result.stderr
    with pa.ipc.open_stream(result.stdout) as stream:
        assert stream.read_next_batch().equals(table.slice(0, 2).to_batches()[0])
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
            want = (result.to_arrow_table if hasattr(result, "to_arrow_table") else result.fetch_arrow_table)().to_pylist()
            arrow = pa.ipc.open_stream(subprocess.check_output([cli, "query", "--query", sql, "--format", "arrow"])).read_all()
            ndjson = [json.loads(line) for line in subprocess.check_output([cli, "query", "--query", sql, "--format", "ndjson"]).splitlines()]
            for fmt, got in (("arrow", arrow.to_pylist()), ("parquet", pq.read_table(out).to_pylist()), ("ndjson", ndjson)):
                assert got == want, (fmt, sql, got[:3], want[:3])
            assert arrow.schema.field("x").nullable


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
        if args.wide:
            wide_batch(args.cli, Path(tmp))
        if args.lib:
            subprocess.run(
                [sys.executable, "python/check_arrow_ipc.py", "--cli", args.cli, "--out", tmp],
                env={**os.environ, "ZPQ_LIB": args.lib}, check=True,
            )


if __name__ == "__main__":
    main()
