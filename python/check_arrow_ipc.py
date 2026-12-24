"""Read the CLI IPC stream in PyArrow, DuckDB and Polars against the C Stream ABI."""
import argparse
from decimal import Decimal
import io
from pathlib import Path
import subprocess

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from zpq import Zpq


def fixture(path):
    fields = {}
    for signed in (True, False):
        for bits in (8, 16, 32, 64):
            name = ("int" if signed else "uint") + str(bits)
            limit = 2 ** (bits - int(signed))
            fields[name] = (getattr(pa, name)(), [-limit if signed else 0, None, limit - 1])
    fields.update({
        "f32": (pa.float32(), [-1.25, None, 0.5]),
        "f64": (pa.float64(), [1e-15, 0.0, None]),
        "flag": (pa.bool_(), [True, None, False]),
        "text": (pa.string(), ["é界", "", None]),
        "blob": (pa.binary(), [None, b"", b"\x00\xff"]),
        "dec": (pa.decimal128(38, 8), [Decimal("-12345678901234567890.00000001"), None, Decimal(0)]),
        "day": (pa.date32(), [-1, 0, None]),
    })
    for unit in ("ms", "us", "ns"):
        fields["time_" + unit] = (
            pa.time32(unit) if unit == "ms" else pa.time64(unit), [0, None, 12345000]
        )
        for zone in (None, "UTC"):
            fields[f"ts_{unit}_{zone or 'local'}"] = (pa.timestamp(unit, zone), [-12345000, 0, None])
    table = pa.table({k: pa.array(values * 24000, type=ty) for k, (ty, values) in fields.items()})
    pq.write_table(table, path, row_group_size=67001)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    source = args.out / "ipc-types.parquet"
    output = args.out / "result.arrows"
    fixture(source)
    con = duckdb.connect()
    con.execute("SET memory_limit='1GB'")
    con.execute("SET threads=1")
    print(f"PyArrow {pa.__version__}, DuckDB {duckdb.__version__}, Polars {pl.__version__}", flush=True)
    with Zpq(max_memory="1GB") as z:
        for projection in ("*", "uint64, text", "count(*) AS n"):
            query = f"SELECT {projection} FROM '{source}'"
            if projection == "uint64, text":
                query += " LIMIT 0"
            with z.arrow({"sql": query, "max_memory": "1GB"}) as stream:
                expected = stream.read_all()
            cmd = [args.cli, "query", "--query", query, "--format", "arrow"]
            subprocess.run([*cmd, "-o", str(output)], check=True)
            wire = output.read_bytes()
            actual = pa.ipc.open_stream(wire).read_all()
            actual.validate(full=True)
            # This compares rows, order and types, not bytes: workers encode their own rows and memory bounds a batch,
            # so `-j` and `--max-memory` move the cuts between batches. docs/output-format.md says so. No other format's
            # bytes may depend on `-j`.
            everywhere = projection == "*"
            runs = [["-j", str(j)] for j in (range(1, 17) if everywhere else [1])]
            if everywhere:
                runs += [["-j", j, "--max-memory", limit] for j in ("1", "4") for limit in ("40MB", "100MB")]
            for run in runs:
                again = pa.ipc.open_stream(subprocess.check_output([*cmd, *run])).read_all()
                again.validate(full=True)
                assert again.schema.equals(actual.schema, check_metadata=True), (projection, run, again.schema)
                assert again.equals(actual), (projection, run)
            assert actual.equals(expected), (projection, actual.schema, expected.schema)
            # DuckDB imports IPC through an Arrow reader. Consumers can widen offsets,
            # time units and nullability, so compare values in the C stream's types.
            from_db = con.from_arrow(pa.ipc.open_stream(wire)).to_arrow_table()
            from_pl = pl.read_ipc_stream(io.BytesIO(wire)).to_arrow()
            for result in (from_db, from_pl):
                assert result.column_names == expected.column_names
                for name in expected.column_names:
                    wanted = expected[name]
                    assert result[name].cast(wanted.type).equals(wanted), (projection, name)
            print(f"PASS {projection}: {actual.num_rows} rows, {actual.num_columns} columns", flush=True)
    for name in ("list_int64", "decimal_precision40"):
        path = Path("ci/fixtures/parquet") / f"{name}.parquet"
        refused = subprocess.run([args.cli, "query", str(path), "--format", "arrow"], capture_output=True)
        assert refused.returncode and not refused.stdout and refused.stderr, name
        print(f"PASS {name}: {refused.stderr.decode().strip()}", flush=True)


if __name__ == "__main__":
    main()
