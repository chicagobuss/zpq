"""CLI Arrow IPC read-back, with an optional large-offset regression."""
import argparse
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
        if args.wide:
            wide_batch(args.cli, Path(tmp))
        if args.lib:
            subprocess.run(
                [sys.executable, "python/check_arrow_ipc.py", "--cli", args.cli, "--out", tmp],
                env={**os.environ, "ZPQ_LIB": args.lib}, check=True,
            )


if __name__ == "__main__":
    main()
