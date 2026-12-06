"""Fixtures for automatic plain-row ORDER BY worker-run (`ZPQ_ROWS_RUN`) path parity.

Creates three 240,000-row fixtures (10 row groups of 24,000 rows, safely inside the `row_auto` region
for `LIMIT 100000` with `rows_per_keep = 2`):
  - `rows_auto`: unsorted keys with NULLs, ties, and plain-encoded nullable strings so `row_auto`
    has sufficient footer metadata and picks `row_run` by default while `ZPQ_ROWS_RUN=0` takes `row_heap`.
  - `rows_auto_evicted_clean`: descending keys per row group with statistics off and undamaged `v` pages,
    the positive route-verification twin of `rows_auto_evicted` (`row_run` default vs `row_heap` disabled).
  - `rows_auto_evicted`: identical to `rows_auto_evicted_clean` except `v` data page 3 in row group 0 is
    damaged so default and `ZPQ_ROWS_RUN=0` both refuse with the exact declared `UnexpectedPage` error.
"""
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from datagen import corrupt as damage  # noqa: E402

GROUPS = 10
GROUP_ROWS = 24_000
ROWS = GROUPS * GROUP_ROWS
PAGES = dict(data_page_size=16384, write_batch_size=1024, compression=None, data_page_version="1.0")


def make_clean(path):
    ids = list(range(ROWS))
    keys = [None if i % 101 == 0 else ((i * 2654435761) % 100003) for i in ids]
    strings = [None if i % 97 == 0 else f"row-{i:06d}" for i in ids]
    table = pa.table({
        "id": pa.array(ids, type=pa.int64()),
        "k": pa.array(keys, type=pa.int64()),
        "s": pa.array(strings, type=pa.string()),
    })
    pq.write_table(table, path, row_group_size=GROUP_ROWS, write_statistics=True,
                   use_dictionary=False, **PAGES)


def make_evicted_clean(path):
    ids = list(range(ROWS))
    keys = [(GROUPS - 1 - (i // GROUP_ROWS)) * 1_000_000 + (i % GROUP_ROWS) for i in ids]
    vals = [i * 3 for i in ids]
    table = pa.table({
        "id": pa.array(ids, type=pa.int64()),
        "k": pa.array(keys, type=pa.int64()),
        "v": pa.array(vals, type=pa.int64()),
    })
    pq.write_table(table, path, row_group_size=GROUP_ROWS, write_statistics=False,
                   use_dictionary=False, **PAGES)


def make_evicted(path):
    make_evicted_clean(path)
    meta = pq.ParquetFile(path).metadata
    data = bytearray(pathlib.Path(path).read_bytes())
    damage.corrupt(data, meta, "1.0", 0, meta.schema.names.index("v"), 3)
    pathlib.Path(path).write_bytes(data)


if __name__ == "__main__":
    if len(sys.argv) != 4:
        raise SystemExit("usage: prepare_rows_parity.py CLEAN_PATH EVICTED_CLEAN_PATH EVICTED_PATH")
    make_clean(sys.argv[1])
    make_evicted_clean(sys.argv[2])
    make_evicted(sys.argv[3])
