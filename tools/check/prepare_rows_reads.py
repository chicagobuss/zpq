"""Row groups whose chunks are corrupt where only some plain-row ORDER BY routes read them.

The serial heap reads a row group's key columns, and its output columns only if a row of it entered the heap; the
parallel routes must read at least what it reads, or answer where it raises. Each file here damages chosen chunks: a
data page's definition-level length is replaced (tools/datagen/corrupt.py), so decoding that page fails with
UnexpectedPage and the row group and column it names. Statistics are off except where a file says otherwise, so row
groups are read in file order and nothing is ruled out by a bound.

    python tools/check/prepare_rows_reads.py PATH...      one path per name in NAMES, in order
"""
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from datagen import corrupt as damage  # noqa: E402

ROWS = 1000
PAGES = dict(data_page_size=400, write_batch_size=100, compression=None, data_page_version="1.0")


def group(first_key, n, sk, base):
    """One row group: `id`, the key `k` rising from `first_key`, the output-only `v`, and a string key `sk`."""
    ids = range(base, base + n)
    return {
        "id": pa.array(ids, type=pa.int64()),
        "k": pa.array([first_key + i for i in range(n)], type=pa.int64()),
        "v": pa.array([i * 3 for i in ids], type=pa.int64()),
        "sk": pa.array([f"{sk}{i:04d}" for i in range(n)] if sk else ["x"] * n),
    }


def write(path, firsts, faults, rows=ROWS, stats=False, sk=None, dictionary=False):
    """`firsts`: each row group's first key. `faults`: (row group, column name, page) to damage."""
    table = pa.concat_tables([pa.table(group(f, rows, sk[g] if sk else None, g * rows)) for g, f in enumerate(firsts)])
    pq.write_table(table, path, row_group_size=rows, write_statistics=stats,
                   use_dictionary=["sk"] if dictionary else False, **PAGES)
    meta = pq.ParquetFile(path).metadata
    data = bytearray(pathlib.Path(path).read_bytes())
    for rg, name, page in faults:
        damage.corrupt(data, meta, "1.0", rg, meta.schema.names.index(name), page)
    pathlib.Path(path).write_bytes(data)


NAMES = ["evicted", "discarded", "fullsort", "sparse", "dict", "outkey", "keyout", "same", "multi0", "multi1", "stats", "narrow"]


def make(name, path):
    if name == "evicted":
        # Row group 0 holds poor keys and a damaged output chunk; row group 1 holds the winners. LIMIT 10 fills the
        # heap from row group 0 first, so the heap reads its outputs, then every row is evicted.
        write(path, [1000, 0], [(0, "v", 3)])
    elif name == "discarded":
        # The same damage in a row group no row of which enters the heap: its outputs are never read.
        write(path, [0, 1000], [(1, "v", 3)])
    elif name == "fullsort":
        write(path, [2000, 1000, 0], [(2, "v", 3)])
    elif name == "sparse":
        # One row group of eighty pages; the ten winners sit in the first, and a page far from them is damaged.
        write(path, [0], [(0, "v", 40)], rows=8000)
    elif name == "dict":
        # The second row group's string keys all sort after the first's, so a dictionary bound rules it out, but one
        # of its key data pages is damaged and the serial heap decodes that page.
        write(path, [0, 0], [(1, "sk", 1)], sk=["a", "z"], dictionary=True)
    elif name == "outkey":
        # Each row group improves on the last, so the heap admits from every one and reads all their outputs in turn:
        # output damage in the first row group precedes key damage in the last.
        write(path, [3000, 2000, 1000, 0], [(0, "v", 3), (3, "k", 3)])
    elif name == "keyout":
        write(path, [3000, 2000, 1000, 0], [(0, "k", 3), (3, "v", 3)])
    elif name == "same":
        write(path, [3000, 2000, 1000, 0], [(1, "k", 3), (1, "v", 3)])
    elif name == "multi0":
        write(path, [3000, 2000], [(0, "v", 3)])
    elif name == "multi1":
        write(path, [1000, 0], [(0, "k", 3)])
    elif name == "stats":
        # Statistics on: the second row group's bound rules it out after the first, and its key chunk is damaged.
        write(path, [0, 5000], [(1, "k", 3)], stats=True)
    elif name == "narrow":
        # An 8-bit column holding one value past its type, well after the ten winners: decoding the chunk whole raises
        # IntOutOfRange, and passing over its pages would not.
        table = pa.table({"id": pa.array(range(ROWS), type=pa.int64()), "k": pa.array(range(ROWS), type=pa.int64()),
                          "a": pa.array([i % 100 for i in range(ROWS)], type=pa.int8())})
        pq.write_table(table, path, row_group_size=ROWS, write_statistics=False, use_dictionary=False, compression=None,
                       data_page_version="1.0")
        meta = pq.ParquetFile(path).metadata
        data = bytearray(pathlib.Path(path).read_bytes())
        damage.corrupt(data, meta, "1.0", 0, meta.schema.names.index("a"), 0, mode="value")
        pathlib.Path(path).write_bytes(data)
    else:
        raise SystemExit(f"unknown fixture {name}")


if __name__ == "__main__":
    for name, path in zip(NAMES, sys.argv[1:]):
        make(name, path)
