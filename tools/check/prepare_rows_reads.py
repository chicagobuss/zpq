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
from datagen import parquet as footer  # noqa: E402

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


def annotate_decimal(path, precision, scale):
    """Annotate the BYTE_ARRAY column `d` as DECIMAL(precision, scale), by rewriting the footer."""
    def annotate(meta, _body):
        for leaf in footer.field(meta, 2)[2][1]:
            name = footer.field(leaf, 4)
            if name and name[2] == b"d":
                leaf += [[6, footer.T_I32, 5], [7, footer.T_I32, scale], [8, footer.T_I32, precision],
                         [10, footer.T_STRUCT, [[5, footer.T_STRUCT, [[1, footer.T_I32, scale],
                                                                      [2, footer.T_I32, precision]]]]]]

    footer.rewrite_footer(pathlib.Path(path), annotate)


def decimal_file(path, bad_row=None, precision=18, scale=2):
    """`d` is a BYTE_ARRAY annotated DECIMAL, which no writer here makes: its rows are four-byte two's-complement
    integers, and `bad_row` holds seventeen bytes, wider than any DECIMAL value, which converting the column raises
    DecimalByteWidthTooLarge on. The keys rise with the row, so the ten winners are the first ten rows."""
    values = [(i * 7 - 1000).to_bytes(4, "big", signed=True) for i in range(ROWS)]
    if bad_row is not None:
        values[bad_row] = b"\x01" * 17
    ids = range(ROWS)
    table = pa.table({"id": pa.array(ids, type=pa.int64()), "k": pa.array(ids, type=pa.int64()),
                      "v": pa.array([i * 3 for i in ids], type=pa.int64()), "d": pa.array(values, type=pa.binary()),
                      "sk": pa.array([f"s{i:04d}" for i in ids])})
    pq.write_table(table, path, row_group_size=ROWS, write_statistics=False, use_dictionary=False, **PAGES)

    annotate_decimal(path, precision, scale)


NAMES = ["evicted", "discarded", "fullsort", "sparse", "dict", "outkey", "keyout", "same", "multi0", "multi1", "stats",
         "narrow", "decimal", "baddecimal", "evicted-clean", "stats-clean", "outkey-clean"]

# Inputs big enough for the executor's own choice of the worker-run route (keep 100,000 and up, over ten times as many
# rows): eleven row groups of 100,000, each better than the one before it, so the winners are the last one's and the
# heap admits from, and then evicts, every one before it.
BIG = ["bigclean", "bigevicted", "bigdecimal", "bigstats", "bigsorted"]
BIG_GROUPS, BIG_ROWS = 11, 100_000
BIG_PAGES = dict(data_page_size=65536, write_batch_size=1024, compression=None, data_page_version="1.0")


def make_big(name, path):
    import numpy as np

    n = BIG_GROUPS * BIG_ROWS
    rows = np.arange(n)
    keys = (BIG_GROUPS - 1 - rows // BIG_ROWS) * 10_000_000 + rows % BIG_ROWS
    if name == "bigstats":  # overlapping row groups, with statistics: the heap can pass over none of them
        keys = np.random.default_rng(7).integers(0, 1_000_000_000, n)
    if name == "bigsorted":  # ascending in file order, with statistics: the heap passes over all but the first
        keys = rows
    columns = {"id": pa.array(rows), "k": pa.array(keys), "v": pa.array(rows * 3)}
    if name == "bigdecimal":
        values = [(i * 7 - 1000).to_bytes(4, "big", signed=True) for i in range(n)]
        values[400] = b"\x01" * 17  # in the worst row group, which no winner is in
        columns["d"] = pa.array(values, type=pa.binary())
    pq.write_table(pa.table(columns), path, row_group_size=BIG_ROWS, write_statistics=name in ("bigstats", "bigsorted"),
                   use_dictionary=False, **BIG_PAGES)
    if name == "bigevicted":
        meta = pq.ParquetFile(path).metadata
        data = bytearray(pathlib.Path(path).read_bytes())
        damage.corrupt(data, meta, "1.0", 0, meta.schema.names.index("v"), 3)
        pathlib.Path(path).write_bytes(data)
    if name == "bigdecimal":
        annotate_decimal(path, 18, 2)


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
    elif name == "evicted-clean":
        write(path, [1000, 0], [])
    elif name == "stats-clean":
        write(path, [0, 5000], [], stats=True)
    elif name == "outkey-clean":
        write(path, [3000, 2000, 1000, 0], [])
    elif name == "decimal":
        decimal_file(path)
    elif name == "baddecimal":
        # Row 400 is no winner and is not kept by the WHERE of the cases that have one, and its chunk is still the
        # serial heap's to decode whole.
        decimal_file(path, bad_row=400)
    else:
        raise SystemExit(f"unknown fixture {name}")


if __name__ == "__main__":
    for name, path in zip(NAMES, sys.argv[1:]):
        make(name, path)
