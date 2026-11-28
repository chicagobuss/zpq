"""String GROUP BY keys with float sums: dictionary-coded keys over high-cardinality row groups.

Arguments: two parts with different dictionaries per row group and per file (the second falls back to PLAIN part-way
through each key chunk); then a gated file whose dictionary-coded `c` page over rows [8192, 16384), where every key is
NULL, is corrupt (as are no other columns'); then the same rows uncorrupted, for the oracle; then one dictionary-coded
payload of each kind (DECIMAL on INT64, INT96, INT64, DOUBLE, FLOAT, string, small INT32) beside a string key, two
row groups with different dictionaries, for the folds that do and do not read a gated payload's codes.

Each part's row groups hold more than 4096 distinct keys, about half the keys are NULL, and some keys are empty or
differ only past byte 16. `c` sums exactly (quarters) and ties at the cut; `u` does not sum exactly, so its bits show
the order the rows were added in.
"""
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(pathlib.Path(__file__).parent))
from prepare_conjunct_gate import pages  # noqa: E402

ROWS = 24_576
POOL = 9_000
SPECIAL = ["", "i-0123456789abcdef-a", "i-0123456789abcdef-b", "i-0123456789abcdef"]


def key(i, salt):
    if i % 2 == 1:
        return None
    j = (i * 7919 + salt * 104729) % (POOL + len(SPECIAL))
    return SPECIAL[j - POOL] if j >= POOL else f"i-{j * 2654435761 % 2**64:016x}"


def part(out, file_index):
    rgs = 3
    k = [key(i, rg + 3 * file_index) for rg in range(rgs) for i in range(ROWS)]
    c = [float((i * 31) % 9) / 4 for i in range(rgs * ROWS)]
    u = [((i * 7919) % 100_003) / 7.0 + 0.0123457 for i in range(rgs * ROWS)]
    pq.write_table(
        pa.table({"k": pa.array(k, pa.string()), "c": pa.array(c, pa.float64()), "u": pa.array(u, pa.float64())}),
        out,
        row_group_size=ROWS,
        use_dictionary=True,
        data_page_size=4096,
        dictionary_pagesize_limit=48 * 1024 if file_index else 1 << 20,
        write_statistics=False,
    )


def gated(out, corrupt):
    n = 32_768
    k = [None if 8192 <= i < 16384 or i % 3 == 2 else f"node-{(i * 7919) % 6007:05d}-suffix-{i % 5}" for i in range(n)]
    c = [float(i % 7) / 4 for i in range(n)]
    # Dictionary-coded INT96 and UINT_32 payloads too, whose gated pages switch a coded read to values.
    ns = [86_400_000_000_000 * (i % 11) + i % 3 for i in range(n)]
    w = [4_000_000_000 + i % 13 for i in range(n)]
    pq.write_table(
        pa.table({"k": pa.array(k, pa.string()), "c": pa.array(c, pa.float64()),
                  "t": pa.array(ns, pa.timestamp("ns")), "ns": pa.array(ns, pa.int64()), "w": pa.array(w, pa.uint32())}),
        out,
        row_group_size=n,
        use_dictionary=["k", "c", "t", "w"],
        use_deprecated_int96_timestamps=True,
        compression=None,
        data_page_size=1024,
        data_page_version="1.0",
        write_statistics=False,
    )
    if not corrupt:
        return
    orig = out.read_bytes()
    meta = pq.ParquetFile(out).metadata
    pp = pages(orig, meta, 0, 1)
    p = next(x for x in pp if x[2] >= 8192 and x[2] + x[3] <= 16384)
    data = bytearray(orig)
    # The page's definition-level length: no reader can decode it.
    data[p[0] : p[0] + 4] = b"\xff\xff\xff\xff"
    out.write_bytes(data)


def kinds(out):
    rows = 20_000
    n = 2 * rows
    k = [None if i % 4 == 3 else f"i-{(i * 7919 + i // rows * 31) % 5003:05d}" for i in range(n)]
    cents = [(i * 7919) % 2001 - 1000 for i in range(n)]
    ns = [86_400_000_000_000 * ((i * 13) % 17) - 1 + i % 3 for i in range(n)]
    pq.write_table(
        pa.table({
            "k": pa.array(k, pa.string()),
            "dec": pa.array([None if i % 29 == 0 else c for i, c in enumerate(cents)], pa.int64()).cast(
                pa.decimal128(22, 0)).cast(pa.decimal128(18, 4), safe=False),
            "t": pa.array(ns, pa.timestamp("ns")),
            "ns": pa.array(ns, pa.int64()),
            "i": pa.array([None if i % 31 == 0 else c for i, c in enumerate(cents)], pa.int64()),
            "f": pa.array([float(c % 97) / 4 for c in cents], pa.float64()),
            "g": pa.array([float(c % 89) / 8 for c in cents], pa.float32()),
            "s": pa.array([None if i % 37 == 0 else f"svc-{c % 41:02d}" for i, c in enumerate(cents)], pa.string()),
            "k2": pa.array([(i * 5) % 16 for i in range(n)], pa.int32()),
        }),
        out,
        row_group_size=rows,
        use_dictionary=["k", "dec", "t", "i", "f", "g", "s", "k2"],
        use_deprecated_int96_timestamps=True,
        store_decimal_as_integer=True,
        data_page_size=8192,
        write_statistics=False,
    )


def main():
    part(pathlib.Path(sys.argv[1]), 0)
    part(pathlib.Path(sys.argv[2]), 1)
    gated(pathlib.Path(sys.argv[3]), True)
    gated(pathlib.Path(sys.argv[4]), False)
    kinds(pathlib.Path(sys.argv[5]))


if __name__ == "__main__":
    main()
