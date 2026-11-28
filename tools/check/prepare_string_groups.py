"""String GROUP BY keys with float sums: dictionary-coded keys over high-cardinality row groups.

Arguments: two parts with different dictionaries per row group and per file (the second falls back to PLAIN part-way
through each key chunk); then a gated file whose dictionary-coded `c` page over rows [8192, 16384), where every key is
NULL, is corrupt (as are no other columns'); then the same rows uncorrupted, for the oracle.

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


def main():
    part(pathlib.Path(sys.argv[1]), 0)
    part(pathlib.Path(sys.argv[2]), 1)
    gated(pathlib.Path(sys.argv[3]), True)
    gated(pathlib.Path(sys.argv[4]), False)


if __name__ == "__main__":
    main()
