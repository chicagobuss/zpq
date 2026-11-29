"""INT96 aggregate fixtures covering reordered dictionaries, fallback pages and wide instants."""
import sys

import pyarrow as pa
import pyarrow.parquet as pq


day = 86_400_000_000_000
keys = [-day, 0, day - 1, day, day + 1, None]
for file_index, path in enumerate(sys.argv[1:3]):
    ns = []
    for group in range(2):
        for i in range(1024):
            if file_index and group and i >= 256:
                ns.append(day + i)
            else:
                ns.append(keys[(i + group + 2 * file_index) % len(keys)])
    table = pa.table({"t": pa.array(ns, pa.timestamp("ns")), "ns": ns})
    pq.write_table(table, path, use_deprecated_int96_timestamps=True,
                   use_dictionary=["t"], row_group_size=1024, data_page_size=128,
                   write_batch_size=32, dictionary_pagesize_limit=256, write_statistics=False)

# Whole seconds keep DuckDB's native timestamp DISTINCT an exact oracle too.
t0 = 1_710_460_800
hours = [t0, t0 + 3600, t0 + 7200]
for path, coded, times, groups in [
    (sys.argv[3], True, hours * 40, ["a", "b"] * 60),
    (sys.argv[4], False, hours[::-1] * 20, ["b", "a"] * 30),
]:
    table = pa.table({"t": pa.array(times, pa.timestamp("s")), "grp": groups, "s": times})
    pq.write_table(table, path, use_deprecated_int96_timestamps=True,
                   use_dictionary=coded, write_statistics=False)

# Three row groups: a small dictionary, a near-unique dictionary and values past i64 ns.
times = [t0] * 64 + list(range(t0, t0 + 64)) + [253_402_214_400, t0] * 32
pq.write_table(pa.table({"t": pa.array(times, pa.timestamp("s")), "g": [0, 1] * 96}),
               sys.argv[5], row_group_size=64, use_deprecated_int96_timestamps=True,
               use_dictionary=True, write_statistics=False)

# DISTINCT sets holding 64-bit and wider values at once. The wide row group comes first, so a worker widens its sets
# before it meets the narrow values the other row groups repeat; NULLs too.
times = [253_402_214_400, t0, None, t0 + 1] * 16 + [t0] * 64 + list(range(t0, t0 + 64))
pq.write_table(pa.table({"t": pa.array(times, pa.timestamp("s")), "g": [0, 1] * 96}),
               sys.argv[6], row_group_size=64, use_deprecated_int96_timestamps=True,
               use_dictionary=True, write_statistics=False)
# A DECIMAL(38,4) whose row groups hold values that fit 64 bits, values past them, and both.
from decimal import Decimal
small = [Decimal(i % 7) / 4 for i in range(64)]
huge = [Decimal(10) ** 30 + i % 5 for i in range(32)] + [Decimal(i % 7) / 4 for i in range(32)]
pq.write_table(pa.table({"dec": pa.array(small + huge + [None] * 8 + small[::-1], pa.decimal128(38, 4)),
                         "g": ([0, 1, 2] * 67)[:200]}),
               sys.argv[7], row_group_size=64, use_dictionary=True, write_statistics=False)
