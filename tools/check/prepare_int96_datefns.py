"""Generate small INT96 timestamp fixtures for the SQL calendar and pruning cases."""
import struct
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from prepare_carry_layouts import chunks, field, load, save


def write(path, values, unit):
    pq.write_table(
        pa.table({"id": pa.array(range(len(values)), pa.int32()), "t": pa.array(values, pa.timestamp(unit))}),
        path, use_deprecated_int96_timestamps=True, use_dictionary=False,
        write_statistics=False, row_group_size=2,
    )


normal, wide, outside, stats, *limits = map(Path, sys.argv[1:])
day_ns = 86_400_000_000_000
values = [None, -day_ns - 1, -1, 0, 1, day_ns - 1, day_ns, 1_719_754_322_123_456_789]
write(normal, values, "ns")
# These finite instants coincide with the signed sentinel values of TIMESTAMP_NS.
if limits:
    write(limits[0], [-(2**63 - 1), 2**63 - 1, None], "ns")
if len(limits) >= 3:
    ns = [1000, 1001, 1999, None, 1000, day_ns - 1, day_ns,
          1_719_754_322_123_456_789, 1_719_754_322_123_456_000]
    options = dict(use_deprecated_int96_timestamps=True, use_dictionary=False,
                   write_statistics=False, row_group_size=4)
    pq.write_table(pa.table({
        "id": pa.array(range(len(ns)), pa.int32()),
        "g": pa.array([i % 2 for i in range(len(ns))], pa.int32()),
        "t": pa.array(ns, pa.timestamp("ns")),
        "u": pa.array([None if v is None else v + 1 for v in ns], pa.timestamp("ns")),
    }), limits[1], **options)
    pq.write_table(pa.table({
        "id": pa.array(range(3), pa.int32()),
        "t": pa.array([1, None, day_ns], pa.timestamp("ns")),
        "st": pa.array([{"a": 1, "b": "x"}, None, {"a": 3, "b": None}]),
        "l": pa.array([[1, 2], [], None], pa.list_(pa.int32())),
    }), limits[2], **options)
if len(limits) >= 4:
    pq.write_table(pa.table({
        "id": pa.array(range(3), pa.int32()),
        "d": pa.array([None, -1, 1], pa.date32()),
        "ms": pa.array([None, -1, 1], pa.timestamp("ms")),
        "us": pa.array([None, -1, 1], pa.timestamp("us")),
    }), limits[3])
write(wide, [-62_135_596_800_000_000, 253_402_214_400_000_000, None], "us")
# The first midnight past the largest finite TIMESTAMP in microseconds.
write(outside, [106_751_992 * 86_400_000, 0, None], "ms")
write(stats, values, "ns")
# PyArrow omits INT96 stats. Give every INT96 chunk deliberately misleading bounds with legacy order.
# If they were used, a predicate for pre-1970 instants could prune the entire file.
data, meta = load(stats)
false_bound = struct.pack("<qi", 0, 2_459_000)
for chunk in chunks(meta):
    cm = field(chunk, 3)[2]
    if field(cm, 1)[2] == 3:
        cm.append([12, 12, [[1, 8, false_bound], [2, 8, false_bound], [5, 8, false_bound], [6, 8, false_bound]]])
        cm.sort(key=lambda f: f[0])
save(stats, data, meta)
