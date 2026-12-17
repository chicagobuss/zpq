#!/usr/bin/env python3
"""Write TIME fixtures with TIME_MS (INT32) and out-of-range TIME values.

argv: tv_ms.parquet tv_bad.parquet.
"""

import sys

import pyarrow as pa
import pyarrow.parquet as pq


def main():
    tv_ms, tv_bad = sys.argv[1], sys.argv[2]
    m = [45296789, 0, None, 3723500, 3723500, 86400000, 1000, None]
    u = [45296789000, 0, 1000000, 3723500001, None, 86400000000, 999999, None]
    n = [45296789000001, 0, 1000000000, 3723500001000, 3723500000000, 86400000000000, 1000000000, None]
    pq.write_table(pa.table({
        "id": pa.array(range(len(m)), pa.int32()),
        "b": pa.array([i % 2 == 0 for i in range(len(m))], pa.bool_()),
        "m": pa.array(m, pa.time32("ms")),
        "u": pa.array(u, pa.time64("us")),
        "n": pa.array(n, pa.time64("ns")),
    }), tv_ms)
    pq.write_table(pa.table({
        "id": pa.array([0, 1], pa.int32()),
        "m": pa.array([-1, 86400001], pa.time32("ms")),
    }), tv_bad)


if __name__ == "__main__":
    main()
