"""Fixtures for the type contracts (tools/check/contracts, release gate G2): one file per type, column `x` of that
type with NULLs, and `g`, a small INT32 group key.

  prepare_contracts.py INT96 DOUBLE DECIMAL TIMESTAMP_NS DATE

Each file has a dictionary-coded row group and a PLAIN one, so a verdict covers both encodings: a branch that makes
one encoding answer and leaves the other refusing still fails its contract. INT96 has a third row group of instants
past the 64-bit nanosecond range (years 1 to 9999), which the type holds and TIMESTAMP_NS cannot. DECIMAL is written
both ways it is stored: `x` INT64-backed, DECIMAL(18,4), and `y` FIXED_LEN_BYTE_ARRAY, DECIMAL(20,4).
"""
import datetime as dt
import decimal
import sys

import pyarrow as pa
import pyarrow.parquet as pq

ROWS = 4096
NS = 10**9
BASE_NS = 1_735_689_600 * NS  # 2025-01-01T00:00:00Z
BASE_US = BASE_NS // 1000
WIDE_US = [253_402_214_399 * 10**6, -62_135_596_800 * 10**6]  # 9999-12-31T23:59:59 and 0001-01-01T00:00:00


def values(make):
    """ROWS values, every 11th NULL; the first half repeats 32 values (a dictionary), the second is near-unique."""
    out = []
    for i in range(ROWS):
        if i % 11 == 3:
            out.append(None)
        elif i < ROWS // 2:
            out.append(make(i % 32))
        else:
            out.append(make(i * 7919 % 100_003))
    return out


def write(path, columns, **kw):
    rows = len(next(iter(columns.values())))
    table = pa.table({**columns, "g": pa.array([i % 5 for i in range(rows)], pa.int32())})
    # The first row group keeps its dictionary; the second outgrows a 4 KiB dictionary page and falls back to PLAIN.
    pq.write_table(table, path, row_group_size=ROWS // 2, dictionary_pagesize_limit=4096, **kw)


int96, double, dec, ts_ns, date = sys.argv[1:6]
wide = [WIDE_US[i % 2] + i * 10**6 if i % 4 else BASE_US + i for i in range(ROWS // 2)]
write(int96, {"x": pa.array(values(lambda v: BASE_US + v * 3_600_000_123) + wide, pa.timestamp("us"))},
      use_deprecated_int96_timestamps=True)
write(double, {"x": pa.array(values(lambda v: v / 8.0 - 100.0), pa.float64())})
write(dec, {"x": pa.array(values(lambda v: decimal.Decimal(v - 50_000).scaleb(-4)), pa.decimal128(18, 4)),
            "y": pa.array(values(lambda v: decimal.Decimal(v - 50_000).scaleb(-4)), pa.decimal128(20, 4))},
      store_decimal_as_integer=True)
write(ts_ns, {"x": pa.array(values(lambda v: BASE_NS + v * 3_600_000_000_123), pa.timestamp("ns", tz="UTC"))})
write(date, {"x": pa.array(values(lambda v: dt.date(2025, 1, 1) + dt.timedelta(days=v % 3000)), pa.date32())})
