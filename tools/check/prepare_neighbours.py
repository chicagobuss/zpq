"""Fixtures for the fast-path neighbour cases (cases/neighbours.json, release gate G3).

  prepare_neighbours.py TREND TREND_US KEYS

TREND: a cost-and-usage shape. `t` is an INT96 hourly timestamp, dictionary-coded; `product` (8 values), `account`
(20) and `resource` (5,000) are dictionary strings; `cost` is a DOUBLE. TREND_US holds the same rows with `t` as an
INT64 TIMESTAMP(us), the sibling physical type. KEYS: the perf census's high-cardinality shape: `k` INT64 with about
three rows a key, `s` the same key as 22 zero-padded digits, `v` INT64, `d = v / 7.0` DOUBLE and `f` INT32 in
[0, 1000). Values are functions of the row number, so the files are the same bytes everywhere.

The bench writes the same tables at a larger scale (`bench/neighbours_data.py`, `write(..., scale)`).
"""
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HOUR_NS = 3600 * 10**9
START_NS = 1_735_689_600 * 10**9  # 2025-01-01T00:00:00Z
PRODUCTS = ["ec2", "s3", "rds", "lambda", "dynamodb", "cloudfront", "ebs", "eks"]


def trend_table(rows, unit):
    i = np.arange(rows, dtype=np.int64)
    hours = 24 * 40
    t = START_NS + ((i * 7) % hours) * HOUR_NS
    if unit == "us":
        t = t // 1000
    return pa.table({
        "t": pa.array(t, pa.timestamp(unit, tz="UTC")),
        "product": pa.array(np.array(PRODUCTS)[(i * 5) % len(PRODUCTS)]),
        "account": pa.array(np.char.add("acct-", ((i * 3) % 20).astype(str))),
        "resource": pa.array(np.char.add("res-", ((i * 2_654_435_761) % 5000).astype(str))),
        "cost": pa.array(((i * 37) % 1000) / 8.0),
    })


def keys_table(rows):
    i = np.arange(rows, dtype=np.int64)
    k = (i * 2_654_435_761) % (rows // 3 + 9)
    v = (i * 48_271) % 1_000_003 - 500_000
    return pa.table({
        "k": pa.array(k),
        "s": pa.array(np.char.zfill(k.astype(str), 22)),
        "v": pa.array(v),
        "d": pa.array(v / 7.0),
        "f": pa.array(((i * 31) % 1000).astype(np.int32)),
    })


def write(trend, trend_us, keys, trend_scale=1, keys_scale=1):
    rows, group = 96_000 * trend_scale, min(24_000 * trend_scale, 1 << 20)
    pq.write_table(trend_table(rows, "ns"), trend, row_group_size=group, use_deprecated_int96_timestamps=True)
    pq.write_table(trend_table(rows, "us"), trend_us, row_group_size=group, coerce_timestamps="us")
    pq.write_table(keys_table(1_200_000 * keys_scale), keys, row_group_size=min(131_072 * keys_scale, 1 << 20),
                   use_dictionary=False)


if __name__ == "__main__":
    write(*sys.argv[1:4])
