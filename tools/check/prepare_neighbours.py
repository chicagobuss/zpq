"""Fixtures for the fast-path neighbour cases (cases/neighbours.json, release gate G3).

  prepare_neighbours.py TREND TREND_US KEYS
  prepare_neighbours.py --plain-ndv NDV [--rows ROWS] PATH
  prepare_neighbours.py --control-keys PATH

TREND: a cost-and-usage shape. `t` is an INT96 hourly timestamp, dictionary-coded; `product` (8 values), `account`
(20) and `resource` (5,000) are dictionary strings; `cost` is a DOUBLE. TREND_US holds the same rows with `t` as an
INT64 TIMESTAMP(us), the sibling physical type. KEYS: the perf census's high-cardinality shape: `k` INT64 with about
three rows a key, `s` the same key as 22 zero-padded digits, `v` INT64, `d = v / 7.0` DOUBLE and `f` INT32 in
[0, 1000). Values are functions of the row number, so the files are the same bytes everywhere.

The bench writes the same tables at a larger scale (`bench/neighbours_data.py`, `write(..., scale)`).
"""
import argparse
import sys

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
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


def keys_table(rows, ndv=None):
    i = np.arange(rows, dtype=np.int64)
    k = (i * 2_654_435_761) % (ndv or (rows // 3 + 9))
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


def write_plain_ndv(path, ndv, rows=None):
    """Write a certified key domain without a dictionary upper bound."""
    rows = 2 * ndv if rows is None else rows
    if rows < ndv:
        raise ValueError("row count must cover every key")
    group = 131_072
    schema = pa.schema([("k", pa.int64()), ("v", pa.int64()), ("d", pa.float64())])
    with pq.ParquetWriter(path, schema, use_dictionary=False) as writer:
        for start in range(0, rows, group):
            i = np.arange(start, min(start + group, rows), dtype=np.int64)
            k = i % ndv
            v = (i * 48_271) % 1_000_003 - 500_000
            writer.write_table(pa.table({"k": k, "v": v, "d": v / 7.0}, schema=schema))
    parquet = pq.ParquetFile(path)
    assert parquet.metadata.num_rows == rows
    counts = np.zeros(ndv, dtype=np.uint64)
    start = 0
    for rg in range(parquet.num_row_groups):
        assert "RLE_DICTIONARY" not in parquet.metadata.row_group(rg).column(0).encodings
        keys = parquet.read_row_group(rg, columns=["k"]).column(0).to_numpy()
        assert np.array_equal(keys, np.arange(start, start + len(keys), dtype=np.int64) % ndv)
        np.add.at(counts, keys, 1)
        start += len(keys)
    repetitions, remainder = divmod(rows, ndv)
    assert np.all(counts[:remainder] == repetitions + 1) and np.all(counts[remainder:] == repetitions)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--control-keys":
        if len(sys.argv) != 3:
            raise SystemExit("usage: prepare_neighbours.py --control-keys PATH")
        table = keys_table(1_200_000, ndv=200_003)
        counts = np.bincount(table["k"].to_numpy())
        assert np.any(counts > 5) and np.any((counts > 0) & (counts <= 5))
        table = table.append_column("i32_hi", pc.cast(table["k"], pa.int32()))
        table = table.append_column("i32_mid", pa.array((table["k"].to_numpy() % 1000).astype(np.int32)))
        table = table.append_column("s_hi", table["s"]).append_column("s_mid", table["s"])
        table = table.append_column("f64", table["d"]).append_column("f64b", pc.multiply(table["d"], -0.5))
        table = table.append_column("f32", pc.cast(table["d"], pa.float32()))
        table = table.append_column("id", pa.array(np.arange(len(table), dtype=np.int64)))
        table = table.append_column("dec", pc.cast(table["v"], pa.decimal128(22, 2)))
        pq.write_table(table, sys.argv[2], row_group_size=131_072, use_dictionary=False)
    elif len(sys.argv) > 1 and sys.argv[1] == "--plain-ndv":
        parser = argparse.ArgumentParser()
        parser.add_argument("--plain-ndv", type=int, choices=[10_000, 100_000, 1_000_000, 10_000_000], required=True)
        parser.add_argument("--rows", type=int, help="row count, at least the requested NDV")
        parser.add_argument("path")
        args = parser.parse_args()
        if args.rows is not None and args.rows < args.plain_ndv:
            parser.error("--rows must be at least --plain-ndv")
        write_plain_ndv(args.path, args.plain_ndv, args.rows)
    else:
        write(*sys.argv[1:4])
