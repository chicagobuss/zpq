"""Pairs of files that store one column as two kinds of value: NULL typed and something else, text and bytes, INT96 and
TIMESTAMP_NS, and DECIMALs whose pages differ in width. Arguments: the files to write, in the order of `PAIRS`."""
import datetime
import decimal
import sys
import uuid

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

N = 3000
DAY = datetime.datetime(2020, 1, 1)


def cents(i):
    return decimal.Decimal(i % 4000 - 900).scaleb(-2)


KINDS = {
    "null": (pa.null(), lambda i: None),
    "int": (pa.int32(), lambda i: i % 300 - 20),
    "bigint": (pa.int64(), lambda i: i % 300 * 5000000000),
    "double": (pa.float64(), lambda i: i % 300 / 4),
    "float": (pa.float32(), lambda i: i % 300 / 4),
    "half": (pa.float16(), lambda i: np.float16(i % 300 / 4)),
    "decimal": (pa.decimal128(9, 2), cents),
    "flag": (pa.bool_(), lambda i: i % 3 == 0),
    "date": (pa.date32(), lambda i: (DAY + datetime.timedelta(days=i % 300)).date()),
    "stamp": (pa.timestamp("us"), lambda i: DAY + datetime.timedelta(seconds=i % 300)),
    "zoned": (pa.timestamp("us", "UTC"), lambda i: DAY + datetime.timedelta(seconds=i % 300)),
    "nanos": (pa.timestamp("ns"), lambda i: DAY + datetime.timedelta(seconds=i % 300)),
    "int96": (pa.timestamp("ns"), lambda i: DAY + datetime.timedelta(seconds=i % 300)),
    "text": (pa.string(), lambda i: "v%d" % (i % 300)),
    "bytes": (pa.binary(), lambda i: b"v%d" % (i % 300)),
    "fixed": (pa.binary(4), lambda i: b"v%03d" % (i % 300)),
    "fixed8": (pa.binary(8), lambda i: b"v%07d" % (i % 300)),
    "uuid": (pa.uuid(), lambda i: uuid.UUID(int=i % 300 << 64).bytes),
}
PAIRS = [(a, b) for k in KINDS if k not in ("null", "zoned", "half") for a, b in (("null", k), (k, "null"))]
PAIRS += [("text", "bytes"), ("bytes", "text"), ("fixed", "bytes"), ("text", "fixed"), ("fixed", "fixed8"),
          ("int96", "nanos"), ("nanos", "int96"), ("half", "float"), ("double", "half"), ("int", "half"), ("decimal", "int"),
          ("text", "uuid"), ("uuid", "fixed"), ("stamp", "zoned"), ("stamp", "text")]


def column(kind, first):
    ty, value = KINDS[kind]
    return pa.array([None if i % 11 == 0 else value(i) for i in range(first, first + N)], ty)


def wide(first, rows, ty, scale):
    """Enough different DECIMALs that a row group's dictionary is large and its data pages are many."""
    values = [decimal.Decimal(i * 7919 % 9000).scaleb(-scale) for i in range(first, first + rows)]
    return pa.table({"k": pa.array(range(first, first + rows), pa.int64()), "h": pa.array(values, ty)})


def main():
    out = iter(sys.argv[1:])
    for pair in PAIRS:
        for part, kind in enumerate(pair):
            keys = pa.array(range(part * N, part * N + N), pa.int64())
            # f has one type in both files, whatever h has.
            table = pa.table({"k": keys, "h": column(kind, part * N), "f": column("float", part * N)})
            pq.write_table(table, next(out), row_group_size=1200, use_deprecated_int96_timestamps=kind == "int96")
    # A DECIMAL of 8 bytes beside one of 16, in one row group each that several workers split.
    for part, (ty, scale) in enumerate(((pa.decimal128(18, 2), 2), (pa.decimal128(30, 4), 4))):
        pq.write_table(wide(part * 400000, 400000, ty, scale), next(out), row_group_size=400000, data_page_size=8192,
                       write_page_index=True)


if __name__ == "__main__":
    main()
