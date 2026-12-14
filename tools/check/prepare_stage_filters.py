"""Every column type an in-memory stage holds, once with NULLs (`nulls`, OPTIONAL) and once without (`required`,
REQUIRED). Row `i` takes step `k = 37 i mod 23`, so each value repeats and the literals in cases/stage_filters.json
(steps 3, 11 and 19) hit rows. Arguments: the two output paths."""
import datetime as dt
import decimal
import math
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq

ROWS = 200
EPOCH = dt.datetime(2020, 1, 1)


def dec(k, unit):
    return decimal.Decimal(k - 11) * decimal.Decimal(unit)


def clock(k):
    return dt.time(k, 0, k)


def stamp(k):
    return EPOCH + dt.timedelta(days=k, seconds=k)


# name -> (Arrow type, value of step k, {row: a value at an edge of the type})
COLUMNS = {
    "i8": (pa.int8(), lambda k: k - 11, {0: -128, 1: 127}),
    "i16": (pa.int16(), lambda k: (k - 11) * 1000, {0: -32768, 1: 32767}),
    "i32": (pa.int32(), lambda k: (k - 11) * 100000, {0: -(2**31), 1: 2**31 - 1}),
    "i64": (pa.int64(), lambda k: (k - 11) * 10**10, {0: -(2**63), 1: 2**63 - 1}),
    "u8": (pa.uint8(), lambda k: k * 11, {0: 0, 1: 255}),
    "u16": (pa.uint16(), lambda k: k * 2900, {0: 0, 1: 65535}),
    "u32": (pa.uint32(), lambda k: k * 190000000, {0: 0, 1: 2**32 - 1}),
    "u64": (pa.uint64(), lambda k: k * 8 * 10**17, {0: 0, 1: 2**64 - 1}),
    "f4": (pa.float32(), lambda k: (k - 11) * 0.5, {0: math.nan, 1: math.inf, 2: -0.0}),
    "f8": (pa.float64(), lambda k: (k - 11) * 0.25, {0: math.nan, 1: -math.inf, 2: -0.0}),
    "d9": (pa.decimal128(9, 2), lambda k: dec(k, "1.25"), {}),
    "d18": (pa.decimal128(18, 4), lambda k: dec(k, "1.25"), {0: decimal.Decimal("-99999999999999.9999")}),
    "d25": (pa.decimal128(25, 3), lambda k: dec(k, "1000000000000000000.125"), {1: decimal.Decimal("9" * 22 + ".999")}),
    "d38": (
        pa.decimal128(38, 10),
        lambda k: dec(k, "100000000000000000000.5"),
        {1: decimal.Decimal("9" * 28 + "." + "9" * 10)},
    ),
    "s": (pa.string(), lambda k: "v%02d" % k, {0: "", 1: "v11x"}),
    "b": (pa.bool_(), lambda k: k % 2 == 0, {}),
    "dt": (pa.date32(), lambda k: (EPOCH + dt.timedelta(days=k)).date(), {}),
    "tms": (pa.time32("ms"), clock, {}),
    "tus": (pa.time64("us"), clock, {}),
    "tns": (pa.time64("ns"), clock, {}),
    "tsms": (pa.timestamp("ms"), stamp, {}),
    "tsus": (pa.timestamp("us"), stamp, {}),
    "tsns": (pa.timestamp("ns"), stamp, {}),
    "tsz": (pa.timestamp("us", tz="UTC"), stamp, {}),
}


def write(path, nulls):
    fields, arrays = [pa.field("id", pa.int64(), nullable=False)], [pa.array(range(ROWS), pa.int64())]
    for at, (name, (kind, step, edges)) in enumerate(COLUMNS.items()):
        values = [edges[i] if i in edges else step(i * 37 % 23) for i in range(ROWS)]
        if nulls:
            values = [None if (i + at) % 7 == 3 else v for i, v in enumerate(values)]
        fields.append(pa.field(name, kind, nullable=nulls))
        arrays.append(pa.array(values, kind))
    pq.write_table(pa.Table.from_arrays(arrays, schema=pa.schema(fields)), path, row_group_size=64,
                   store_decimal_as_integer=True, version="2.6")


if __name__ == "__main__":
    with_nulls, required = (pathlib.Path(p) for p in sys.argv[1:3])
    write(with_nulls, True)
    write(required, False)
