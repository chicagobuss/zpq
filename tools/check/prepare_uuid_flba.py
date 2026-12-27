#!/usr/bin/env python3
"""Write UUID, FLBA(n), FLOAT16, DECIMAL-FLBA and INTERVAL fixtures.

argv: uf.parquet uf_r_uniq.parquet uf_r_dup.parquet.
"""

import decimal
import struct
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


def make_uuid(idx):
    # Mix high-bit 0x80+ and low-bit 0x00..0x7f bytes so unsigned vs signed order is tested.
    hi = (idx * 73) & 0xFF
    return bytes([hi, idx & 0xFF, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x00, 0x01, 0x02, 0x03, (idx >> 8) & 0xFF, (idx * 17) & 0xFF])


def main():
    uf, uf_r_uniq, uf_r_dup = sys.argv[1], sys.argv[2], sys.argv[3]
    n = 120
    ids = list(range(n))
    g = [i % 4 for i in ids]
    b = [i % 2 == 0 for i in ids]
    u1 = [None if i % 5 == 0 else make_uuid(i % 19) for i in ids]
    u2 = [None if i % 3 == 0 else make_uuid((i * 7 + 3) % 19) for i in ids]
    f4a = [None if i % 5 == 0 else bytes([0xFF if i % 2 else 0x22, (i % 26) + 65, 0x00, i & 0xFF]) for i in ids]
    f4b = [None if i % 3 == 0 else bytes([0x80 if i % 4 else 0x5C, (i % 26) + 97, 0x27, (i * 3) & 0xFF]) for i in ids]
    f4u = [None if i % 5 == 0 else f"a{i % 10:03d}".encode("utf-8") for i in ids]
    f8 = [None if i % 4 == 0 else bytes([0xFE, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, i & 0xFF]) for i in ids]
    blob = [None if i % 4 == 0 else bytes([0xAA, i & 0xFF]) for i in ids]
    s = [None if i % 4 == 0 else f"str_{i % 11}" for i in ids]
    h16 = np.array([np.float16(i * 0.5) for i in ids], dtype=np.float16)
    dec_flba = [None if i % 5 == 0 else decimal.Decimal(i * 125) / decimal.Decimal(100) for i in ids]

    table = pa.table({
        "id": pa.array(ids, pa.int32()),
        "g": pa.array(g, pa.int32()),
        "b": pa.array(b, pa.bool_()),
        "u1": pa.array(u1, pa.uuid()),
        "u2": pa.array(u2, pa.uuid()),
        "f4a": pa.array(f4a, pa.binary(4)),
        "f4b": pa.array(f4b, pa.binary(4)),
        "f4u": pa.array(f4u, pa.binary(4)),
        "f8": pa.array(f8, pa.binary(8)),
        "y": pa.array(blob, pa.binary()),
        "s": pa.array(s, pa.string()),
        "h16": pa.array(h16, pa.float16()),
        "dec": pa.array(dec_flba, pa.decimal128(20, 2)),
    })
    # Write DECIMAL as FIXED_LEN_BYTE_ARRAY (store_decimal_as_integer=False)
    pq.write_table(table, uf, row_group_size=40, store_decimal_as_integer=False)

    # Unique-key right table for N:1 UUID and fixed-length binary join.
    r_ids = list(range(0, n, 2))
    pq.write_table(pa.table({
        "id": pa.array(r_ids, pa.int32()),
        "ru": pa.array([None if i % 6 == 0 else make_uuid((i + 5) % 19) for i in r_ids], pa.uuid()),
        "rf4": pa.array([None if i % 6 == 0 else bytes([0x00, 0xFF, 0x22, i & 0xFF]) for i in r_ids], pa.binary(4)),
        "tag": pa.array([f"t{i}" for i in r_ids], pa.string()),
    }), uf_r_uniq, row_group_size=30)

    # Duplicate-key right table for many-to-many UUID and fixed-length binary hash join.
    d_ids = [i // 2 * 2 for i in range(40)]
    pq.write_table(pa.table({
        "id": pa.array(d_ids, pa.int32()),
        "ru": pa.array([None if i % 5 == 0 else make_uuid((i + 9) % 19) for i in range(len(d_ids))], pa.uuid()),
        "rf4": pa.array([None if i % 5 == 0 else bytes([0x01, 0xFE, 0x5C, i & 0xFF]) for i in range(len(d_ids))], pa.binary(4)),
    }), uf_r_dup, row_group_size=20)


if __name__ == "__main__":
    main()
