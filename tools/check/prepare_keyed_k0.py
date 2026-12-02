"""Equivalent coded and PLAIN inputs with keys and values crossing 72 row groups."""
import sys
from collections import Counter
from decimal import Decimal

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


KEYS = ["p" * n for n in (15, 16, 17, 22)] + ["p" * 16 + "a", "p" * 16 + "b", "other"]


def group(file_index, rg):
    i = np.arange(1024, dtype=np.int64) + (file_index * 36 + rg) * 1024
    # Row groups split cancellation triples; their first key changes dictionary id order.
    key = (i // 3) % len(KEYS)
    u = np.array([1e16, 1.0, -1e16])[i % 3]
    u = np.where(i % 37 == 0, -0.0, u)
    u = np.where(i % 41 == 0, 0.0, u)
    u = np.where(i % 101 == 0, np.inf, u)
    u = np.where(i % 103 == 0, -np.inf, u)
    u = np.where(i % 107 == 0, np.array([0x7ff8000000000042], dtype=np.uint64).view(np.float64)[0], u)
    u = np.where(i == 1, 1e16, np.where(i == 1024, -1e16, np.where(i == 1025, 1.0, u)))
    mask = np.full(len(i), rg % 13 == 0) | (i % 11 == 0)
    # These three values straddle the first block boundary and share an otherwise absent key.
    probe = (i == 1) | (i == 1024) | (i == 1025)
    mask = mask & ~probe
    strings = ["cancellation-key" if p else KEYS[k] for k, p in zip(key, probe)]
    components = np.where(probe, 99, (i // 3) % 5)
    return pa.table({
        "r": pa.array(i),
        "s": pa.array(strings, mask=(i % 19 == 0) & ~probe),
        "k": pa.array(components, mask=(i % 23 == 0) & ~probe),
        "u": pa.array(u, mask=mask),
        "v": pa.array(u.astype(np.float32), mask=np.full(len(i), rg % 17 == 0) | (i % 13 == 0)),
        "n": pa.array(i % 17 - 8, mask=i % 29 == 0),
        "d": pa.array([Decimal(int(x)) / 100 for x in i % 101], type=pa.decimal128(12, 2), mask=i % 31 == 0),
        "selected": pa.array(i % 3 != 0),
    })


def write(path, file_index, coded):
    counts = Counter()
    with pq.ParquetWriter(path, group(file_index, 0).schema, use_dictionary=coded) as writer:
        for rg in range(36):
            table = group(file_index, rg)
            writer.write_table(table)
            for s, k, selected in zip(table["s"].to_pylist(), table["k"].to_pylist(),
                                      table["selected"].to_pylist()):
                if selected:
                    counts[s, k] += 1
    return counts


if __name__ == "__main__":
    counts = []
    for index, path in enumerate(sys.argv[1:]):
        counts.append(write(path, index % 2, index < 2))
    assert len(counts) == 4 and counts[0] == counts[2] and counts[1] == counts[3]
    totals = counts[0] + counts[1]
    assert any(n > 500 for n in totals.values()) and any(n <= 500 for n in totals.values())
    for index, path in enumerate(sys.argv[1:]):
        metadata = pq.ParquetFile(path).metadata
        assert metadata.num_rows == 36 * 1024 and metadata.num_row_groups == 36
        assert all(("RLE_DICTIONARY" in metadata.row_group(rg).column(1).encodings) == (index < 2)
                   for rg in range(36))
