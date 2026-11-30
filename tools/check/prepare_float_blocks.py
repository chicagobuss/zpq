"""Float GROUP BY inputs whose last bits show the order partial sums were added in.

Arguments: three parts, then a small file. The parts hold 112 row groups in all (more than the 64 blocks an ordered
GROUP BY folds its work list in, so blocks hold one or two row groups, unevenly) of very uneven sizes, from 1 row to
over 100,000, about 4.4 million rows in all: enough decoded bytes (2 MiB a worker) that `-j32` plans 32 workers.
Keys repeat across files and blocks, so every key's partials meet in a merge. The small file is five row groups:
fewer blocks than the largest `-j`.

Columns:
  r  row number (statistics prune row groups on it)
  k  BIGINT key, 300,000 distinct values and some NULLs
  s  string key over the same pool, dictionary-coded in the first part, PLAIN in the others
  g  BIGINT key of 40 values (a dense domain)
  u  DOUBLE spanning nine decades, with NULLs and both zeros, so that the sum depends on the order it is added in
  v  FLOAT, the same kind of values
  c  BIGINT, sums exactly
"""
import pathlib
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

POOL = 300_000
SIZES = [1500, 3, 4200, 1, 777, 2048, 9, 3100, 250, 1999, 64, 1, 5120, 2, 900, 33]
STRINGS = np.array([f"key-{k:06d}-" + "x" * (k % 29) for k in range(POOL)], dtype=object)


def sizes(count, seed, scale):
    return [(SIZES[(i * 5 + seed) % len(SIZES)] + (i * 37 + seed) % 11) * scale + (i * 101) % 7 for i in range(count)]


def rows(start, n):
    i = np.arange(start, start + n, dtype=np.int64)
    k = (i * 7919 + (i // 613) * 104729) % POOL
    null_key = i % 17 == 5
    u = (((i * 7919) % 100_003) / 7.0 + 0.0123457) * 10.0 ** (i % 9 - 4) * np.where(i % 5 == 0, -1.0, 1.0)
    u = np.where(i % 101 == 0, np.where(i % 2 == 1, 0.0, -0.0), u)
    null_u = i % 23 == 7
    return pa.table({
        "r": pa.array(i),
        "k": pa.array(k, mask=null_key),
        "s": pa.array(STRINGS[k], pa.string(), mask=null_key),
        "g": pa.array(i % 40),
        "u": pa.array(u, mask=null_u),
        "v": pa.array(np.fmod(u, 1000.0).astype(np.float32), mask=null_u),
        "c": pa.array((i * 31) % 9),
    })


def write(out, counts, start, dictionary):
    with pq.ParquetWriter(out, rows(0, 1).schema, use_dictionary=dictionary, data_page_size=65536) as w:
        for n in counts:
            w.write_table(rows(start, n), row_group_size=n)
            start += n


def main():
    for i, (rgs, dictionary) in enumerate([(41, True), (38, False), (33, False)]):
        write(pathlib.Path(sys.argv[1 + i]), sizes(rgs, i, 30), i * 10_000_000, dictionary)
    write(pathlib.Path(sys.argv[4]), [1200, 5, 3000, 1, 700], 70_000_000, True)


if __name__ == "__main__":
    main()
