"""Parquet fixtures for sql_front_fixes.json (FLOAT16 multi-row-group files)."""
import sys
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


def write_f16(path: Path, with_nan: bool) -> None:
    schema = pa.schema([("id", pa.int32()), ("h", pa.float16())])
    with pq.ParquetWriter(path, schema, write_page_index=True) as w:
        # RG 0: negative values (numeric order opposite of raw FLBA byte order)
        w.write_table(pa.table({
            "id": pa.array([0, 1, 2], type=pa.int32()),
            "h": pa.array(np.array([-8.0, -4.0, -2.0], dtype=np.float16), type=pa.float16()),
        }))
        # RG 1: -0.0, +0.0, 0.5
        w.write_table(pa.table({
            "id": pa.array([3, 4, 5], type=pa.int32()),
            "h": pa.array(np.array([-0.0, 0.0, 0.5], dtype=np.float16), type=pa.float16()),
        }))
        # RG 2: positive values
        w.write_table(pa.table({
            "id": pa.array([6, 7, 8], type=pa.int32()),
            "h": pa.array(np.array([2.0, 4.0, 8.0], dtype=np.float16), type=pa.float16()),
        }))
        # RG 3: negative finite value, NULL, and optionally NaN (excluded from Parquet bounds)
        vals = np.array([-1.0, np.nan if with_nan else -0.5, 0.0], dtype=np.float16)
        w.write_table(pa.table({
            "id": pa.array([9, 10, 11], type=pa.int32()),
            "h": pa.array(vals, mask=np.array([False, False, True]), type=pa.float16()),
        }))


def main() -> None:
    if len(sys.argv) != 3:
        raise SystemExit("usage: prepare_sqlfront.py F16_CLEAN F16_NAN")
    write_f16(Path(sys.argv[1]), with_nan=False)
    write_f16(Path(sys.argv[2]), with_nan=True)


if __name__ == "__main__":
    main()
