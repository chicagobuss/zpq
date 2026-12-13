"""Parquet fixtures for sql_front_fixes.json (FLOAT16, VARCHAR account-ID and page-indexed code files)."""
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


def write_acct(path: Path, use_dictionary: bool) -> None:
    # RG 0 holds '0100000000007' whose lexical max ('0100000000007') is below '100000000007';
    # any lexical stats, dictionary or page-index pruning on the text form would drop it.
    rg0 = ["0100000000007", "0100000000001", "0100000000002", None] * 25
    rg1 = ["100000000007", "100000000001", "100000000008", " 100000000007"] * 25
    rg2 = ["200000000001", "200000000002", "100000000007.0", None] * 25
    tbl = pa.table({"acct": pa.array(rg0 + rg1 + rg2, type=pa.string())})
    pq.write_table(
        tbl,
        path,
        row_group_size=100,
        use_dictionary=use_dictionary,
        write_statistics=True,
        write_page_index=True,
    )


def write_codes_indexed(path: Path, use_dictionary: bool) -> None:
    # No NULLs and a page index: the page proves `s IS NOT NULL`, so a reader that trusted that proof alone would
    # stand empty strings in for the values `CAST(s AS BIGINT)` reads.
    pq.write_table(pa.table({"s": pa.array(["2", "3"], type=pa.string())}), path,
                   use_dictionary=use_dictionary, write_page_index=True)


def main() -> None:
    if len(sys.argv) != 7:
        raise SystemExit("usage: prepare_sqlfront.py F16_CLEAN F16_NAN ACCT_DICT ACCT_PLAIN CODES_IDX_DICT CODES_IDX_PLAIN")
    write_f16(Path(sys.argv[1]), with_nan=False)
    write_f16(Path(sys.argv[2]), with_nan=True)
    write_acct(Path(sys.argv[3]), use_dictionary=True)
    write_acct(Path(sys.argv[4]), use_dictionary=False)
    write_codes_indexed(Path(sys.argv[5]), use_dictionary=True)
    write_codes_indexed(Path(sys.argv[6]), use_dictionary=False)


if __name__ == "__main__":
    main()
