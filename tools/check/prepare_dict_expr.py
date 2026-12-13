"""Fixtures for single-column dictionary-entry WHERE and GROUP BY expressions.

Produces a mixed-encoding Parquet file where row group 0 is dictionary-covered and row group 1 falls back
to PLAIN on `s`, containing case-colliding strings, NULLs, non-associative f64 values (plus -0.0 and NaN),
and faulting dictionary entries ('bad' for CAST, 0 for //) that occur only on rows with flag = 0.
"""
import math
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq


def write_mixed(out: pathlib.Path) -> None:
    rg_rows = 4096
    n = 2 * rg_rows
    base_strings = ["Alpha-00", "alpha-00", "ALPHA-00", "Beta-01", "beta-01", "Gamma-02", "gamma-02", "Delta-03"]
    s = []
    s_num = []
    i_col = []
    flag = []
    f = []
    f_ord = []
    for idx in range(n):
        rg = idx // rg_rows
        r = idx % rg_rows
        is_null = (idx % 17 == 0)
        # RG 0 stays small and dictionary-covered; RG 1 overflows the 2 KiB dictionary limit to PLAIN.
        if is_null:
            s.append(None)
        elif rg == 1 and r < 120:
            s.append(f"Plain-{r:04d}-" + "x" * 24)
        else:
            s.append(base_strings[(idx * 7 + rg * 3) % len(base_strings)])

        # Faulting entries ('bad' and 0) appear only when flag == 0; flag == 1 rows never reference them.
        is_bad = (r == rg_rows - 1)
        flag.append(0 if is_bad else 1)
        s_num.append("bad" if is_bad else ("10" if idx % 3 == 0 else "20"))
        i_col.append(0 if is_bad else (2 if idx % 2 == 0 else 5))

        # Non-associative floats + -0.0 + NaN for byte-identical row-order sum parity; f_ord for DuckDB oracle.
        m = idx % 11
        if m == 0:
            f.append(1e16)
        elif m == 1:
            f.append(1.0)
        elif m == 2:
            f.append(-1e16)
        elif m == 3:
            f.append(-0.0)
        elif m == 4:
            f.append(0.1)
        elif m == 10 and idx == 10:
            f.append(float("nan"))
        else:
            f.append(float((idx % 7) - 3) * 0.25)
        f_ord.append(float((idx % 9) - 4) * 0.25)

    tbl = pa.table({
        "s": pa.array(s, pa.string()),
        "s_num": pa.array(s_num, pa.string()),
        "i": pa.array(i_col, pa.int32()),
        "flag": pa.array(flag, pa.int32()),
        "f": pa.array(f, pa.float64()),
        "f_ord": pa.array(f_ord, pa.float64()),
    })
    pq.write_table(
        tbl,
        out,
        row_group_size=rg_rows,
        use_dictionary=["s", "s_num", "i", "flag"],
        data_page_size=4096,
        dictionary_pagesize_limit=2048,
        write_statistics=False,
    )
    meta = pq.ParquetFile(out).metadata
    assert meta.row_group(0).column(0).has_dictionary_page
    # RG 1 overflows dictionary_pagesize_limit=2048 so its data pages fall back to PLAIN (>2x RG 0 size).
    assert meta.row_group(1).column(0).total_uncompressed_size > meta.row_group(0).column(0).total_uncompressed_size * 2


def main() -> None:
    write_mixed(pathlib.Path(sys.argv[1]))


if __name__ == "__main__":
    main()
