"""Identical nullable values with and without Parquet dictionary encoding."""

import sys

import pyarrow as pa
import pyarrow.parquet as pq


values = pa.array([None if i % 11 == 0 else i % 7 for i in range(257)], type=pa.int64())
table = pa.table({"v": values})
pq.write_table(table, sys.argv[1], use_dictionary=["v"])
pq.write_table(table, sys.argv[2], use_dictionary=False)
assert "RLE_DICTIONARY" in pq.ParquetFile(sys.argv[1]).metadata.row_group(0).column(0).encodings
assert "RLE_DICTIONARY" not in pq.ParquetFile(sys.argv[2]).metadata.row_group(0).column(0).encodings
