"""Indexed pages with no nulls let a null check pass without reading the values."""
import sys

import pyarrow as pa
import pyarrow.parquet as pq

fact, dim = sys.argv[1:]
pq.write_table(pa.table({
    "id": range(4096),
    "v": [i % 50 for i in range(4096)],
    "s": ["02", "3"] * 2048,
}), fact, write_page_index=True, data_page_size=512, write_batch_size=128)
pq.write_table(pa.table({"k": range(0, 50, 2)}), dim)
