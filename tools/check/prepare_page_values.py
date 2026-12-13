"""Indexed pages with no nulls let a null check pass without reading the values."""
import sys

import pyarrow as pa
import pyarrow.parquet as pq

fact, dim, plain = sys.argv[1:]
pq.write_table(pa.table({
    "id": range(4096),
    "v": [i % 50 for i in range(4096)],
    "s": ["02", "3"] * 2048,
}), fact, write_page_index=True, data_page_size=512, write_batch_size=128)
pq.write_table(pa.table({"k": range(0, 50, 2), "sk": [f"{k:02}" for k in range(0, 50, 2)]}), dim)

# A length-only nonempty test cannot supply a second join key or a residual.
pq.write_table(pa.table({
    "v": [i % 50 for i in range(10000)],
    "s": [f"{i % 50:02}" for i in range(10000)],
}), plain, use_dictionary=False)
