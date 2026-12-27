"""A sliced print reads the filter's columns first: a damaged page of another column fails it only where a kept slice
reaches it. `lf-clean` is the oracle's twin of `lf-corrupt`, whose `v` page 20 (rows 2560 to 2687) holds a level
stream no RLE run can hold. `k` and `s` are intact."""
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from datagen.corrupt import corrupt  # noqa: E402

clean, damaged = sys.argv[1:]
n = 4096
pq.write_table(pa.table({
    "k": pa.array(range(n), type=pa.int64()),
    "v": pa.array([i * 3 for i in range(n)], type=pa.int32()),
    "s": [f"s{i:04}" for i in range(n)],
}), clean, data_page_version="1.0", data_page_size=512, write_batch_size=128, use_dictionary=False,
    compression=None)
meta = pq.ParquetFile(clean).metadata
data = bytearray(pathlib.Path(clean).read_bytes())
corrupt(data, meta, "1.0", 0, 1, 20)
pathlib.Path(damaged).write_bytes(data)
