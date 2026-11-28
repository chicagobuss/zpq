"""Dictionary-coded INT96 fixtures for calendar GROUP BY keys evaluated once per dictionary entry."""
import sys

import pyarrow as pa
import pyarrow.parquet as pq

second = 1_000_000_000
hour = 3600 * second
day = 24 * hour
y2025 = 1_735_689_600 * second  # 2025-01-01T00:00:00Z
# Hours on both sides of the epoch and of a year, quarter, month and week boundary, the day's last nanosecond and
# sub-second offsets: several entries share each day, week, month, quarter or year.
instants = sorted(set(
    [-day - 1, -1, 0, 1, day - 1, day, 1500, 1_000_500, 999_999_999]
    + [h * hour for h in range(-6, 6)]
    + [y2025 + h * hour + 250_000 for h in range(-5, 4)]
    + [y2025 + 89 * day + h * hour for h in (-1, 0, 23, 24)]  # 2025-03-31 and 2025-04-01
))


def column(file_index, group, n):
    out = []
    for i in range(n):
        if i % 13 == 5:
            out.append(None)
            continue
        # Each row group and file walks the instants from a different start, so its dictionary orders them
        # differently, and the second file holds only some of them.
        k = (i * 7 + group * 11 + file_index * 5) % len(instants)
        if file_index == 1 and k % 3 == 0:
            k = (k + 1) % len(instants)
        out.append(instants[k])
    return out


for file_index, path in enumerate(sys.argv[1:3]):
    ts, cost = [], []
    for group in range(3):
        values = column(file_index, group, 1024)
        # The second file's last row group outgrows its dictionary: later pages fall back to plain.
        if file_index == 1 and group == 2:
            values = values[:256] + [y2025 + 7 * day + i * 977 for i in range(768)]
        ts += values
        cost += [((i * 37 + group) % 101) * 0.37 + file_index * 0.01 for i in range(1024)]
    table = pa.table({"t": pa.array(ts, pa.timestamp("ns")), "ns": pa.array(ts, pa.int64()), "c": cost,
                      "id": list(range(len(ts)))})
    pq.write_table(table, path, use_deprecated_int96_timestamps=True, use_dictionary=["t"],
                   row_group_size=1024, data_page_size=512, write_batch_size=64,
                   dictionary_pagesize_limit=1024, write_statistics=False)

# One dictionary entry past the largest finite TIMESTAMP, in the first midnight beyond it: a filter can leave it out.
outside = 106_751_992 * 86_400_000
ms = [y2025 // 1_000_000 + h * 3_600_000 for h in range(48)]
pq.write_table(pa.table({"t": pa.array([outside] + ms * 4 + [None], pa.timestamp("ms")),
                         "c": [1.5] * 194}),
               sys.argv[3], use_deprecated_int96_timestamps=True, use_dictionary=True, write_statistics=False)

# An instant whose day lies outside DATE's range: TRY_CAST makes it NULL, the same group as the NULL rows.
pq.write_table(pa.table({"t": pa.array([None, -(2**31) * 86_400_000, 0, 100_000, 86_400_000] * 200, pa.timestamp("ms")),
                         "c": [1e18, 1., -1e18, -4.3, 2.1] * 200}),
               sys.argv[4], use_deprecated_int96_timestamps=True, use_dictionary=["t"], write_statistics=False)
