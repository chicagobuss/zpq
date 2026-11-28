"""High-cardinality string GROUP BY keys with float sums, over more row groups than an ordered GROUP BY has blocks.

Arguments: three parts, then a budget file. The first part is dictionary-coded with a dictionary that fills part-way
through each key chunk, so chunks mix dictionary and PLAIN pages; the second is PLAIN throughout; the third keeps its
whole dictionary. Keys carry a long shared segment, so the parts are wide enough uncompressed that `-j16` plans
sixteen workers.

The budget file is 64 row groups of 2,500 rows over 40,001 PLAIN 100-byte-prefixed keys, which a small `--max-memory`
holds in one merged table only just.

The 90 row groups fold in the most blocks an ordered GROUP BY uses, with tens of thousands of distinct keys that
repeat across blocks, so every key's partials meet in a merge. Keys are long (like resource ARNs), some differ only
past byte 16, some are empty and about a tenth are NULL. `c` sums exactly (quarters) and ties at every cut; `u` does
not sum exactly, so its bits show the order its partials were added in.
"""
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq

ROWS = 2048
PAD = "service-" * 40
POOL = 40_000
SPECIAL = ["", "arn:aws:ec2:us-east-1:000000000000:instance/i-0a", "arn:aws:ec2:us-east-1:000000000000:instance/i-0b",
           "arn:aws:ec2:us-east-1:000000000000:instance/i-0"]


def key(row):
    if row % 10 == 3:
        return None
    j = (row * 7919 + (row // 977) * 104729) % (POOL + len(SPECIAL))
    if j >= POOL:
        return SPECIAL[j - POOL]
    return f"arn:aws:logs:us-west-2:{j % 97:012d}:log-group:/aws/{PAD}/{j * 2654435761 % 2**64:016x}-{j}"


def part(out, file_index, rgs, **options):
    base = file_index * 100 * ROWS
    rows = range(base, base + rgs * ROWS)
    k = [key(i) for i in rows]
    c = [float((i * 31) % 9) / 4 for i in rows]
    u = [((i * 7919) % 100_003) / 7.0 + 0.0123457 for i in rows]
    pq.write_table(
        pa.table({"k": pa.array(k, pa.string()), "c": pa.array(c, pa.float64()), "u": pa.array(u, pa.float64())}),
        out,
        row_group_size=ROWS,
        data_page_size=8192,
        write_statistics=False,
        **options,
    )


def budget(out):
    rows = range(160_000)
    table = pa.table({"k": ["ab" * 50 + str((i * 1709) % 40001) for i in rows], "v": [(i % 11) * 0.1 for i in rows]})
    pq.write_table(table, out, row_group_size=2500, use_dictionary=False, compression="zstd")


def main():
    part(pathlib.Path(sys.argv[1]), 0, 40, use_dictionary=True, dictionary_pagesize_limit=16 * 1024)
    part(pathlib.Path(sys.argv[2]), 1, 30, use_dictionary=False)
    part(pathlib.Path(sys.argv[3]), 2, 20, use_dictionary=True)
    budget(pathlib.Path(sys.argv[4]))


if __name__ == "__main__":
    main()
