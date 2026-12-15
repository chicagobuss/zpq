"""Two files of one table apart only in which fields may be NULL, and UBIGINT columns without statistics beside signed
ones. Arguments: the files to write, in the order `main` names them."""
import sys

import pyarrow as pa
import pyarrow.parquet as pq

N = 6000


def table(first, key, optional, nulls):
    """`optional`: which of h, s, d, r, r.g and r.g.x may be NULL. `nulls`: whether those are, here and there."""
    def some(values, name, every):
        return [None if nulls and name in optional and i % every == 1 else v for i, v in enumerate(values)]

    n = range(first, first + N)
    h = some([i % 300 for i in n], "h", 7)
    s = some(["s%d" % (i % 90) for i in n], "s", 11)
    d = some([i / 4 for i in n], "d", 13)
    x = some([i % 500 for i in n], "x", 5)
    g = some([{"x": v} for v in x], "g", 17)
    r = some([{"g": v} for v in g], "r", 19)
    may = lambda name: name in optional
    inner = pa.struct([pa.field("x", pa.int32(), may("x"))])
    outer = pa.struct([pa.field("g", inner, may("g"))])
    fields = [pa.field("k", pa.int64(), False), pa.field("h", key, may("h")), pa.field("s", pa.string(), may("s")),
              pa.field("d", pa.float64(), may("d")), pa.field("r", outer, may("r"))]
    return pa.table([pa.array(list(n), pa.int64()), pa.array(h, key), pa.array(s), pa.array(d),
                     pa.array(r, outer)], schema=pa.schema(fields))


def numbers(first, kind, values):
    n = range(first, first + N)
    return pa.table({"k": pa.array(list(n), pa.int64()), "h": pa.array([values(i) for i in n], kind),
                     "v": pa.array([i % 7 for i in n], pa.int64())})


def main():
    out = iter(sys.argv[1:])

    def write(t, **options):
        pq.write_table(t, next(out), row_group_size=2500, **options)

    every = ("h", "s", "d", "r", "g", "x")
    paged = {"write_page_index": True, "data_page_size": 2048, "max_rows_per_page": 500}
    # flat-0, flat-1: the first file requires every field.
    write(table(0, pa.int64(), (), False))
    write(table(N, pa.int64(), every, True))
    # pages-0, pages-1: the second does, with v2 pages, a page index and no dictionary; its key is also narrower.
    write(table(0, pa.int64(), every, True), **paged)
    write(table(N, pa.int32(), (), False), data_page_version="2.0", use_dictionary=False, **paged)
    # mixed-0, mixed-1, mixed-2: neither requires all that the others do.
    write(table(0, pa.int64(), ("s", "r", "x"), True), write_statistics=False)
    write(table(N, pa.int64(), ("h", "g"), True), compression="zstd")
    write(table(2 * N, pa.int64(), ("d", "g", "x"), False))
    # fits-0, fits-1 and past-0, past-1: no statistics say whether the UBIGINTs fit BIGINT.
    over = 18446744073709551615
    write(numbers(0, pa.uint64(), lambda i: None if i % 9 == 0 else i % 700), write_statistics=False)
    write(numbers(N, pa.int64(), lambda i: None if i % 8 == 0 else i % 900 - 450))
    write(numbers(0, pa.int32(), lambda i: i % 900 - 450))
    write(numbers(N, pa.uint64(), lambda i: over if i == N + 4000 else i % 700), write_statistics=False)
    # tlaf-0, tlaf-1: the flat pair, the file that requires nothing first.
    write(table(0, pa.int64(), every, True))
    write(table(N, pa.int64(), (), False))


if __name__ == "__main__":
    main()
