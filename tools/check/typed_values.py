#!/usr/bin/env python3
"""Random typed columns through random operations, judged by zpq-check against DuckDB.

Each file holds a column of every kind in KINDS with random values, layout and writer choices. Every operation is
drawn over every kind it takes: --short deals the pairs at random up to --queries, --long runs them all. A missing
--seed is today's date. A repro is the work directory plus `zpq-check --only ID`.

Where docs/capabilities.md gives zpq another result type than DuckDB, the oracle's SQL computes wide and casts to the
documented type, so the values are still compared exactly. Only a DOUBLE sum or average of inexact values has slack.

A refusal passes only if DuckDB refuses the same question or ALLOWED names it. Anything else that is not a match
fails the run, a crash and a missing file included. KNOWN holds faults that are filed: they must still be wrong.
"""

import argparse, collections, datetime as dt, decimal, json, math, os, random, re, resource, shutil, struct
import subprocess, sys, time

import draw_report

D = decimal.Decimal
decimal.getcontext().prec = 80
SUM_ULPS = 4

SIGNED, UNSIGNED = ("i8", "i16", "i32", "i64"), ("u8", "u16", "u32", "u64")
INTS = SIGNED + UNSIGNED
RANGE = {k: ((-(1 << int(k[1:]) - 1), (1 << int(k[1:]) - 1) - 1) if k[0] == "i" else (0, (1 << int(k[1:])) - 1))
         for k in INTS}
DECS = ("dec4", "dec8", "dec16")  # by the bytes the widest value needs
FLOATS = ("f32", "f64")
TIMES = ("tm_ms", "tm_us", "tm_ns")
STAMPS, ZONED = ("ts_ms", "ts_us", "ts_ns"), ("tz_ms", "tz_us", "tz_ns")
KINDS = ("bool", "str", "bytes", "uuid", "flba", "date") + TIMES + STAMPS + ZONED + FLOATS + INTS + DECS
NUMS = INTS + DECS + FLOATS
MATH = tuple(k for k in NUMS if k != "u64")  # arithmetic over a UBIGINT is refused by name

# Refusals DuckDB does not share, each documented.
ALLOWED = ()
# Filed faults: id, SQL, the task. {kind} is a column of the first file; without one the query reads fixed_table.
# A match fails the run: take the entry out, and what op_choose or op_cast_text leaves out for it.
NO_ZERO = "CAST of a DECIMAL(p,p) to VARCHAR prints a zero before the point, where DuckDB prints none (1214745d)"
KNOWN = (
    ("text-no-zero", "SELECT CAST(d18 AS VARCHAR) AS v FROM '{path}'", NO_ZERO),
)

# One row at each limit, over fixed_table. A refusal is (exit code, message).
FIXED = (
    ("coalesce-column", "SELECT coalesce(mixed, x) AS v FROM '{path}'", None),
    ("coalesce-constant", "SELECT coalesce(mixed, 1.5e0) AS v FROM '{path}'", None),
    ("cast-18", "SELECT CAST(d18 AS DOUBLE) AS v FROM '{path}'", None),
    ("cast-19", "SELECT CAST(d19 AS DOUBLE) AS v FROM '{path}'", None),
    ("cast-20", "SELECT CAST(d20 AS DOUBLE) AS v FROM '{path}'", None),
    ("cast-21", "SELECT CAST(d21 AS DOUBLE) AS v FROM '{path}'", None),
    ("cast-22", "SELECT CAST(d22 AS DOUBLE) AS v FROM '{path}'", None),
    ("cast-23", "SELECT CAST(d23 AS DOUBLE) AS v FROM '{path}'", None),
    ("cast-m53", "SELECT CAST(m53 AS DOUBLE) AS v FROM '{path}'", None),
    ("cast-m53p", "SELECT CAST(m53p AS DOUBLE) AS v FROM '{path}'", None),
    ("epoch-ok", "SELECT epoch_ns(day_ok) AS v FROM '{path}'", None),
    ("epoch-bad", "SELECT epoch_ns(day_bad) AS v FROM '{path}'", (1, "does not fit")),
    ("mul-38", "SELECT CAST(0.1 AS DECIMAL(20,19)) * CAST(0.1 AS DECIMAL(19,19)) AS v FROM '{path}'", None),
    ("mul-39", "SELECT CAST(0.1 AS DECIMAL(20,20)) * CAST(0.1 AS DECIMAL(19,19)) AS v FROM '{path}'",
     (2, "more than 38 digits")),
    ("p9-p10", "SELECT p9 + p10 AS v FROM '{path}'", None),
    ("p18", "SELECT p18 + 1 AS v FROM '{path}'", None),
    ("p19", "SELECT p19 + 1 AS v FROM '{path}'", None),
    ("wide", "SELECT count(*) AS n FROM '{path}' WHERE wide = 9007199254740992.0", None),
)


def fixed_table():
    import pyarrow as pa
    def dec(p, s, u):
        return pa.array([D(u).scaleb(-s)], type=pa.decimal128(p, s))
    cols = {"d%d" % s: dec(s, s, 1) for s in range(18, 24)}
    cols.update(m53=dec(35, 19, 1 << 53), m53p=dec(35, 19, (1 << 53) + 1),
                day_ok=pa.array([dt.date(2262, 4, 11)]), day_bad=pa.array([dt.date(2262, 4, 12)]),
                p9=dec(9, 0, 999999999), p10=dec(10, 0, 1000000000), p18=dec(18, 0, 10 ** 18 - 1),
                p19=dec(19, 0, 10 ** 18), wide=dec(16, 0, (1 << 53) + 1),
                mixed=dec(17, 3, 17472842155438677), x=pa.array([1.5]))
    return pa.table(cols)


# ── Columns ──

Col = collections.namedtuple("Col", "name kind prec scale calm vals")  # calm: sums and products fit


def f32(x):
    return struct.unpack("f", struct.pack("f", x))[0]


def ticks(kind, rng, n):
    """Times and timestamps as their stored integers, so a NANOSECOND value keeps its last digits."""
    per = {"ms": 10 ** 3, "us": 10 ** 6, "ns": 10 ** 9}[kind[3:]]
    if kind in TIMES:
        top = 86400 * per - 1
        return [0, 1, top, per, 3723 * per + per // 2] + [rng.randint(0, top) for _ in range(n)]
    far = (1 << 63) // per - 1 if per == 10 ** 9 else 253402300799
    return [0, -1, 1, -per, 86400 * per, 1704067200 * per, -86400 * per - 1, far * per, -min(far, 62135596800) * per] + \
        [rng.randint(-2 * 10 ** 9, 4 * 10 ** 9) * per + rng.choice((0, 1, per // 2, per - 1)) for _ in range(n)]


def pool(kind, prec, scale, calm, rng, n):
    """At least n values: every end of the type first, then random ones."""
    if kind == "bool":
        return [True, False]
    if kind == "str":
        same = "shared-prefix-" * 6
        return ["", "a", "Z", " pad ", "7", "-12.50", "it's", "é", "日本", "a%b_c", same + "a", same + "b", "nan", "0x1F"] + \
            ["%s%d" % (rng.choice(("k", "key-", same, "é")), rng.randrange(10 ** 6)) for _ in range(n)]
    if kind == "bytes":
        return [b"", b"\x00", b"\xff", b"a", b"\x00\x01", b"\xff\xfe" * 40] + \
            [rng.randbytes(rng.randrange(1, 12)) for _ in range(n)]
    if kind == "uuid":
        ends = [b"\x00" * 16, b"\xff" * 16, b"\x7f" + b"\xff" * 15, b"\x80" + b"\x00" * 15,
                bytes(range(16))]
        return ends + [rng.randbytes(16) for _ in range(n)]
    if kind == "flba":
        return [b"\x00\x00\x00\x00", b"\xff\xff\xff\xff", b"abcd", b"\x22\x27\x5c\x0a"] + \
            [rng.randbytes(4) for _ in range(n)]
    if kind == "date":
        ends = [dt.date(1970, 1, 1), dt.date(1969, 12, 31), dt.date(1, 1, 1), dt.date(9999, 12, 31), dt.date(2024, 2, 29),
                dt.date(1900, 2, 28), dt.date(2262, 4, 11), dt.date(2000, 1, 1)]
        return ends + [dt.date.fromordinal(rng.randint(690000, 760000)) for _ in range(n)]
    if kind[:3] in ("tm_", "ts_", "tz_"):
        return ticks(kind, rng, n)
    if kind in FLOATS:
        if calm:  # quarters: sums are exact in any order
            return [0.0, 0.25, -0.25] + [rng.randint(-40000, 40000) / 4 for _ in range(n)]
        ends = [0.0, -0.0, math.inf, -math.inf, math.nan, 1.5, -1.5, 0.1, 16777217.0, float(1 << 53), 1e-40, 3.4e38]
        # The limit of a DECIMAL(p,s) is a power of ten, and from 10^23 on its DOUBLE is not exact.
        limits = [float("1e%d" % k) * rng.choice((1, -1)) for k in range(1, 39)]
        ends += limits + [math.nextafter(x, 0) for x in limits]
        if kind == "f64":
            ends += [5e-324, 1.7976931348623157e308, 9007199254740993.0, 2.0 ** 63, 2.0 ** 64, 0.5, 2.5]
            wild = [struct.unpack("d", rng.randbytes(8))[0] for _ in range(n // 2)]
        else:
            wild = [struct.unpack("f", rng.randbytes(4))[0] for _ in range(n // 2)]
        out = ends + [x for x in wild if x == x] + [rng.randint(-10 ** 6, 10 ** 6) / 100 for _ in range(n)]
        return [f32(x) for x in out] if kind == "f32" else out
    if kind in INTS:
        lo, hi = RANGE[kind]
        if calm:
            most = {"8": 10, "16": 100}.get(kind[1:], 10 ** 4)  # products fit the type
            lo, hi = max(lo, -most), min(hi, most)
            return [0, 1, lo, hi] + [rng.randint(lo, hi) for _ in range(n)]
        marks = [0, 1, -1, 7, lo, lo + 1, hi, hi - 1]
        marks += [s * ((1 << b) + e) for b in (7, 8, 15, 16, 24, 31, 32, 53, 63) for e in (-1, 0, 1) for s in (1, -1)]
        return [m for m in marks if lo <= m <= hi] + [rng.randint(lo, hi) for _ in range(n)]
    top = 10 ** min(prec, 17 if calm else 38) - 1  # past 2^53, and a product still fits 38 digits
    marks = [0, 1, -1, 5, -5, top, -top, top // 2, 1 << 53, (1 << 53) + 1, -(1 << 53) - 1, (1 << 63) - 1, 1 << 63,
             1 << 64, 10 ** scale, -(10 ** scale)]
    marks += [sign * k * 10 ** e // 2 for e in (scale, scale // 2) for k in (1, 3, 5) for sign in (1, -1)]  # ties
    raw = [m for m in marks if -top <= m <= top] + [rng.randint(-top, top) for _ in range(n)]
    return [D(u).scaleb(-scale) for u in raw]


def layout(values, rng, rows, how, nulls):
    """Spread the pool over the rows: sorted and runs let statistics skip row groups, cycle fills every one."""
    d = len(values)
    if how == "sorted":
        values = sorted(values, key=lambda v: (v != v, v))
        out = [values[i * d // rows] for i in range(rows)]
    elif how == "cycle":
        out = [values[i % d] for i in range(rows)]
    elif how == "runs":
        out = [values[(i // 97 * 31) % d] for i in range(rows)]
    else:
        out = [rng.choice(values) for _ in range(rows)]
    if nulls == "some":
        out = [None if i % 17 == 0 else v for i, v in enumerate(out)]
    elif nulls == "blocks":
        out = [None if i // 400 % 3 == 1 else v for i, v in enumerate(out)]
    return out


def arrow_type(c):
    import pyarrow as pa
    if c.kind in DECS:
        return pa.decimal128(c.prec, c.scale)
    unit = c.kind[3:]
    if c.kind in TIMES:
        return pa.time32(unit) if unit == "ms" else pa.time64(unit)
    if c.kind in STAMPS:
        return pa.timestamp(unit)
    if c.kind in ZONED:
        return pa.timestamp(unit, "UTC")
    return {"bool": pa.bool_(), "str": pa.string(), "bytes": pa.binary(), "uuid": pa.uuid(), "flba": pa.binary(4),
            "date": pa.date32(), "f32": pa.float32(),
            "f64": pa.float64(), "i8": pa.int8(), "i16": pa.int16(), "i32": pa.int32(), "i64": pa.int64(),
            "u8": pa.uint8(), "u16": pa.uint16(), "u32": pa.uint32(), "u64": pa.uint64()}[c.kind]


def draw_columns(rng, rows):
    """Every kind, the numbers twice (calm, then the whole range), and more DECIMALs of random width and scale."""
    want = [(k, False) for k in KINDS] + [(k, True) for k in NUMS] + [(rng.choice(DECS), rng.random() < 0.5) for _ in range(6)]
    cols = [Col("id", "i64", 0, 0, True, list(range(rows)))]
    for i, (kind, calm) in enumerate(want):
        prec = scale = 0
        if kind in DECS:
            prec = rng.randint(*{"dec4": (1, 9), "dec8": (10, 18), "dec16": (19, 38)}[kind])
            scale = rng.choice((0, prec, rng.randint(0, prec), min(2, prec)))
        size = rng.choice((3, 40, 300, rows, rows))
        vals = pool(kind, prec, scale, calm, rng, size)
        if size < 30:
            vals = rng.sample(vals, min(size + 1, len(vals)))
        vals = layout(vals, rng, rows, rng.choice(("sorted", "cycle", "runs", "random")),
                      rng.choice(("none", "some", "blocks")))
        cols.append(Col("c%d_%s%s" % (i, kind, "_calm" if calm else ""), kind, prec, scale, calm, vals))
    return cols


ENCODINGS = {"i32": ("PLAIN", "DELTA_BINARY_PACKED", "BYTE_STREAM_SPLIT"), "str": ("PLAIN", "DELTA_LENGTH_BYTE_ARRAY",
             "DELTA_BYTE_ARRAY"), "f64": ("PLAIN", "BYTE_STREAM_SPLIT")}
for _same, _as in ((INTS + TIMES + STAMPS + ZONED + ("date",), "i32"), (("bytes",), "str"), (("f32",), "f64")):
    ENCODINGS.update({k: ENCODINGS[_as] for k in _same})


def write_file(cols, path, rng):
    """Returns the writer choices, for the report."""
    import pyarrow as pa, pyarrow.parquet as pq
    table = pa.table([pa.array(c.vals, type=arrow_type(c)) for c in cols], schema=pa.schema(
        [pa.field(c.name, arrow_type(c), nullable=None in c.vals or rng.random() < 0.5) for c in cols]))
    coded = [c.name for c in cols if c.kind != "bool" and rng.random() < 0.6]
    plain = {c.name: rng.choice(ENCODINGS[c.kind]) for c in cols if c.name not in coded and c.kind in ENCODINGS}
    how = dict(row_group_size=rng.choice((100, 500, 1500, 10 ** 6)), use_dictionary=coded, column_encoding=plain,
               write_statistics=rng.random() < 0.8, write_page_index=rng.random() < 0.5,
               data_page_version=rng.choice(("1.0", "2.0")), data_page_size=rng.choice((256, 4096, 1 << 20)),
               dictionary_pagesize_limit=rng.choice((512, 1 << 20)), write_batch_size=rng.choice((16, 1024)),
               store_decimal_as_integer=rng.random() < 0.5, compression=rng.choice(("NONE", "SNAPPY", "ZSTD")))
    pq.write_table(table, path, **how)
    pq.write_table(table, twin(path), use_dictionary=False, write_statistics=False, compression="NONE")
    return how


def twin(path):
    """The same rows, written the plain way. The oracle reads this one, so no writer choice can mislead DuckDB too:
    its own row-group skipping loses the NaN that `f > -0.0` keeps."""
    return path.replace(".parquet", ".plain.parquet")


# ── Expressions: what zpq is asked, what DuckDB is asked, and the type ──

E = collections.namedtuple("E", "z d t")  # t: "int", "dbl", ("dec", p, s), "str", "other"
DIGITS = {"i8": 10, "i16": 10, "i32": 10, "u8": 10, "u16": 10, "u32": 10, "i64": 19}


def col(c):
    if c.kind in INTS:
        return E(c.name, c.name, "int")
    if c.kind in FLOATS:
        return E(c.name, "CAST(%s AS DOUBLE)" % c.name, "dbl")
    if c.kind in DECS:
        return E(c.name, c.name, ("dec", c.prec, c.scale))
    return E(c.name, c.name, "str" if c.kind == "str" else "other")


def settle(e):
    """The oracle's expression at the type zpq documents: a computed integer is a BIGINT, a DECIMAL has t's width."""
    if isinstance(e.t, tuple):
        return "CAST(%s AS DECIMAL(%d,%d))" % (e.d, e.t[1], e.t[2])
    return "CAST(%s AS BIGINT)" % e.d if e.t == "int" else e.d


def as_dec(e, c):
    """(digits before the point, scale) as DECIMAL arithmetic counts them."""
    return (DIGITS[c.kind], 0) if e.t == "int" else (e.t[1] - e.t[2], e.t[2])


def arith(op, a, b):
    """a op b over columns, or None where zpq refuses the types by name."""
    x, y = col(a), col(b)
    z = "%s %s %s" % (a.name, op, b.name)
    if op == "/":
        return E(z, "CAST(%s AS DOUBLE) / CAST(%s AS DOUBLE)" % (a.name, b.name), "dbl")
    if "dbl" in (x.t, y.t) or x.t == y.t == "int":
        if op == "//" and x.t != y.t:
            return None
        return E(z, "%s %s %s" % (x.d, op, y.d), "dbl" if "dbl" in (x.t, y.t) else "int")
    (ia, sa), (ib, sb) = as_dec(x, a), as_dec(y, b)
    if op == "*":
        p, s = min(38, ia + sa + ib + sb), sa + sb
        if s > 38:
            return None
    elif op in "+-":
        s = max(sa, sb)
        p = min(38, max(ia, ib) + s + 1)
    else:
        return None
    wide = ["CAST(%s AS DECIMAL(38,%d))" % (c.name, n) for c, n in ((a, sa), (b, sb))]
    return E(z, "%s %s %s" % (wide[0], op, wide[1]), ("dec", p, s))


def exact_mean(c):
    """avg of a DECIMAL as documented: the exact mean at up to four more digits, rounded half away from zero, once."""
    q = min(38, c.prec + 4)
    scale = c.scale + q - c.prec
    n = "CAST(count(%s) AS HUGEINT)" % c.name
    whole = "abs(CAST(replace(CAST(sum(%s) AS VARCHAR), '.', '') AS HUGEINT))" % c.name
    mean = "(2 * %s * 1%s + %s) // nullif(2 * %s, 0)" % (whole, "0" * (q - c.prec), n, n)
    digits = "format('{:0%dd}', %s)" % (scale + 1, mean)
    sign = "CASE WHEN sum(%s) < 0 THEN '-' ELSE '' END" % c.name
    return "CAST(%s || left(%s, -%d) || '.' || right(%s, %d) AS DECIMAL(%d,%d))" % (
        sign, digits, scale, digits, scale, q, scale) if scale else \
        "CAST(%s || %s AS DECIMAL(%d,0))" % (sign, digits, q)


# ── Literals and predicates ──

def stamp_text(kind, v):
    per, width = {"ms": (10 ** 3, 3), "us": (10 ** 6, 6), "ns": (10 ** 9, 9)}[kind[3:]]
    whole, part = divmod(v, per)
    if kind in TIMES:
        return "%02d:%02d:%02d.%0*d" % (whole // 3600, whole // 60 % 60, whole % 60, width, part)
    at = dt.datetime(1970, 1, 1) + dt.timedelta(seconds=whole)
    return "%04d-%02d-%02d %02d:%02d:%02d.%0*d" % (at.year, at.month, at.day, at.hour, at.minute, at.second, width, part)


def literal(c, v):
    k = c.kind
    if k == "bool":
        return "TRUE" if v else "FALSE"
    if k == "str":
        return "'%s'" % v.replace("'", "''")
    if k == "uuid":
        h = v.hex()
        return "'%s-%s-%s-%s-%s'" % (h[:8], h[8:12], h[12:16], h[16:20], h[20:])
    if k == "date":
        return "DATE '%04d-%02d-%02d'" % (v.year, v.month, v.day)
    if k in TIMES:
        return "'%s'" % stamp_text(k, v)
    if k in STAMPS + ZONED:
        return "TIMESTAMP '%s'" % stamp_text(k, v)
    if k in FLOATS:
        return "%.17e" % v
    return format(v, "f") if k in DECS else str(v)


def usable(c, v):
    """Values a literal can spell: bytes/flba have none in both engines, and neither do NaN and infinity."""
    return v is not None and c.kind not in ("bytes", "flba") and not (c.kind in FLOATS and (v != v or math.isinf(v)))


def near(c, v, rng):
    """A value of the column, or its neighbour, so a comparison falls on both sides of a limit."""
    step = rng.choice((0, 0, 1, -1))
    if step == 0 or c.kind in ("bool", "str", "uuid"):
        return v
    if c.kind in INTS:
        return min(max(v + step, RANGE[c.kind][0]), RANGE[c.kind][1])
    if c.kind in DECS:
        w = v + D(step).scaleb(-c.scale)
        return w if abs(w) < D(10) ** (c.prec - c.scale) else v
    if c.kind in FLOATS:
        return v
    if c.kind == "date":
        return min(max(v.toordinal() + step, 1), dt.date.max.toordinal()) and \
            dt.date.fromordinal(min(max(v.toordinal() + step, 1), dt.date.max.toordinal()))
    return v


def predicate(c, rng, like=True):
    have = [v for v in rng.sample(c.vals, 40) if usable(c, v)]
    if not have or rng.random() < 0.12:
        return "%s IS %sNULL" % (c.name, rng.choice(("", "NOT ")))
    lits = [literal(c, near(c, rng.choice(have), rng)) for _ in range(3)]
    if c.kind == "bool":
        return rng.choice((c.name, "NOT " + c.name, "%s = %s" % (c.name, lits[0])))
    if like and c.kind == "str" and rng.random() < 0.2:
        return "%s LIKE '%s%%'" % (c.name, rng.choice(("k", "shared", "a", "é")))
    shape = rng.random()
    if shape < 0.15:
        return "%s BETWEEN %s AND %s" % (c.name, lits[0], lits[1])
    if shape < 0.3:
        return "%s %sIN (%s)" % (c.name, rng.choice(("", "NOT ")), ", ".join(lits))
    return "%s %s %s" % (c.name, rng.choice(("=", "<>", "<", "<=", ">", ">=")), lits[0])


# ── Operations: each returns a Q for the column c, or None ──

Q = collections.namedtuple("Q", "z d order whole bound")


def ask(z, d=None, order=None, whole=None, bound=None):
    return Q(z, d or z, order, whole, bound)


def rows_of(items, tail=""):
    """SELECT id and the items: the id ties every value to its row."""
    z = ", ".join("%s AS v%d" % (e.z, i) for i, e in enumerate(items))
    d = ", ".join("%s AS v%d" % (settle(e), i) for i, e in enumerate(items))
    return ask("SELECT id, %s FROM '{path}'%s" % (z, tail), "SELECT id, %s FROM '{path}'%s" % (d, tail))


def pick(rng, cols, kinds, calm=None):
    return rng.choice([c for c in cols if c.kind in kinds and c.name != "id" and calm in (None, c.calm)])


def aggregates(c, rng):
    """(zpq's text, DuckDB's, whether it is a DOUBLE total with rounding) over c."""
    n, out = c.name, [("count(%s)" % c.name,) * 2 + (False,)]
    out += [("%s(%s)" % (f, n),) * 2 + (False,) for f in ("min", "max")]
    if c.kind in INTS:
        out += [("sum(%s)" % n, "CAST(sum(%s) AS BIGINT)" % n, False), ("avg(%s)" % n,) * 2 + (False,)]
    elif c.kind in DECS:
        out += [("sum(%s)" % n,) * 2 + (False,), ("avg(%s)" % n, exact_mean(c), False)]
    elif c.kind in FLOATS and c.calm:
        out += [("sum(%s)" % n, "sum(CAST(%s AS DOUBLE))" % n, False), ("avg(%s)" % n, "avg(CAST(%s AS DOUBLE))" % n, False)]
    return out if c.calm or c.kind not in NUMS else out[:3] + out[3:][:c.kind in DECS]


def op_bare(c, cols, rng):
    return ask("SELECT id, %s FROM '{path}'" % c.name)


def op_filter(c, cols, rng):
    """Twelve filters as one set operation. Each branch skips its own row groups and pages."""
    same = [o for o in cols[1:] if o.kind == c.kind]
    branches = []
    for i in range(12):
        where = predicate(rng.choice(same), rng)
        if i % 4 == 3:
            where = "%s %s %s(%s)" % (where, rng.choice(("AND", "OR")), rng.choice(("", "NOT ")), predicate(rng.choice(cols[1:]), rng))
        branches.append("SELECT count(*) AS n, min(id) AS a, max(id) AS b, {sum} AS s FROM '{path}' WHERE " + where)
    text = " UNION ALL ".join(branches)
    # zpq-check reads the names off a plain SELECT, not off a set operation.
    return ask(text.replace("{sum}", "sum(id)"), "SELECT n, a, b, s FROM (%s)" % text.replace("{sum}", "CAST(sum(id) AS BIGINT)"))


def op_filter_rows(c, cols, rng):
    other = rng.choice(cols[1:])
    return ask("SELECT id, %s, %s AS o FROM '{path}' WHERE %s" % (c.name, other.name, predicate(c, rng)))


def op_compare(c, cols, rng):
    if c.kind in NUMS:
        fits = [o for o in cols if o.kind in NUMS and o is not c and not (
            # DuckDB brings two DECIMALs to one type first, and refuses a value that needs more than 38 digits there.
            {c.kind, o.kind} & set(DECS) and not {c.kind, o.kind} & set(FLOATS) and
            max(x.prec - x.scale if x.kind in DECS else 20 for x in (c, o)) + max(c.scale, o.scale) > 38)]
    else:
        fits = [o for o in cols if o.kind == c.kind]
    other = rng.choice(fits)
    return ask("SELECT id FROM '{path}' WHERE %s %s %s" % (c.name, rng.choice(("=", "<>", "<", "<=", ">", ">=")), other.name))


def op_arith(c, cols, rng):
    items = []
    for op in ("+", "-", "*", "/", "//", "%", "+", "*"):
        other = pick(rng, cols, MATH, True)
        if op == "-" and {c.kind, other.kind} <= set(UNSIGNED) and rng.random() < 0.9:
            continue  # below zero both engines refuse it
        e = arith(op, c, other)
        if e:
            items.append(e)
    return rows_of(items)


def op_unary(c, cols, rng):
    x, n = col(c), c.name
    # A number's minus and abs overflow at the end of its own type, as DuckDB's do.
    # A FLOAT keeps its type in abs(), floor() and ceil(). Its minus and round() are DOUBLE in zpq.
    items = [E("-" + n, "-" + (x.d if c.kind in FLOATS else n), x.t), E("abs(%s)" % n, "abs(%s)" % n, x.t)]
    if c.kind in DECS:
        k = rng.randint(0, c.scale)
        items += [E(f % n, f % n, ("dec", c.prec, s)) for f, s in (("round(%%s, %d)" % k, k), ("floor(%s)", 0), ("ceil(%s)", 0))]
    elif c.kind in FLOATS:
        items += [E("round(%s)" % n, "round(%s)" % x.d, "dbl")] + [E(f % n, f % n, "dbl") for f in ("floor(%s)", "ceil(%s)")]
    return rows_of(items)


def op_cast_number(c, cols, rng):
    n, items = c.name, []
    # A DOUBLE meets each precision's limit in its own rounding, so a FLOAT or DOUBLE column is cast to them all.
    widths = range(1, 39) if c.kind in FLOATS else [rng.randint(1, 38) for _ in range(4)]
    for to in ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "DOUBLE", *widths):
        if isinstance(to, int):
            p = to
            # Often near the column's own scale, where the cast keeps digits and has to round.
            to = "DECIMAL(%d,%d)" % (p, rng.choice((rng.randint(0, p), min(p, max(c.scale - 1, 0)))))
        elif c.kind == "u64":
            continue
        e = "TRY_CAST(%s AS %s)" % (n, to)
        items.append(E(e, e, "int" if to.endswith("INT") or to == "INTEGER" else "other"))
    return rows_of(items) if items else None


def op_cast_double(c, cols, rng):
    e = "CAST(%s AS DOUBLE)" % c.name
    return rows_of([E(e, e, "dbl")])


def op_cast_text(c, cols, rng):
    if c.kind in DECS and c.scale == c.prec:  # in KNOWN
        return None
    e = "CAST(%s AS VARCHAR)" % c.name
    return rows_of([E(e, e, "str")])


def op_choose(c, cols, rng):
    """CASE, coalesce, least and greatest, mixing the types that have a common one."""
    items = []
    for _ in range(6):
        # Half of a DECIMAL's or a DOUBLE's partners are of the other family: they meet at DOUBLE.
        across = DECS if c.kind in FLOATS else FLOATS if c.kind in DECS else MATH
        # A TIME in milliseconds and one in microseconds are one type, and TIME_NS is another.
        same = ("tm_ms", "tm_us") if c.kind in ("tm_ms", "tm_us") else (c.kind,)
        other = pick(rng, cols, same if c.kind not in NUMS else rng.choice((across, MATH)))
        x, y, t = col(c), col(other), "other"
        if c.kind in NUMS:
            t = "dbl" if "dbl" in (x.t, y.t) else "int"
        if isinstance(x.t, tuple) or isinstance(y.t, tuple):
            if t != "dbl":
                # The common type has every digit either side needs. A value that does not fit 38 is refused.
                (ia, sa), (ib, sb) = as_dec(x, c), as_dec(y, other)
                t = ("dec", max(ia, ib) + max(sa, sb), max(sa, sb))
                if t[1] > 38:
                    continue
        b = pick(rng, cols, ("bool",)).name
        forms = ["CASE WHEN %s THEN {0} ELSE {1} END" % b, "CASE WHEN %s IS NULL THEN {1} WHEN %s THEN {0} END" % (b, b)]
        if c.kind != "bool":  # coalesce of BOOLEANs is refused by name
            forms += ["coalesce({0}, {1})", "coalesce({1}, {0}, {1})"]
        if c.kind != "bool":
            forms += ["least({0}, {1})", "greatest({0}, {1})"]
        form = rng.choice(forms)
        if c.kind == other.kind == "f32":  # FLOATs alone stay FLOAT
            x, y = x._replace(d=x.z), y._replace(d=y.z)
        items.append(E(form.format(x.z, y.z), form.format(x.d, y.d), t))
    return rows_of(items) if items else None


def op_time_part(c, cols, rng):
    n = c.name
    calls = ["year(%s)", "month(%s)", "day(%s)", "quarter(%s)", "dayofweek(%s)", "dayofyear(%s)", "week(%s)",
             "date_trunc('month', %s)", "CAST(%s AS DATE)"]
    if c.kind != "date":
        calls += ["hour(%s)", "minute(%s)", "second(%s)", "epoch_us(%s)", "date_trunc('hour', %s)", "CAST(%s AS TIMESTAMP)"]
    # DuckDB's year(t) rounds a TIMESTAMP_NS up to a microsecond first. Its date_part does not, and zpq follows that.
    part = {"dayofweek(%s)": "dow", "dayofyear(%s)": "doy"}
    asked = lambda f: "date_part('%s', %s)" % (part.get(f, f[:-4]), n) if c.kind[3:] == "ns" and f.endswith("(%s)") and \
        not f.startswith("epoch") else f % n
    return rows_of([E(f % n, asked(f), "other") for f in calls])


def op_text(c, cols, rng):
    n = c.name
    calls = ["upper(%s)", "lower(%s)", "length(%s)", "strlen(%s)", "substr(%s, 2, 3)", "%s || 'é'", "replace(%s, 'a', 'bb')",
             "trim(%s)", "left(%s, 2)", "right(%s, 2)", "nullif(%s, '7')", "TRY_CAST(%s AS DOUBLE)", "TRY_CAST(%s AS BIGINT)"]
    return rows_of([E(f % n, f % n, "other") for f in calls])


def op_total(c, cols, rng):
    aggs = aggregates(c, rng) + [("count(DISTINCT %s)" % c.name,) * 2 + (False,)]
    where = " WHERE " + predicate(rng.choice(cols[1:]), rng) if rng.random() < 0.6 else ""
    return ask(*("SELECT %s FROM '{path}'%s" % (", ".join("%s AS a%d" % (a[i], k) for k, a in enumerate(aggs)), where)
                 for i in (0, 1)))


def grouped(keys, c, rng, where="", tail=""):
    aggs = rng.sample(aggregates(c, rng), 2)
    return ["SELECT %s, count(*) AS n, %s FROM '{path}'%s GROUP BY %s%s" % (
        keys, ", ".join("%s AS a%d" % (a[i], k) for k, a in enumerate(aggs)), where, keys, tail) for i in (0, 1)], aggs


def op_group(c, cols, rng):
    """The kind as a key, alone or beside another, with aggregates of any column."""
    keys = c.name if rng.random() < 0.6 else "%s, %s" % (c.name, rng.choice([o for o in cols[1:] if o is not c]).name)
    where = " WHERE " + predicate(rng.choice(cols[1:]), rng) if rng.random() < 0.3 else ""
    (z, d), _ = grouped(keys, rng.choice(cols[1:]), rng, where)
    return ask(z, d)


def op_group_value(c, cols, rng):
    """The kind under the aggregates."""
    (z, d), _ = grouped(rng.choice(cols[1:]).name, c, rng)
    return ask(z, d)


def op_having(c, cols, rng):
    key = rng.choice(cols[1:])
    have = [v for v in c.vals if usable(c, v)]
    if not have:
        return None
    test = "%s(%s) %s %s" % (rng.choice(("min", "max")), c.name, rng.choice(("<", ">=", "=", "<>")), literal(c, rng.choice(have)))
    if c.kind in MATH and c.calm and c.kind not in FLOATS and rng.random() < 0.5:
        test = "sum(%s) > %d" % (c.name, rng.randint(-100, 100))
    (z, d), _ = grouped(key.name, c, rng, tail=" HAVING " + test)
    return ask(z, d)


def op_having_key(c, cols, rng):
    # DuckDB drops the groups before it sums, so a sum too wide for a DECIMAL in one of them is an error in zpq alone.
    value = rng.choice([o for o in cols[1:] if o.calm or o.kind not in DECS])
    (z, d), _ = grouped(c.name, value, rng, tail=" HAVING " + predicate(c, rng, like=False))
    return ask(z, d)


def op_distinct(c, cols, rng):
    names = c.name if rng.random() < 0.6 else "%s, %s" % (c.name, rng.choice([o for o in cols[1:] if o is not c]).name)
    return ask("SELECT DISTINCT %s FROM '{path}'" % names)


def op_order(c, cols, rng):
    """The kind as the sort key. Ties may fall either way, so the cut rows are checked against the whole answer."""
    desc = rng.random() < 0.5
    other = rng.choice([o for o in cols[1:] if o is not c])
    keys = [(c.name, desc)] + ([(other.name, not desc)] if rng.random() < 0.3 else [])
    by = ", ".join("%s%s%s" % (k, " DESC" if down else "", rng.choice(("", " NULLS FIRST", " NULLS LAST"))) for k, down in keys)
    body = "SELECT %s, id FROM '{path}'" % ", ".join(k for k, _ in keys)
    if rng.random() < 0.3:
        body += " WHERE " + predicate(rng.choice(cols[1:]), rng)
    order = [{"column": k, "desc": down} for k, down in keys]
    if rng.random() < 0.2:
        return ask("%s ORDER BY %s" % (body, by), order=order)
    cut = "%s ORDER BY %s LIMIT %d%s" % (body, by, rng.choice((1, 10, 700)), rng.choice(("", " OFFSET 5")))
    return ask(cut, order=order, whole=body)


def op_top_group(c, cols, rng):
    """Groups cut by the kind: as the key, or under min or max."""
    key = c if rng.random() < 0.5 else rng.choice(cols[1:])
    rank = key.name if key is c else "m"
    body = "SELECT %s, count(*) AS n, %s(%s) AS m FROM '{path}' GROUP BY %s" % (key.name, rng.choice(("min", "max")), c.name, key.name)
    desc = rng.random() < 0.5
    by = "%s%s%s" % (rank, " DESC" if desc else "", rng.choice(("", " NULLS FIRST", " NULLS LAST")))
    return ask("%s ORDER BY %s LIMIT %d" % (body, by, rng.choice((1, 7, 40))), order=[{"column": rank, "desc": desc}], whole=body)


def sort_key(name, rng):
    return name + rng.choice(("", " DESC")) + rng.choice(("", " NULLS FIRST", " NULLS LAST"))


def op_window(c, cols, rng):
    """The kind as a window's partition, sort key and argument, beside computed items. The id breaks every tie a frame
    could show."""
    by = rng.choice(("", "PARTITION BY %s " % c.name, "PARTITION BY %s " % rng.choice(cols[1:]).name))
    key = sort_key(rng.choice((c, rng.choice(cols[1:]))).name, rng)
    frame = rng.choice(("", " ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING", " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"))
    peers, rows = "(%sORDER BY %s)" % (by, sort_key(c.name, rng)), "(%sORDER BY %s, id%s)" % (by, key, frame)
    calls = ["rank() OVER " + peers, "dense_rank() OVER " + peers, "count(%s) OVER %s" % (c.name, peers)]
    calls += ["%s(%s) OVER %s" % (f, c.name, w) for f in ("min", "max") for w in (peers, rows)]
    calls += ["%s(%s) OVER %s" % (f, c.name, rows) for f in ("first_value", "last_value")]
    calls += ["%s(%s, 2) OVER (%sORDER BY %s, id)" % (f, c.name, by, key) for f in ("lag", "lead")]
    items = [E(call, call, "other") for call in rng.sample(calls, 3)]
    if c.kind in SIGNED + DECS + FLOATS and c.calm:  # a window's sum of an unsigned column is refused by name
        total = "sum(%%s) OVER %s" % rng.choice((peers, rows))
        items.append(E(total % c.name, total % col(c).d, "int" if c.kind in INTS else "other"))
    number = "row_number() OVER (ORDER BY %s, id)" % key
    items.append(E(number + " * 2", number + " * 2", "int"))
    # Plain computed items: the rows reach the windows through a stage of their own.
    items += [e for e in (arith(op, pick(rng, cols, MATH, True), pick(rng, cols, MATH, True)) for op in "+*") if e]
    return rows_of(items)


def op_window_group(c, cols, rng):
    """Windows over groups: the kind as the key, or under the aggregates."""
    key = c if rng.random() < 0.6 else rng.choice(cols[1:])
    value = rng.choice(("min", "max")) + "(%s)" % c.name
    items = [value, "count(*) + 1", "rank() OVER (ORDER BY count(*) DESC)", "rank() OVER (ORDER BY %s)" % sort_key(value, rng),
             "lag(%s) OVER (ORDER BY %s)" % (key.name, sort_key(key.name, rng)),
             "%s(%s) OVER (PARTITION BY count(*))" % (rng.choice(("min", "max")), value)]
    total = "sum(count(*)) OVER (ORDER BY %s)" % sort_key(key.name, rng)
    return ask(*("SELECT %s, %s FROM '{path}' GROUP BY %s" % (
        key.name, ", ".join("%s AS v%d" % (x, i) for i, x in enumerate(items + [t])), key.name)
        for t in (total, "CAST(%s AS BIGINT)" % total)))


def op_rounded_total(c, cols, rng):
    """Totals of inexact DOUBLEs: the one place with slack, against DuckDB's compensated sum."""
    n = pick(rng, cols, [k for k in INTS if k != "u64"], True).name
    z = "SELECT %s AS g, sum(%s / 100.0e0) AS s FROM '{path}' GROUP BY 1"
    return ask(z % (c.name, n), z.replace("sum(", "fsum(") % (c.name, n), bound=["s"])


HAVES = tuple(k for k in KINDS if k not in TIMES + ("bool", "uuid"))  # HAVING refuses TIME, UUID literal and bare BOOLEAN by name
PARTS = ("date",) + STAMPS + ("tz_ms", "tz_us")
OPS = (
    (op_bare, KINDS), (op_filter, KINDS), (op_filter_rows, KINDS), (op_compare, KINDS), (op_arith, MATH), (op_unary, MATH),
    (op_cast_number, NUMS), (op_cast_double, MATH), (op_cast_text, tuple(k for k in KINDS if k != "u64")),
    (op_choose, MATH + ("bool", "str", "bytes", "uuid", "flba", "date") + TIMES + STAMPS + ZONED), (op_time_part, PARTS), (op_text, ("str",)),
    (op_total, KINDS), (op_group, KINDS), (op_group_value, KINDS), (op_having, HAVES), (op_having_key, HAVES),
    (op_distinct, KINDS), (op_order, KINDS), (op_top_group, KINDS), (op_window, KINDS), (op_window_group, KINDS), (op_rounded_total, ("i32", "str", "dec8")),
)


# ── The run ──

# Switches that change the route and never the answer. Every long case runs once more with two of them.
ROUTES = [("ZPQ_" + k, v) for k, v in (
    ("DENSE", "0"), ("DENSE", "1"), ("DIRECT_HASH_FOLD", "0"), ("DIRECT_HASH_FOLD", "1"), ("ENCODED", "0"), ("PARTAGG", "1"),
    ("DECODE_BATCH_ROWS", "0"), ("DECODE_BATCH_ROWS", "7"), ("DECODE_BATCH_ROWS", "97"), ("TOPN_GATHER", "0"), ("ROWS_RUN", "0"),
    ("GROUP_KEY_FD", "0"), ("ORDERED_PARTS", "0"), ("EXPR_BATCH_ROWS", "0"), ("EXPR_PROGRAM_PLANS", "0"), ("LATE_FETCH", "0"),
    ("INTEGER_RECORDS", "0"), ("INTEGER_RECORDS", "1"), ("BYTE_RECORDS", "0"), ("MSD_RECORDS", "0"), ("SKETCH_TOPK", "1"),
    ("HW_L2_BYTES", "8192"), ("STAGE_REWRITE", "0"))]


def case(ident, path, q, points):
    body = {"id": ident, "input": path, "timeout_s": 60, "axes": points,
            "cli": ["query", "--query", q.z, "-o", "{out}"], "oracle": {"compare": "answer", "sql": q.d}}
    for key, value in (("order", q.order), ("whole", q.whole)):
        if value:
            body["oracle"][key] = value
    if q.bound:
        body["oracle"]["bound"] = {"columns": q.bound, "max_ulps": SUM_ULPS}
    return body


def build(work, rng, rows, queries, nfiles, long):
    import pyarrow.parquet as pq
    cases, about = [], {}
    def add(ident, path, q, points, cause):
        q = q._replace(d=q.d.replace("{path}", twin(path)), whole=q.whole and q.whole.replace("{path}", twin(path)))
        cases.append(case(ident, path, q, points))
        about[ident] = {"cause": cause, "zpq": q.z.replace("{path}", path), "duck": q.d}
    fixed = os.path.join(work, "fixed.parquet")
    for name in (fixed, twin(fixed)):
        pq.write_table(fixed_table(), name)
    for ident, sql, refuse in FIXED:
        add("fix-" + ident, fixed, ask(sql), [{"jobs": 1}], "limit " + ident)
        if refuse:
            del cases[-1]["oracle"]
            cases[-1]["refuse"] = {"error": "exit %d" % refuse[0], "diag": refuse[1], "exit": refuse[0]}
    files = []
    for i in range(nfiles):
        path = os.path.join(work, "f%d.parquet" % i)
        cols = draw_columns(rng, rows)
        how = write_file(cols, path, rng)
        files.append((path, cols))
        about["f%d" % i] = {k: v for k, v in how.items() if k not in ("use_dictionary", "column_encoding")}
    path, cols = files[0]
    first = {k: next(c.name for c in cols if c.kind == k) for k in KINDS}
    for ident, sql, task in KNOWN:
        asked = sql.format(path="{path}", **first)
        add("known-" + ident, fixed if asked == sql else path, ask(asked), [{"jobs": 1}], task)
    pairs = [(op, k) for op, kinds in OPS for k in kinds]
    deal = []
    while len(deal) < queries:
        deal += rng.sample(pairs, len(pairs))
    drawn = 0
    for op, kind in deal:
        if drawn == queries:
            break
        path, cols = files[drawn % nfiles]
        mine = [c for c in cols if c.kind == kind and c.name != "id" and (c.calm or op is not op_arith)]
        q = op(rng.choice(mine), cols, rng)
        if q is None:
            continue
        points = [{"jobs": 1}, {"jobs": 8, "force": dict(rng.sample(ROUTES, 2))}] if long else [{"jobs": rng.choice((1, 4))}]
        add("q%d" % drawn, path, q, points, "%s %s" % (op.__name__[3:], kind))
        drawn += 1
    return cases, about, drawn


def round_trip(args, work):
    """Faults in the types of written files: the values of these queries and the types of their columns, as PyArrow
    reads them. zpq-check compares values, and DuckDB reads a TIME in any unit as one type."""
    import pyarrow as pa, pyarrow.parquet as pq
    ms, us = [0, 3723500, None, 86399999], [1, None, None, 3723500000]
    raw_b = [b"\xffa", b"\"'\\", None, b"\x00z"]
    utf_b = [b"caf\xc3\xa9", b"hi", None, b"ok"]
    u_vals = [b"\x00" * 16, bytes(range(16)), None, b"\xff" * 16]
    f4_vals = [b"\xffa\x00\x01", b"\"'\\x", None, b"abcd"]
    f8_vals = [b"01234567", b"\x80\x81\x82\x83\x84\x85\x86\x87", None, b"abcdefgh"]
    pq.write_table(pa.table({
        "id": range(4), "b": [True, False, True, False], "ms": pa.array(ms, pa.time32("ms")), "us": pa.array(us, pa.time64("us")),
        "ns": pa.array([None if v is None else v * 1000 + 1 for v in us], pa.time64("ns")),
        "day": pa.array([0, 1, None, 3], pa.date32()), "ts": pa.array([0, 1, None, 3], pa.timestamp("ms")),
        "tz": pa.array([0, 1, None, 3], pa.timestamp("ns", "UTC")),
        "y": pa.array(raw_b, pa.binary()), "yu": pa.array(utf_b, pa.binary()),
        "u": pa.array(u_vals, pa.uuid()), "f4": pa.array(f4_vals, pa.binary(4)), "f8": pa.array(f8_vals, pa.binary(8)),
        "s": pa.array(["x", "y", None, "z"], pa.string())}), os.path.join(work, "trip.parquet"))
    wide = [None if v is None else v * 1000 for v in ms]
    want = (
        ("CASE WHEN b THEN ms ELSE us END", pa.time64("us"), [wide[0], us[1], wide[2], us[3]]),
        ("coalesce(us, ms)", pa.time64("us"), [us[0], wide[1], None, us[3]]),
        ("coalesce(ms, ms)", pa.time32("ms"), ms),
        ("coalesce(ns, ns)", pa.time64("ns"), [None if v is None else v * 1000 + 1 for v in us]),
        ("least(ms, us)", pa.time64("us"), [0, wide[1], None, us[3]]),
        ("coalesce(day, day)", pa.date32(), [0, 1, None, 3]),
        ("CASE WHEN id >= 0 THEN ts END", pa.timestamp("ms"), [0, 1, None, 3]),
        ("coalesce(tz, tz)", pa.timestamp("ns", "UTC"), [0, 1, None, 3]),
        ("coalesce(y, y)", pa.binary(), raw_b),
        ("CASE WHEN b THEN y ELSE s END", pa.binary(), [b"\xffa", b"y", None, b"z"]),
        ("least(y, yu)", pa.binary(), [b"caf\xc3\xa9", b"\"'\\", None, b"\x00z"]),
        ("y || '!'", pa.binary(), [b"\xffa!", b"\"'\\!", None, b"\x00z!"]),
        ("upper(yu)", pa.binary(), [b"CAF\xc3\x89", b"HI", None, b"OK"]),
        ("CAST(y AS VARCHAR)", pa.string(), ["\\xFFa", "\\x22\\x27\\x5C", None, "\\x00z"]),
        ("decode(yu)", pa.string(), ["caf\u00e9", "hi", None, "ok"]),
        ("coalesce(u, u)", pa.uuid(), u_vals),
        ("CAST(u AS VARCHAR)", pa.string(), ["00000000-0000-0000-0000-000000000000", "00010203-0405-0607-0809-0a0b0c0d0e0f", None, "ffffffff-ffff-ffff-ffff-ffffffffffff"]),
        ("coalesce(f4, f4)", pa.binary(4), f4_vals),
        ("coalesce(f4, f8)", pa.binary(), f4_vals),
        ("CAST(f4 AS VARCHAR)", pa.string(), ["\\xFFa\\x00\\x01", "\\x22\\x27\\x5Cx", None, "abcd"]),
    )
    out = os.path.join(work, "trip-out.parquet")
    sql = "SELECT %s FROM '%s' ORDER BY id" % (", ".join("%s AS v%d" % (w[0], i) for i, w in enumerate(want)), os.path.join(work, "trip.parquet"))
    p = subprocess.run([args.zpq, "query", "--query", sql, "-o", out], capture_output=True, text=True, errors="replace", timeout=60)
    if p.returncode:
        return ["refused: " + p.stderr.strip()[:300]]
    got, faults = pq.read_table(out), []
    for i, (expr, kind, values) in enumerate(want):
        col = got.column(i)
        if kind == pa.uuid():
            raw = [None if v is None else v.bytes for v in col.to_pylist()]
        elif pa.types.is_binary(kind) or pa.types.is_string(kind) or pa.types.is_fixed_size_binary(kind):
            raw = col.to_pylist()
        else:
            raw = col.cast(pa.int32() if kind.bit_width == 32 else pa.int64()).to_pylist()
        if col.type != kind or raw != values:
            faults.append("%s: %s %s, expected %s %s" % (expr, col.type, raw, kind, values))
    # INTERVAL (written via DuckDB since PyArrow cannot write month_day_nano_interval to Parquet):
    # select/count/IS NULL must round-trip; ordering, grouping, comparison, min/max and expressions must refuse by name.
    iv_in = os.path.join(work, "trip-iv.parquet")
    iv_out = os.path.join(work, "trip-iv-out.parquet")
    rc, _, err = duckdb(args, "COPY (SELECT * FROM (VALUES (1, INTERVAL 256 DAY), (2, INTERVAL 20 DAY), (3, INTERVAL 1 MONTH), (4, NULL)) AS t(id, iv)) TO '%s' (FORMAT PARQUET)" % iv_in)
    if rc != 0:
        faults.append("interval fixture: " + err[:200])
        return faults
    p = subprocess.run([args.zpq, "query", "--query", "SELECT id, iv FROM '%s' ORDER BY id" % iv_in, "-o", iv_out],
                       capture_output=True, text=True, errors="replace", timeout=60)
    if p.returncode != 0:
        faults.append("interval select refused: " + p.stderr.strip()[:200])
    else:
        rc, diff, err = duckdb(args, "SELECT count(*) FROM ((SELECT id, iv FROM '%s') EXCEPT ALL (SELECT id, iv FROM '%s'))" % (iv_out, iv_in))
        if rc != 0 or diff.splitlines()[-1] != "0":
            faults.append("interval round-trip mismatch: %s %s" % (diff, err[:200]))
    for q in ("SELECT id FROM '%s' ORDER BY iv", "SELECT iv, count(*) AS n FROM '%s' GROUP BY iv",
              "SELECT DISTINCT iv FROM '%s'", "SELECT min(iv) AS m FROM '%s'", "SELECT max(iv) AS m FROM '%s'",
              "SELECT id FROM '%s' WHERE iv < iv", "SELECT coalesce(iv, iv) AS v FROM '%s'",
              "SELECT CAST(iv AS VARCHAR) AS v FROM '%s'"):
        pr = subprocess.run([args.zpq, "query", "--query", q % iv_in], capture_output=True, text=True, errors="replace", timeout=60)
        if pr.returncode == 0 or "INTERVAL" not in pr.stderr:
            faults.append("interval should refuse by name (%s): rc=%d stderr=%s" % (q, pr.returncode, pr.stderr.strip()[:160]))
    return faults


def duckdb(args, sql, timeout=60):
    p = subprocess.run([args.duckdb, "-no-init", "-batch", "-csv", "-c", sql], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                       text=True, errors="replace", timeout=timeout, env={"TZ": "UTC", "LC_ALL": "C", "PATH": os.environ["PATH"]})
    return p.returncode, p.stdout.strip(), p.stderr.strip()


def peek(args, info, dest):
    """Up to two rows each side lacks, for the report. zpq-check has already judged the case."""
    p = subprocess.run([args.zpq, "query", "--query", info["zpq"], "-o", dest], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                       text=True, errors="replace", timeout=60)
    if p.returncode:
        return p.stderr.strip()[:300]
    out = []
    for who, a, b in (("zpq only", "FROM '%s'" % dest, info["duck"]), ("DuckDB only", info["duck"], "FROM '%s'" % dest)):
        rc, text, err = duckdb(args, "FROM ((%s) EXCEPT ALL (%s)) ORDER BY ALL LIMIT 2" % (a, b))
        out.append("%s: %s" % (who, (text if rc == 0 else err)[:400].replace("\n", " | ")))
    return "\n".join(out)


def verdict(args, proc_out, cases, about):
    """Split zpq-check's failures. Returns (faults, refusals both share, allowed refusals, known faults now right)."""
    failed = dict(re.findall(r"^FAIL (\S+)  (.*)$", proc_out, re.M))
    faults, shared, allowed = [], [], collections.Counter()
    for ident, reason in failed.items():
        if re.match(r"zpq query: |sql: |sql parse error", reason):
            if duckdb(args, "SELECT count(*) FROM (SELECT DISTINCT * FROM (%s))" % about[ident]["duck"])[0] != 0:
                shared.append(ident)
                continue
            why = next((why for pattern, why in ALLOWED if re.search(pattern, reason)), None)
            if why:
                allowed[why] += 1
                continue
            reason = "refused, and DuckDB answers: " + reason
        if not ident.startswith("known-"):
            faults.append((ident, reason))
    known = [c["id"] for c in cases if c["id"].startswith("known-")]
    mended = [(i, about[i]["cause"]) for i in known if i not in failed or i in shared]
    return faults, [i for i in shared if i not in known], allowed, mended


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--short", action="store_true", help="the landing draw (the default)")
    ap.add_argument("--long", action="store_true")
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--rows", type=int, default=None)
    ap.add_argument("--queries", type=int, default=None)
    ap.add_argument("--files", type=int, default=None)
    ap.add_argument("--case-jobs", type=int, default=4)
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--duckdb", default=os.environ.get("ZPQ_DUCKDB", "duckdb"))
    ap.add_argument("--zpq", default=os.environ.get("ZPQ_BIN", "zpq"))
    ap.add_argument("--check", default=os.environ.get("ZPQ_CHECK", "zpq-check"))
    ap.add_argument("--python", default=sys.executable)
    args = ap.parse_args()
    for name in ("duckdb", "zpq", "check"):
        found = shutil.which(getattr(args, name))
        if not found:
            ap.error("--%s: no program %s" % (name, getattr(args, name)))
        setattr(args, name, os.path.abspath(found))
    seed = args.seed if args.seed is not None else int(time.strftime("%Y%m%d"))
    rows, queries, nfiles = (args.rows or 3000, args.queries or (2000 if args.long else 600), args.files or (12 if args.long else 6))
    work = os.path.abspath(args.workdir or os.path.join("/tmp", "typed-values-%d" % os.getpid()))
    path = os.path.join(work, "about.json")
    if os.path.isdir(work):
        if os.listdir(work) and not os.path.exists(path):
            ap.error("--workdir %s holds something else" % work)
        shutil.rmtree(work)
    judge = os.path.join(work, "judge")
    os.makedirs(judge)
    open(path, "w").close()
    cases, about, drawn = build(work, random.Random(seed), rows, queries, nfiles, args.long)
    # zpq-check shares out whole case files.
    shares = ["%s/cases%d.json" % (work, i) for i in range(2 * args.case_jobs)]
    for i, name in enumerate(shares):
        with open(name, "w") as f:
            json.dump({"cases": cases[i::len(shares)]}, f, indent=1)
    with open(path, "w") as f:
        json.dump(about, f, indent=1)
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    cmd = [args.check, *(x for name in shares for x in ("--cases", name)), "--duckdb", args.duckdb, "--zpq", args.zpq, "--python", args.python,
           "--work", judge, "--no-cache", "--case-jobs", str(args.case_jobs)]
    print("seed %d" % seed)
    print("cases %d (%d drawn, %d limits, %d known faults)" % (len(cases), drawn, len(FIXED), len(KNOWN)))
    print(" ".join(cmd), flush=True)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    started = time.time()
    proc = subprocess.run(cmd, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
    with open(os.path.join(work, "check.log"), "w") as f:
        f.write(proc.stdout)
    count = re.search(r"check: (\d+)/(\d+) checks match", proc.stdout)
    want = sum(len(c["axes"]) for c in cases)
    if not count or int(count.group(2)) != want or proc.returncode not in (0, 1):
        sys.stdout.write(proc.stdout[-4000:])
        print("zpq-check did not judge every case: want %d checks, exit %d" % (want, proc.returncode))
        return 2
    faults, shared, allowed, mended = verdict(args, proc.stdout, cases, about)
    for ident, reason in faults:
        print("WRONG %s [%s]  %s\n%s" % (ident, about[ident]["cause"], reason, about[ident]["zpq"]))
        print(peek(args, about[ident], os.path.join(work, ident + ".parquet")) if ident.startswith("q") else "", flush=True)
    for ident, task in mended:
        print("MENDED %s  it matches DuckDB now: take it out of KNOWN (%s)" % (ident, task))
    trips = round_trip(args, work)
    for fault in trips:
        print("TYPE  " + fault)
    refused = len(shared) + sum(allowed.values())
    answered = drawn - refused - sum(i.startswith("q") for i, _ in faults)
    for why, n in allowed.most_common():
        print("allowed refusal %d  %s" % (n, why))
    print("elapsed %.1fs: %d of %d drawn queries match DuckDB, %d refused by both, %d allowed, %d wrong, %d known faults" % (
        time.time() - started, answered, drawn, len(shared), sum(allowed.values()), len(faults), len(KNOWN) - len(mended)))
    causes = sorted({about[i]["cause"] for i, _ in faults} | {"mended " + i for i, _ in mended} | ({"written types"} if trips else set()))
    # Queries both engines refuse check little. A draw of mostly those is a broken draw.
    if refused > drawn // 5:
        causes.append("too many refusals")
        print("more than a fifth of the draw was refused")
    draw_report.write(work, args.zpq, seed, drawn - refused, causes)
    return 1 if causes else 0


if __name__ == "__main__":
    sys.exit(main())
