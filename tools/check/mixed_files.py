#!/usr/bin/env python3
"""Write mixed Parquet files and one zpq-check case per query.

The pair's row is the widened type of h, or "refuses". A cast in the oracle
SQL is a type zpq writes and DuckDB's union does not. A missing --seed is
today's date. A repro is the work directory plus `zpq-check --only ID`.
"""

import argparse, datetime, decimal, json, os, random, re, resource, shutil, subprocess, sys, time

import draw_report

TYPES = ["i32", "i64", "u32", "u64", "f32", "f64", "dec0", "dec2", "dec4",
         "date", "tsms", "tsus", "tsns", "bool", "str", "bytes"]
SIGNED = ("i16", "i32", "i64")
UNSIGNED = ("u16", "u32", "u64")
INTS = SIGNED + UNSIGNED
DEC = {"dec0": (9, 0), "dec2": (9, 2), "dec4": (18, 4)}
DIGITS = {"i16": 5, "i32": 10, "i64": 19, "u16": 5, "u32": 10, "u64": 20}
# The SQL type DuckDB reads from a single Parquet file of each kind (DuckDB 2.0.1 reads
# Timestamp(milliseconds) as TIMESTAMP, and zpq preserves FLOAT and Timestamp(milliseconds)).
SQL = {"i16": "SMALLINT", "i32": "INTEGER", "i64": "BIGINT", "u16": "USMALLINT",
       "u32": "UINTEGER", "u64": "UBIGINT", "f32": "FLOAT", "f64": "DOUBLE",
       "date": "DATE", "tsms": "TIMESTAMP", "tsus": "TIMESTAMP", "tsns": "TIMESTAMP_NS",
       "bool": "BOOLEAN", "str": "VARCHAR", "bytes": "BLOB",
       **{name: "DECIMAL(%d,%d)" % digits for name, digits in DEC.items()}}
# Integer pairs that answer, and the type they widen to.
OWED = {
    frozenset(("i16", "i32")): "INTEGER", frozenset(("i16", "i64")): "BIGINT",
    frozenset(("i32", "i64")): "BIGINT", frozenset(("i16", "u16")): "BIGINT",
    frozenset(("i16", "u32")): "BIGINT", frozenset(("i32", "u32")): "BIGINT",
    frozenset(("i64", "u32")): "BIGINT", frozenset(("u16", "i32")): "BIGINT",
    frozenset(("u16", "i64")): "BIGINT", frozenset(("u16", "u32")): "UINTEGER",
}
FLOAT_REFUSE = ("i32", "i64", "u32", "u64")  # beside FLOAT. i16 and u16 widen to DOUBLE.
BIGINT_MAX = 9223372036854775807
WIDTH = (("i16", "i32"), ("i32", "i16"), ("u16", "u32"), ("u32", "u16"),
         ("i16", "u16"), ("u16", "i16"))
TEMPORAL = ("date", "tsms", "tsus", "tsns")


def bounds(name):
    """Every end of the type. Nothing is dropped."""
    D = decimal.Decimal
    i64_max = BIGINT_MAX
    if name == "i16":
        return [-32768, -1, 0, 1, 7, 32767]
    if name == "i32":
        return [-2147483648, -1, 0, 1, 7, 2147483647]
    if name == "i64":
        return [-i64_max - 1, -1, 0, 1, 7, 4294967303, i64_max]
    if name == "u16":
        return [0, 1, 7, 32768, 65535]
    if name == "u32":
        return [0, 1, 7, 2147483648, 4294967295]
    if name == "u64":
        return [0, 1, 7, i64_max + 1, 18446744073709551615]
    if name in ("f32", "f64"):
        return [float("nan"), -0.0, 0.0, float("inf"), float("-inf"), -1.0, 1.5]
    if name == "dec0":
        return [D(-999999999), D(-1), D(0), D(1), D(7), D(999999999)]
    if name == "dec2":
        return [D("-9999999.99"), D("-1.00"), D("0.00"), D("1.50"), D("7.00")]
    if name == "dec4":
        return [D("-1.0000"), D("0.0000"), D("1.5000"), D("7.0000")]
    if name == "date":
        return [datetime.date(1969, 12, 31), datetime.date(1970, 1, 1), datetime.date(1970, 1, 2)]
    if name.startswith("ts"):
        return [datetime.datetime(1970, 1, 1), datetime.datetime(1970, 1, 1, 0, 0, 1),
                datetime.datetime(1969, 12, 31, 23, 59, 59)]
    if name == "bool":
        return [False, True]
    if name == "str":
        return ["", "a", "z", "7"]
    if name == "bytes":
        return [b"\x00\x00\x00\x00", b"\x00\x00\x00\x01", b"\xff\xff\xff\xff"]
    raise KeyError(name)


def values_of(spec):
    if "h_values" in spec:
        return list(spec["h_values"])
    return [v for v in bounds(spec["type"]) if v is not None]


def exact_in_double(specs):
    for spec in specs:
        if spec["type"] not in ("i64", "u64"):
            continue
        for v in values_of(spec):
            if isinstance(v, bool) or not isinstance(v, int):
                continue
            if abs(v) > 2**53 or int(float(v)) != v:
                return False
    return True


def fits_bigint(specs):
    for spec in specs:
        if spec["type"] == "u64" and any(v > BIGINT_MAX for v in values_of(spec) if isinstance(v, int)):
            return False
    return True


def dec_parts(t):
    return DEC[t] if t in DEC else (DIGITS[t], 0)


def dec_union(a, b):
    (p1, s1), (p2, s2) = dec_parts(a), dec_parts(b)
    scale = max(s1, s2)
    return "DECIMAL(%d,%d)" % (max(p1 - s1, p2 - s2) + scale, scale)


def decimal_hold(types):
    """One DECIMAL for every integer and DECIMAL in the set. A pair's union can be tighter."""
    parts = [dec_parts(t) for t in dict.fromkeys(types) if t != "null"]
    scale = max(s for _, s in parts)
    return "DECIMAL(%d,%d)" % (max(p - s for p, s in parts) + scale, scale)


def pair_type(a, b, specs):
    """The widened type of h, or 'refuses'. One row of the table."""
    if a == "null" or b == "null":
        other = b if a == "null" else a
        return SQL[other] if other != "null" else "INTEGER"
    if a == b:
        return SQL[a]
    pair = frozenset((a, b))
    if "bool" in pair and pair & set(INTS):
        return "refuses"
    if "f32" in pair and pair & set(FLOAT_REFUSE):
        return "refuses"
    if "f32" in pair and pair & {"i16", "u16"}:
        return "DOUBLE"
    if pair & {"f32", "f64"} and pair & set(DEC):
        return "refuses"
    if pair <= {"f32", "f64"}:
        return "DOUBLE"
    if "f64" in pair and pair & set(INTS):
        return "DOUBLE" if exact_in_double(specs) else "refuses"
    if "u64" in pair and pair & set(SIGNED):
        return "BIGINT" if fits_bigint(specs) else "refuses"
    if "u64" in pair and pair & {"u16", "u32"}:
        return "BIGINT" if fits_bigint(specs) else "UBIGINT"
    if pair <= set(DEC) or (pair & set(DEC) and pair & set(INTS)):
        return dec_union(a, b)
    if pair in OWED:
        return OWED[pair]
    if pair == frozenset(("str", "bytes")):
        return "BLOB"
    return "refuses"


def set_holds(uniq):
    """Whether a DECIMAL or DOUBLE in `uniq` settles the whole numeric set."""
    held = any(t in DEC for t in uniq) and all(t in INTS or t in DEC or t == "null" for t in uniq)
    floated = "f64" in uniq and all(t in INTS or t in ("f32", "f64", "null") for t in uniq)
    return held, floated


def set_type(types, specs):
    uniq = list(dict.fromkeys(types))
    if len(uniq) == 1:
        return SQL[uniq[0]]
    # One pair that refuses refuses the set, whatever the other pairs widen to.
    # A DECIMAL holds two integer types that refuse each other, such as UINT64 beside INTEGER.
    # Pairs of two integer types do not count when every file is an integer or a DECIMAL (or NULL).
    # INTEGER, DECIMAL and DOUBLE still refuse: the DOUBLE pair is not two integers.
    # A DOUBLE holds integers and FLOAT together when every file is an integer, a float, or NULL.
    # Pairs of two integer types or an integer beside FLOAT do not count there; pairs with DOUBLE
    # still decide, deferring 64-bit exactness checks to decode.
    # FLOAT or DOUBLE beside a DECIMAL still refuses: the set is not only integers and floats.
    held, floated = set_holds(uniq)
    pairs = []
    for i, a in enumerate(uniq):
        for b in uniq[i + 1:]:
            if (held or floated) and a in INTS and b in INTS:
                continue
            if floated and "f32" in (a, b) and (a in INTS or b in INTS):
                continue
            pairs.append(pair_type(a, b, specs))
    if "refuses" in pairs:
        return "refuses"
    # The integers disagree with each other, and each DECIMAL pair can name a different width.
    # zpq writes the one DECIMAL that holds every file.
    if held:
        return decimal_hold(uniq)
    return pairs[0] if len(set(pairs)) == 1 else None


def arrow_type(name):
    import pyarrow as pa
    return {"i16": pa.int16(), "i32": pa.int32(), "i64": pa.int64(),
            "u16": pa.uint16(), "u32": pa.uint32(), "u64": pa.uint64(),
            "f32": pa.float32(), "f64": pa.float64(),
            "dec0": pa.decimal128(9, 0), "dec2": pa.decimal128(9, 2), "dec4": pa.decimal128(18, 4),
            "date": pa.date32(), "tsms": pa.timestamp("ms"), "tsus": pa.timestamp("us"),
            "tsns": pa.timestamp("ns"), "bool": pa.bool_(), "str": pa.string(),
            "bytes": pa.binary(4), "null": pa.null()}[name]


def write_files(directory, specs):
    """One file per spec. Every boundary value, and NULL when the file is nullable."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    os.makedirs(directory, exist_ok=True)
    k = 0
    for i, spec in enumerate(specs):
        vals = values_of(spec)
        if spec.get("nullable"):
            vals = vals + [None]
        rows_h, rows_k, rows_v = [], [], []
        for j, h in enumerate(vals):
            rows_h.append(h)
            rows_k.append(k + j)
            rows_v.append(None if h is None else j % 5)
        k += len(vals)
        path = os.path.join(directory, "f%d.parquet" % i)
        h_type = arrow_type(spec["type"])
        required = bool(spec.get("required"))
        schema = pa.schema([
            pa.field("h", h_type, nullable=not required),
            pa.field("k", pa.int64(), nullable=not required),
            pa.field("v", pa.int64(), nullable=not required),
        ])
        table = pa.table({"h": pa.array(rows_h, type=h_type),
                          "k": pa.array(rows_k, type=pa.int64()),
                          "v": pa.array(rows_v, type=pa.int64())}, schema=schema)
        pq.write_table(table, path, compression="SNAPPY")
    sample = [v for v in values_of(specs[0]) if v is not None][:2]
    dim_type = arrow_type(specs[0]["type"])
    if not sample:
        sample, dim_type = [None], pa.null()
    dim = os.path.join(directory, "dim", "dim.parquet")
    os.makedirs(os.path.dirname(dim), exist_ok=True)
    pq.write_table(pa.table({"h": pa.array(sample, type=dim_type),
                             "k": pa.array(list(range(len(sample))), type=pa.int64())}),
                   dim, compression="SNAPPY")
    return dim


# UINT64, INTEGER and DECIMAL(9,2), in every file order. A DECIMAL holds both integers, so the
# column is DECIMAL(22,2) whichever file is first. sum of that column is DECIMAL(38,2).
HOLD_ORDERS = (
    ("u64", "i32", "dec2"), ("u64", "dec2", "i32"),
    ("i32", "u64", "dec2"), ("i32", "dec2", "u64"),
    ("dec2", "u64", "i32"), ("dec2", "i32", "u64"),
)
HOLD_VALUES = {
    "u64": [18446744073709551615, 9223372036854775808, 7, None],
    "i32": [-5, 7, -2147483648],
    "dec2": [decimal.Decimal("1.25"), decimal.Decimal("-5.00"),
             decimal.Decimal("7.00"), decimal.Decimal("-9999999.99")],
}
HOLD_SUM = "DECIMAL(38,2)"  # 27670116108406843787.26
# INTEGER, FLOAT and DOUBLE. FLOAT refuses the integer; the DOUBLE holds it, so h is DOUBLE.
FLOAT_ORDERS = (
    ("i32", "f32", "f64"), ("i32", "f64", "f32"),
    ("f32", "i32", "f64"), ("f32", "f64", "i32"),
    ("f64", "i32", "f32"), ("f64", "f32", "i32"),
)
FLOAT_VALUES = {
    "i32": [-2147483648, 7, 2147483647],
    "f32": [-1.5, 0.0, 7.0],
    "f64": [-1.5, 7.0, 2147483647.0],
}


def hold_queries():
    """The shapes run for every hold order: grouping, order, distinct, min, max, count, sum, two filters."""
    g = "{path}"
    return [
        ("group", "SELECT h, count(*) AS c FROM '%s' GROUP BY h" % g, True, None),
        ("order", "SELECT h FROM '%s' ORDER BY h" % g, True, [{"column": "h"}]),
        ("distinct", "SELECT count(DISTINCT h) AS n FROM '%s'" % g, False, None),
        ("min", "SELECT min(h) AS n FROM '%s'" % g, True, None),
        ("max", "SELECT max(h) AS n FROM '%s'" % g, True, None),
        ("count", "SELECT count(h) AS n FROM '%s'" % g, False, None),
        ("sum", "SELECT sum(h) AS s FROM '%s'" % g, False, None),
        ("notnull", "SELECT count(*) AS n FROM '%s' WHERE h IS NOT NULL" % g, False, None),
        ("seven", "SELECT count(*) AS n FROM '%s' WHERE h = 7" % g, False, None),
    ]


def queries():
    """name, SQL, whether the output column is h, order keys."""
    g = "{path}"
    body = [
        ("group1", "SELECT h, count(*) AS c FROM '%s' GROUP BY h" % g, True, None),
        ("group2", "SELECT h, k, count(*) AS c FROM '%s' GROUP BY h, k" % g, True, None),
        ("distinct", "SELECT count(DISTINCT h) AS n FROM '%s'" % g, False, None),
        ("sum", "SELECT sum(v) AS s FROM '%s'" % g, False, None),
        ("min", "SELECT min(h) AS n FROM '%s'" % g, True, None),
        ("max", "SELECT max(h) AS n FROM '%s'" % g, True, None),
        ("avg", "SELECT avg(v) AS a FROM '%s'" % g, False, None),
        ("filter", "SELECT count(*) AS n FROM '%s' WHERE h IS NOT NULL" % g, False, None),
        ("order", "SELECT h, k FROM '%s' ORDER BY k LIMIT 4" % g, True, [{"column": "k"}]),
        ("order_h", "SELECT h FROM '%s' ORDER BY h LIMIT 4" % g, True, [{"column": "h"}]),
        ("star", "SELECT * FROM '%s'" % g, True, None),
        ("join", "SELECT count(*) AS n FROM '%s' t JOIN '{dim}' d ON t.h = d.h" % g, False, None),
    ]
    wrapped = [("sub_" + name, "SELECT * FROM (%s) s" % sql, outputs_h, None)
               for name, sql, outputs_h, _ in body]
    return body + wrapped


def oracle_sql(sql, typ, outputs_h):
    out = sql.replace("'{path}'", "read_parquet('{path}', union_by_name=true)")
    # zpq's SUM of integers is BIGINT. DuckDB's is HUGEINT.
    out = out.replace("sum(v)", "CAST(sum(v) AS BIGINT)")
    if not outputs_h or not typ or typ == "refuses":
        return out
    out = out.replace("min(h)", "CAST(min(h) AS %s)" % typ)
    out = out.replace("max(h)", "CAST(max(h) AS %s)" % typ)
    out = out.replace("SELECT h,", "SELECT CAST(h AS %s) AS h," % typ)
    out = out.replace("SELECT h FROM", "SELECT CAST(h AS %s) AS h FROM" % typ)
    out = out.replace("SELECT * FROM read_parquet",
                      "SELECT CAST(h AS %s) AS h, k, v FROM read_parquet" % typ)
    return out


def reads_values(name):
    """count, IS NULL, and aggregates of v answer for every pair. h = a literal reads h."""
    return name not in ("filter", "sub_filter", "sum", "avg", "sub_sum", "sub_avg")


def where_literal(types):
    """A literal for h when every file is numeric, so h is read only in WHERE."""
    nums = set(INTS) | set(DEC) | {"f32", "f64"}
    if any(t not in nums and t != "null" for t in types):
        return None
    if not any(t in nums for t in types):
        return None
    return "0.1" if any(t in ("f32", "f64") for t in types) else "0"


# A CLI refusal is "exit 1" or "exit 2" unless the message ends in "(Name)". Schema mismatch does not.
def error_name(types, specs):
    """IntegerNotDouble, IntegerNotBigint, or a schema mismatch the CLI prints without its name."""
    uniq = list(dict.fromkeys(types))
    held, floated = set_holds(uniq)
    unfit = "schema"
    for i, a in enumerate(uniq):
        for b in uniq[i + 1:]:
            if a == b or "null" in (a, b):
                continue
            if (held or floated) and a in INTS and b in INTS:
                continue
            if floated and "f32" in (a, b) and (a in INTS or b in INTS):
                continue
            if pair_type(a, b, specs) != "refuses":
                continue
            pair = frozenset((a, b))
            if "f64" in pair and pair & set(INTS) and not exact_in_double(specs):
                unfit = "double"
            elif "u64" in pair and pair & set(SIGNED):
                unfit = "bigint"
            else:
                return "schema"
    return unfit


def join_refusal(types, specs):
    """The join's refusal, or None when the keys compare."""
    # The files settle on one type for h first, as for every query that reads it.
    if set_type(types, specs) == "refuses":
        return error_name(types, specs)
    # d.h has the type of the first file, and t.h can hold that. If that file has only NULLs, d.h has the null type.
    if all(v is None for v in values_of(specs[0])):
        return "types"
    return None


def limit_reads_unfit(specs, kind):
    """ORDER BY k LIMIT 4 reads the files up to the fourth row, each of them whole: they have one row group."""
    rows = 0
    for spec in specs:
        values = [v for v in values_of(spec) if v is not None]
        if kind == "double" and spec["type"] in ("i64", "u64") and any(int(float(v)) != v for v in values):
            return True
        if kind == "bigint" and spec["type"] == "u64" and any(v > BIGINT_MAX for v in values):
            return True
        rows += len(values_of(spec)) + bool(spec.get("nullable"))
        if rows >= 4:
            return False
    return False


def refusal(kind):
    if kind == "double":
        return {"error": "IntegerNotDouble", "diag": "cannot hold", "exit": 1}
    if kind == "bigint":
        return {"error": "IntegerNotBigint", "diag": "past the BIGINT maximum", "exit": 1}
    if kind == "types":
        return {"error": "exit 2", "diag": "the join compares h with a key of another SQL type", "exit": 2}
    return {"error": "exit 1", "diag": "schema mismatch across inputs", "also": "column `h` is", "exit": 1}


def count_oracle(glob, nfiles, wrapped):
    """IS NOT NULL does not unify h. Count each file, then add the counts."""
    directory = os.path.dirname(glob)
    parts = []
    for i in range(nfiles):
        path = os.path.join(directory, "f%d.parquet" % i).replace("'", "''")
        parts.append("SELECT count(*) AS n FROM read_parquet('%s') WHERE h IS NOT NULL" % path)
    body = "SELECT CAST(coalesce(sum(n), 0) AS BIGINT) AS n FROM (%s)" % " UNION ALL ".join(parts)
    return "SELECT * FROM (%s) s" % body if wrapped else body


def case_for(ident, glob, sql, outputs_h, order, typ, name, types, specs):
    kind = None
    if name in ("join", "sub_join"):
        kind = join_refusal(types, specs)
    elif reads_values(name) and typ == "refuses":
        kind = error_name(types, specs)
        if kind in ("double", "bigint") and name in ("order", "sub_order") and not limit_reads_unfit(specs, kind):
            kind, typ = None, kind.upper()
    if kind:
        body = {"id": ident, "input": glob, "timeout_s": 60,
                "cli": ["query", "--query", sql, "-o", "{out}"], "refuse": refusal(kind)}
        return body
    if name in ("filter", "sub_filter"):
        sql_oracle = count_oracle(glob, len(specs), name.startswith("sub_"))
    else:
        sql_oracle = oracle_sql(sql, typ, outputs_h and reads_values(name))
    body = {"id": ident, "input": glob, "timeout_s": 60,
            "cli": ["query", "--query", sql, "-o", "{out}"],
            "oracle": {"compare": "answer", "sql": sql_oracle}}
    if order:
        body["oracle"]["order"] = order
    return body


def add_hold(cases, directory, specs, label, sum_type):
    """One pinned file order. The column's type comes from the set; the sum is cast to sum_type."""
    write_files(directory, specs)
    glob = os.path.join(directory, "*.parquet")
    types = [s["type"] for s in specs]
    typ = set_type(types, specs)
    for name, sql, outputs_h, order in hold_queries():
        body = case_for("%s-%s" % (label, name), glob, sql, outputs_h, order, typ, name, types, specs)
        if name == "sum":
            body["oracle"]["sql"] = body["oracle"]["sql"].replace("sum(h)", "CAST(sum(h) AS %s)" % sum_type)
        cases.append(body)


def short_names(types, rng):
    """One shape from the whole list. A timestamp pair also takes min and max."""
    pool = [q[0] for q in queries()]
    names = set(rng.sample(pool, 1))
    if len(types) >= 2 and all(t in TEMPORAL for t in types):
        names.update(("min", "max"))
    return names


def add_set(cases, directory, specs, label, names):
    dim = write_files(directory, specs)
    glob = os.path.join(directory, "*.parquet")
    typ = set_type([s["type"] for s in specs], specs)
    catalog = list(queries())
    if "nnull" in names:
        catalog.append(("nnull", "SELECT count(*) AS n FROM '{path}' WHERE h IS NULL", False, None))
    lit = where_literal([s["type"] for s in specs])
    if lit and "where" in names:
        catalog.append(("where", "SELECT count(*) AS n FROM '{path}' WHERE h = %s" % lit, False, None))
    for name, sql, outputs_h, order in catalog:
        if name not in names:
            continue
        sql = sql.replace("{dim}", dim.replace("'", "''"))
        cases.append(case_for("%s-%s" % (label, name), glob, sql, outputs_h, order, typ, name,
                              [s["type"] for s in specs], specs))


def spec(type_name, values=None, nullable=False, required=False):
    s = {"type": type_name, "nullable": nullable, "required": required}
    if values is not None:
        s["h_values"] = values
    return s


def add_left_decimal_fill(cases, directory):
    """Mixed DECIMAL scales on a LEFT JOIN key source: matched NULL and unmatched row must agree."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    D = decimal.Decimal
    os.makedirs(directory, exist_ok=True)
    a_path = os.path.join(directory, "a.parquet")
    decmap_path = os.path.join(directory, "decmap.parquet")
    pq.write_table(pa.table({
        "id": pa.array([1, 2, 3, 4, 5, 6], type=pa.int32()),
        "k": pa.array([1, 2, 3, None, 1, 4], type=pa.int32()),
    }), a_path, compression="SNAPPY")
    pq.write_table(pa.table({
        "id": pa.array([21, 22, 23, 24, 25, 26, 99], type=pa.int32()),
        "dx": pa.array([D("0.00"), D("1.00"), D("2.00"), D("3.00"), None, D("4.00"), D("0.20")], type=pa.decimal128(12, 2)),
    }), decmap_path, compression="SNAPPY")

    d1_tbl = pa.table({
        "id": pa.array([11, 12], type=pa.int32()),
        "k": pa.array([1, 1], type=pa.int32()),
        "dx": pa.array([D("1.0"), None], type=pa.decimal128(10, 1)),
    })
    d2_tbl = pa.table({
        "id": pa.array([13, 14, 15, 16, 17], type=pa.int32()),
        "k": pa.array([2, None, 5, 4, 4], type=pa.int32()),
        "dx": pa.array([D("0.00"), D("1.00"), D("10.00"), D("2.00"), D("1.00")], type=pa.decimal128(11, 2)),
    })

    for order_name, first_tbl, second_tbl in (("dex", d1_tbl, d2_tbl), ("dexrev", d2_tbl, d1_tbl)):
        subdir = os.path.join(directory, order_name)
        os.makedirs(subdir, exist_ok=True)
        pq.write_table(first_tbl, os.path.join(subdir, "d1.parquet"), compression="SNAPPY")
        pq.write_table(second_tbl, os.path.join(subdir, "d2.parquet"), compression="SNAPPY")
        glob = os.path.join(subdir, "*.parquet")
        g_esc = glob.replace("'", "''")
        a_esc = a_path.replace("'", "''")
        m_esc = decmap_path.replace("'", "''")
        rows_sql = (
            "SELECT a.id AS i, b.id AS j, c.id AS h "
            "FROM '%s' a LEFT JOIN '%s' b ON a.k = b.k "
            "LEFT JOIN '%s' c ON coalesce(b.dx, 2) = c.dx "
            "ORDER BY i, j, h" % (a_esc, g_esc, m_esc)
        )
        rows_oracle = (
            "SELECT a.id AS i, b.id AS j, c.id AS h "
            "FROM '%s' a LEFT JOIN read_parquet('%s', union_by_name=true) b ON a.k = b.k "
            "LEFT JOIN '%s' c ON coalesce(b.dx, 2) = c.dx "
            "ORDER BY i, j, h" % (a_esc, g_esc, m_esc)
        )
        cases.append({
            "id": "left-dec-fill-%s-rows" % order_name,
            "input": glob,
            "timeout_s": 60,
            "cli": ["query", "--query", rows_sql, "-o", "{out}"],
            "oracle": {"compare": "answer", "sql": rows_oracle,
                       "order": [{"column": "i"}, {"column": "j"}, {"column": "h"}]},
        })
        fold_sql = (
            "SELECT sum(c.id) AS s "
            "FROM '%s' a LEFT JOIN '%s' b ON a.k = b.k "
            "LEFT JOIN '%s' c ON coalesce(b.dx, 2) = c.dx" % (a_esc, g_esc, m_esc)
        )
        fold_oracle = (
            "SELECT CAST(sum(c.id) AS BIGINT) AS s "
            "FROM '%s' a LEFT JOIN read_parquet('%s', union_by_name=true) b ON a.k = b.k "
            "LEFT JOIN '%s' c ON coalesce(b.dx, 2) = c.dx" % (a_esc, g_esc, m_esc)
        )
        cases.append({
            "id": "left-dec-fill-%s-fold" % order_name,
            "input": glob,
            "timeout_s": 60,
            "cli": ["query", "--query", fold_sql, "-o", "{out}"],
            "oracle": {"compare": "answer", "sql": fold_oracle},
        })


def build(work, mode, seed):
    all_names = {q[0] for q in queries()}
    shape_rng = random.Random(seed)
    cases = []
    n = 0
    def emit(specs, label, pin=()):
        nonlocal n
        types = [s["type"] for s in specs]
        names = all_names if mode == "long" else short_names(types, shape_rng)
        if where_literal(types):
            pin = tuple(pin) + ("where",)
        add_set(cases, os.path.join(work, "files", "%04d-%s" % (n, label)), specs, label, names | set(pin))
        n += 1
    for order in HOLD_ORDERS:
        specs = [spec(t, values=HOLD_VALUES[t]) for t in order]
        label = "hold-%s" % "-".join(order)
        add_hold(cases, os.path.join(work, "files", "%04d-%s" % (n, label)), specs, label, HOLD_SUM)
        n += 1
    for order in FLOAT_ORDERS:
        specs = [spec(t, values=FLOAT_VALUES[t]) for t in order]
        label = "float-%s" % "-".join(order)
        add_hold(cases, os.path.join(work, "files", "%04d-%s" % (n, label)), specs, label, "DOUBLE")
        n += 1
    for a in TYPES:
        for b in TYPES:
            if a == b:
                continue
            emit([spec(a), spec(b, nullable=True)], "%s-%s" % (a, b))
    for a, b in WIDTH:
        emit([spec(a), spec(b, nullable=True)], "%s-%s" % (a, b))
    signed_vals, fit_vals, over_vals = [-1, 0, 1, 7], [0, 1, 7, 2**62], [0, 1, 2**63, 2**64 - 1]
    for signed in SIGNED:
        for order in ((signed, "u64"), ("u64", signed)):
            for kind, wide in (("fit", fit_vals), ("over", over_vals)):
                specs = [spec(t, wide if t == "u64" else signed_vals) for t in order]
                emit(specs, "ubigint-%s-%s-%s" % (order[0], order[1], kind))
    float_vals, exact_vals, inexact_vals = [0.0, 1.0, 7.0], [0, 1, 7, 2**53], [0, 1, 2**53 + 1]
    for wide in ("i64", "u64"):
        for order in ((wide, "f64"), ("f64", wide)):
            for kind, vals in (("exact", exact_vals), ("inexact", inexact_vals)):
                specs = [spec(t, vals if t == wide else float_vals) for t in order]
                emit(specs, "double-%s-%s-%s" % (order[0], order[1], kind))
    for order in (("f32", "f64"), ("f64", "f32")):
        emit([spec(t, values=[0.1]) for t in order], "tenths-%s-%s" % order, ("where",))
    null_pins = ("min", "group1", "star", "nnull")
    for side in ("first", "second"):
        specs = [spec("null", values=[None, None, None]), spec("i32")]
        if side == "second":
            specs.reverse()
        emit(specs, "null-%s" % side, null_pins)
    req, opt = spec("i32", values=[1, 7], required=True), spec("i32", values=[None, None], nullable=True)
    pins = ("group1", "star", "order_h", "nnull")
    emit([req, opt], "req-opt", pins)
    emit([opt, req], "opt-req", pins)
    if mode == "long":
        rng = random.Random(seed)
        for i in range(30):
            k = rng.choice((2, 2, 3, 4))
            chosen = [rng.choice(TYPES) for _ in range(k)]
            emit([spec(t, nullable=(j == k - 1)) for j, t in enumerate(chosen)], "rand%d" % i)
    add_left_decimal_fill(cases, os.path.join(work, "files", "left-dec-fill"))
    return cases


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--short", action="store_true")
    ap.add_argument("--long", action="store_true")
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--queries", type=int, default=None, help="judge this many of the cases, picked by the seed")
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--duckdb", default=os.environ.get("ZPQ_DUCKDB", "duckdb"))
    ap.add_argument("--zpq", default=os.environ.get("ZPQ_BIN", "zpq"))
    ap.add_argument("--check", default=os.environ.get("ZPQ_CHECK", "zpq-check"))
    ap.add_argument("--python", default=sys.executable)
    args = ap.parse_args()
    if args.workdir:
        args.workdir = os.path.abspath(args.workdir)
    for name in ("duckdb", "zpq", "check"):  # zpq-check takes paths; a bare name is looked up on PATH
        found = shutil.which(getattr(args, name))
        if not found:
            ap.error("--%s: no program %s" % (name, getattr(args, name)))
        setattr(args, name, os.path.abspath(found))
    mode = "long" if args.long else "short"
    seed = args.seed if args.seed is not None else int(time.strftime("%Y%m%d"))
    work = args.workdir or os.path.join("/tmp", "mixed-files-%d" % os.getpid())
    if os.path.isdir(work):
        if os.listdir(work) and not os.path.exists(os.path.join(work, "mixedfiles.json")):
            ap.error("--workdir %s holds something else" % work)
        shutil.rmtree(work)
    os.makedirs(work)
    path = os.path.join(work, "mixedfiles.json")
    open(path, "w").close()
    cases = build(work, mode, seed)
    if args.queries is not None and args.queries < len(cases):
        cases = random.Random(seed).sample(cases, args.queries)
    with open(path, "w") as f:
        json.dump({"jobs": [1, 16], "cases": cases}, f)
        f.write("\n")
    judge = os.path.join(work, "judge")
    os.makedirs(judge)
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    cmd = [args.check, "--cases", path, "--duckdb", args.duckdb, "--zpq", args.zpq,
           "--python", args.python, "--work", judge, "--no-cache"]
    print("seed %d" % seed)
    print("cases %d" % len(cases))
    print(" ".join(cmd))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    started = time.time()
    proc = subprocess.run(cmd, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    elapsed = time.time() - started
    sys.stdout.write(proc.stdout)
    # The nightly keeps one draw for each cause: the query's shape and why it failed.
    causes = sorted({"%s: %s" % (ident.rsplit("-", 1)[-1], re.sub(r"\d+", "N", why)[:80])
                     for ident, why in re.findall(r"^FAIL (\S+)  (.*)$", proc.stdout, re.M)})
    match = re.search(r"check: (\d+)/(\d+) checks match", proc.stdout)
    judged = int(match.group(2)) if match else None
    expect = len(cases) * 2
    draw_report.write(work, args.zpq, seed, (judged or 0) // 2, causes)
    print("elapsed %.2fs" % elapsed)
    print("judged %s checks, wrote %d cases (%d checks at -j1 and -j16)" % (judged, len(cases), expect))
    if judged != expect:
        print("zpq-check did not judge every case")
        return 2
    return proc.returncode


if __name__ == "__main__":
    sys.exit(main() or 0)
