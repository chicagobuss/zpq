#!/usr/bin/env python3
"""Rebuild the 14 Parquet fixtures `fuzz_r.py` queries, deterministically.

Every value comes from a fixed seed or a fixed pattern, so a rerun writes the same tables. Needs PyArrow.

    python3 tools/check/fuzz_r_fixtures.py --out DIR
"""

import argparse
import datetime
import decimal
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq


def make_main_schema():
    return pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("k_nn", pa.int64(), nullable=False),
        pa.field("k_opt", pa.int64(), nullable=True),
        pa.field("k_opt_nonull", pa.int64(), nullable=True),
        pa.field("i32_nn", pa.int32(), nullable=False),
        pa.field("i32_opt", pa.int32(), nullable=True),
        pa.field("u32_nn", pa.uint32(), nullable=False),
        pa.field("v_small", pa.int64(), nullable=False),
        pa.field("v_opt", pa.int64(), nullable=True),
        pa.field("v_huge", pa.int64(), nullable=False),
        pa.field("v_extreme", pa.int64(), nullable=False),
        pa.field("dec_nn", pa.decimal128(10, 2), nullable=False),
        pa.field("dec_opt", pa.decimal128(18, 4), nullable=True),
        pa.field("f64_nn", pa.float64(), nullable=False),
        pa.field("f64_opt", pa.float64(), nullable=True),
        pa.field("f32_opt", pa.float32(), nullable=True),
        pa.field("s_nn", pa.string(), nullable=False),
        pa.field("s_opt", pa.string(), nullable=True),
        pa.field("s_nul", pa.string(), nullable=False),
        pa.field("dt_nn", pa.date32(), nullable=False),
        pa.field("dt_opt", pa.date32(), nullable=True),
        pa.field("ts_nn", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ts_opt", pa.timestamp("ms"), nullable=True),
        pa.field("b_nn", pa.bool_(), nullable=False),
        pa.field("b_opt", pa.bool_(), nullable=True),
        pa.field("kind", pa.string(), nullable=True),
        pa.field("zero_denom", pa.int64(), nullable=False),
    ])


def make_main_rows(n, seed, id_offset=0, heavy_ties=False):
    rng = random.Random(seed)
    prefix = "shared_prefix_" + ("abcdefghij" * 6) + "_"
    s_pool = [
        "",
        "a",
        "b",
        "A",
        "it's",
        'a"b',
        "line1\nline2",
        prefix + "001",
        prefix + "002",
        prefix + "003",
        prefix + "004",
        prefix + "010",
    ]
    s_nul_pool = [
        "ok_0",
        "ok_1",
        "has\x00nul_a",
        "has\x00nul_b",
        "",
        prefix + "nul",
    ]
    f_specials = [0.0, -0.0, float("nan"), 1.5, -1.5, 2.25, -0.25, 10.0]
    base_dt = datetime.date(2024, 1, 1)
    base_ts = datetime.datetime(2024, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc)
    base_ts_naive = datetime.datetime(2024, 1, 1, 0, 0, 0)

    cols = {f.name: [] for f in make_main_schema()}
    for i in range(n):
        cols["id"].append(id_offset + i)
        if heavy_ties:
            k = [-2, 0, 1][i % 3]
        else:
            k = rng.choice([-3, -1, 0, 1, 2, 3, 4, 5])
        cols["k_nn"].append(k)
        cols["k_opt"].append(None if i % 5 == 0 else k)
        cols["k_opt_nonull"].append(k)
        cols["i32_nn"].append(rng.choice([-50, -1, 0, 1, 2, 7, 50]))
        cols["i32_opt"].append(None if i % 4 == 0 else rng.randint(-20, 20))
        cols["u32_nn"].append(rng.choice([0, 1, 2, 10, 100, 4294967295]))
        cols["v_small"].append(rng.randint(-100, 100))
        cols["v_opt"].append(None if i % 6 == 0 else rng.randint(-50, 50))
        cols["v_huge"].append(rng.choice([0, (1 << 53), (1 << 53) + 1, 10**17, 9 * 10**17, -9 * 10**17]))
        if i == 0:
            cols["v_extreme"].append(-(1 << 63))
        elif i == 1:
            cols["v_extreme"].append((1 << 63) - 1)
        elif i == 2:
            cols["v_extreme"].append(0)
        else:
            cols["v_extreme"].append(rng.choice([-(1 << 63), -1, 0, 1, (1 << 63) - 1]))
        cols["dec_nn"].append(decimal.Decimal(f"{rng.randint(-5000, 5000) / 100:.2f}"))
        cols["dec_opt"].append(
            None if i % 5 == 1 else decimal.Decimal(f"{rng.randint(-10000, 10000) / 10000:.4f}")
        )
        cols["f64_nn"].append(f_specials[i % len(f_specials)])
        cols["f64_opt"].append(None if i % 7 == 0 else f_specials[(i + 2) % len(f_specials)])
        cols["f32_opt"].append(None if i % 7 == 1 else float(f_specials[(i + 1) % len(f_specials)]))
        sv = s_pool[i % (3 if heavy_ties else len(s_pool))]
        cols["s_nn"].append(sv)
        cols["s_opt"].append(None if i % 5 == 2 else sv)
        cols["s_nul"].append(s_nul_pool[i % len(s_nul_pool)])
        d = base_dt + datetime.timedelta(days=rng.randint(0, 30))
        cols["dt_nn"].append(d)
        cols["dt_opt"].append(None if i % 5 == 3 else d)
        cols["ts_nn"].append(base_ts + datetime.timedelta(seconds=rng.randint(0, 3600)))
        cols["ts_opt"].append(None if i % 5 == 4 else base_ts_naive + datetime.timedelta(seconds=rng.randint(0, 3600)))
        cols["b_nn"].append(bool(i % 2))
        cols["b_opt"].append(None if i % 3 == 0 else bool(i % 2))
        cols["kind"].append(None if i % 8 == 0 else rng.choice(["A", "B", "C", ""]))
        cols["zero_denom"].append(0 if i % 4 == 0 else 1)

    schema = make_main_schema()
    arrays = [pa.array(cols[f.name], type=f.type) for f in schema]
    return pa.Table.from_arrays(arrays, schema=schema)


def write_rg_table(table, path, rg_size, use_dictionary=True, write_statistics=True):
    pq.write_table(
        table,
        path,
        row_group_size=rg_size,
        use_dictionary=use_dictionary,
        write_statistics=write_statistics,
    )


def make_widen_table(n, seed):
    rng = random.Random(seed)
    prefix = "shared_prefix_" + ("abcdefghij" * 6) + "_"
    schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("k_nn", pa.int32(), nullable=True),  # int32 OPTIONAL, no nulls
        pa.field("k_opt", pa.int32(), nullable=True),
        pa.field("k_opt_nonull", pa.int64(), nullable=False),
        pa.field("i32_nn", pa.int64(), nullable=False),
        pa.field("v_small", pa.int32(), nullable=False),
        pa.field("v_opt", pa.int32(), nullable=True),
        pa.field("dec_nn", pa.decimal128(10, 2), nullable=True),
        pa.field("f64_nn", pa.int64(), nullable=False),  # int64 to widen with float64!
        pa.field("s_nn", pa.string(), nullable=True),  # OPTIONAL, no nulls
        pa.field("kind", pa.string(), nullable=False),
        pa.field("zero_denom", pa.int64(), nullable=False),
    ])
    cols = {f.name: [] for f in schema}
    for i in range(n):
        k = rng.choice([-2, -1, 0, 1, 2, 3])
        cols["id"].append(1000 + i)
        cols["k_nn"].append(k)
        cols["k_opt"].append(None if i % 4 == 0 else k)
        cols["k_opt_nonull"].append(k)
        cols["i32_nn"].append(rng.randint(-40, 40))
        cols["v_small"].append(rng.randint(-50, 50))
        cols["v_opt"].append(None if i % 5 == 0 else rng.randint(-30, 30))
        cols["dec_nn"].append(None if i % 6 == 0 else decimal.Decimal(f"{rng.randint(-2000, 2000) / 100:.2f}"))
        cols["f64_nn"].append(rng.randint(-10, 10))
        cols["s_nn"].append(rng.choice(["", "a", "b", prefix + "001", prefix + "002"]))
        cols["kind"].append(rng.choice(["A", "B", "D"]))
        cols["zero_denom"].append(0 if i % 3 == 0 else 1)
    arrays = [pa.array(cols[f.name], type=f.type) for f in schema]
    return pa.Table.from_arrays(arrays, schema=schema)


def make_case_cols_table(n=50, seed=77):
    rng = random.Random(seed)
    schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("ID", pa.int64(), nullable=False),
        pa.field("k", pa.int64(), nullable=False),
        pa.field("K", pa.int64(), nullable=False),
        pa.field("v", pa.int64(), nullable=False),
        pa.field("V", pa.int64(), nullable=False),
        pa.field("s", pa.string(), nullable=False),
        pa.field("S", pa.string(), nullable=True),
        pa.field("order", pa.int64(), nullable=False),
        pa.field("select", pa.string(), nullable=False),
        pa.field('a"b', pa.int64(), nullable=False),
        pa.field("x y", pa.int64(), nullable=True),
        pa.field("__zpq_bkt", pa.int64(), nullable=False),
        pa.field("__zpq_cnt", pa.int64(), nullable=False),
        pa.field("__zpq_g0", pa.int64(), nullable=False),
        pa.field("__zpq_p0", pa.int64(), nullable=False),
    ])
    cols = {f.name: [] for f in schema}
    for i in range(n):
        cols["id"].append(i)
        cols["ID"].append(1000 + n - i)
        cols["k"].append(i % 5)
        cols["K"].append(100 + (i % 5))
        cols["v"].append(rng.randint(-20, 20))
        cols["V"].append(rng.randint(100, 200))
        cols["s"].append(rng.choice(["", "alpha", "beta", 'q"uote']))
        cols["S"].append(None if i % 4 == 0 else rng.choice(["ALPHA", "BETA"]))
        cols["order"].append(rng.randint(1, 10))
        cols["select"].append(rng.choice(["s1", "s2", "s3"]))
        cols['a"b'].append(rng.randint(-5, 5))
        cols["x y"].append(None if i % 3 == 0 else rng.randint(0, 9))
        cols["__zpq_bkt"].append(i % 4)
        cols["__zpq_cnt"].append(i * 2)
        cols["__zpq_g0"].append(i % 3)
        cols["__zpq_p0"].append(i * 3)
    arrays = [pa.array(cols[f.name], type=f.type) for f in schema]
    return pa.Table.from_arrays(arrays, schema=schema)


def make_extra_table(n=80, seed=1337):
    rng = random.Random(seed)
    schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("i8_nn", pa.int8(), nullable=False),
        pa.field("i16_nn", pa.int16(), nullable=False),
        pa.field("i32_ext", pa.int32(), nullable=False),
        pa.field("u8_nn", pa.uint8(), nullable=False),
        pa.field("u16_nn", pa.uint16(), nullable=False),
        pa.field("u64_nn", pa.uint64(), nullable=False),
        pa.field("f32_nn", pa.float32(), nullable=False),
        pa.field("f64_inf", pa.float64(), nullable=False),
        pa.field("dec_s", pa.decimal128(5, 2), nullable=False),
        pa.field("dec_m", pa.decimal128(12, 3), nullable=False),
        pa.field("dec_w", pa.decimal128(38, 6), nullable=False),
        pa.field("s_weird", pa.string(), nullable=False),
        pa.field("all_null_i64", pa.int64(), nullable=True),
        pa.field("all_null_str", pa.string(), nullable=True),
        pa.field("all_null_dec", pa.decimal128(10, 2), nullable=True),
        pa.field("all_null_f64", pa.float64(), nullable=True),
    ])
    big_pfx = "P" * 2048 + "_"
    weird_strs = [
        "",
        " ",
        "'",
        "''",
        '"',
        '""',
        "\\",
        "\\'",
        "-- not a comment\nline2",
        "/* also not a comment */",
        "tab\there\r\ncrlf",
        "%_wildcard_%",
        "café",
        "日本語",
        "🚀🔥",
        big_pfx + "001",
        big_pfx + "002",
        big_pfx + "003",
    ]
    f_vals = [0.0, -0.0, float("nan"), float("inf"), float("-inf"), -1.5, 1.5, 3.25]
    cols = {f.name: [] for f in schema}
    for i in range(n):
        cols["id"].append(i)
        cols["i8_nn"].append([-128, -1, 0, 1, 127][i % 5])
        cols["i16_nn"].append([-32768, -10, 0, 10, 32767][i % 5])
        cols["i32_ext"].append([-2147483648, -1, 0, 1, 2147483647][i % 5])
        cols["u8_nn"].append([0, 1, 127, 255][i % 4])
        cols["u16_nn"].append([0, 1, 32768, 65535][i % 4])
        cols["u64_nn"].append([0, 1, (1 << 63) - 1, (1 << 63), (1 << 64) - 1][i % 5])
        cols["f32_nn"].append(f_vals[i % len(f_vals)])
        cols["f64_inf"].append(f_vals[(i + 1) % len(f_vals)])
        cols["dec_s"].append(decimal.Decimal(f"{rng.randint(-9999, 9999) / 100:.2f}"))
        cols["dec_m"].append(decimal.Decimal(f"{rng.randint(-999999, 999999) / 1000:.3f}"))
        cols["dec_w"].append(decimal.Decimal(f"{rng.randint(-10**12, 10**12)}.{i % 1000000:06d}"))
        cols["s_weird"].append(weird_strs[i % len(weird_strs)])
        cols["all_null_i64"].append(None)
        cols["all_null_str"].append(None)
        cols["all_null_dec"].append(None)
        cols["all_null_f64"].append(None)
    arrays = [pa.array(cols[f.name], type=f.type) for f in schema]
    return pa.Table.from_arrays(arrays, schema=schema)


def make_special_table(n=60):
    """A column named `inf`, which a rewrite that prints an overflowing literal as `inf` would read as a column."""
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("inf", pa.float64(), nullable=False)])
    return pa.Table.from_arrays(
        [pa.array(range(n), type=pa.int64()), pa.array([-10.0 + (i % 5) for i in range(n)], type=pa.float64())],
        schema=schema,
    )


def write_all(out_dir):
    os.makedirs(out_dir, exist_ok=True)

    def put(name, table, rg_size, use_dictionary=True, write_statistics=True):
        write_rg_table(table, os.path.join(out_dir, name + ".parquet"), rg_size, use_dictionary, write_statistics)

    put("main_a", make_main_rows(120, seed=101, id_offset=0), 40)
    put("main_b", make_main_rows(90, seed=202, id_offset=500), 30, use_dictionary=False)
    put("main_c_widen", make_widen_table(60, seed=303), 30)
    put("case_cols", make_case_cols_table(50, seed=404), 25)
    put("empty_a", make_main_rows(0, seed=505), 10)
    put("empty_c", make_widen_table(0, seed=606), 10, use_dictionary=False)
    put("tiny_1row", make_main_rows(1, seed=707), 1, use_dictionary=False)
    put("skew_ties", make_main_rows(180, seed=808, id_offset=2000, heavy_ties=True), 45)
    put("no_stats", make_main_rows(60, seed=909, id_offset=3000), 20, use_dictionary=False, write_statistics=False)
    # No row group at all: a writer that never writes a table.
    with pq.ParquetWriter(os.path.join(out_dir, "empty_0rg.parquet"), make_main_schema()):
        pass
    put("extra_dict", make_extra_table(80, seed=1337), 25)
    put("extra_plain", make_extra_table(60, seed=2337), 20, use_dictionary=False)
    put("extra_empty", make_extra_table(0, seed=3337), 10)
    put("special_bin", make_special_table(), 20)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True, help="directory the 14 fixtures are written to")
    args = ap.parse_args()
    write_all(args.out)


if __name__ == "__main__":
    main()
