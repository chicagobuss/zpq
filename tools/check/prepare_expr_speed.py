#!/usr/bin/env python3
"""Fixture for expr_speed.json: coded, all-NULL, mixed dict+PLAIN, u32, u64, BIGINT>2^53, NaN/-0.0, DECIMAL, overflow, strings."""
import decimal, math, os, sys
import pyarrow as pa, pyarrow.parquet as pq

path = sys.argv[1]
D = decimal.Decimal

def make_rg(id_start, n, all_null=False, high_card=False):
    ids = list(range(id_start, id_start + n))
    if high_card:
        # Force dictionary fallback -> mixed dict + PLAIN pages in one chunk
        rw = [(i * 37) % 30000 - 15000 for i in range(n)]
        rh = [(i * 53) % 30000 - 15000 for i in range(n)]
        u32 = [((i * 1000003) & 0xFFFFFFFF) for i in range(n)]
        big = [(1 << 53) + (i * 17) for i in range(n)]
        s_plain = [f"u_{i:06d}_" + ("x" * (i % 40)) for i in range(n)]
        s_plain[17] = "a" * 55
        s_plain[99] = "日本" * 20
        s_plain[250] = "a" * 55
    else:
        rw = [1920, 1366, 1280, -320, 0, 2560, 800, 1024] * (n // 8)
        rh = [1080, 768, 720, 240, 0, 1440, 600, 768] * (n // 8)
        u32 = [0xFFFFFFFF, 0x80000000, 12345, 0, 7, 100, 0xFFFFFFFE, 42] * (n // 8)
        big = [(1 << 53) + 1, (1 << 53) + 2, (1 << 53) + 3, -(1 << 53) - 1, 0, 100, (1 << 60), 7] * (n // 8)
        s_plain = ["", "abc", "é" * 5, "a" * 55, "日本" * 20, "hello", "é" * 10, "z" * 11] * (n // 8)

    if all_null:
        rw_n = [None] * n
        rh_n = [None] * n
        dbl = [None] * n
        s_opt = [None] * n
    else:
        rw_n = [None if i % 7 == 0 else rw[i] for i in range(n)]
        rh_n = [None if i % 5 == 0 else rh[i] for i in range(n)]
        base_d = [-0.0, 0.0, float("nan"), float("inf"), float("-inf"), 1.5, -2.25, 1e16]
        dbl = [None if i % 11 == 0 else base_d[i % 8] for i in range(n)]
        s_opt = [None if i % 6 == 0 else s_plain[i] for i in range(n)]

    u64 = [(1 << 63) + (i % 16) for i in range(n)]
    dec = [D(i % 1000) / D(100) for i in range(n)]
    g = [i % 8 for i in range(n)]
    # Divisor with zeros only for id >= 100; big_ov overflows i64*i64 only for id >= 100
    div_b = [((i % 7) + 1) if (id_start + i) < 100 else (0 if i % 3 == 0 else 2) for i in range(n)]
    big_ov = [100 if (id_start + i) < 100 else (1 << 40) for i in range(n)]
    neg0 = [-0.0] * n
    b_pat = [b"", b"abc", b"\xff\xfe\x80\x81", b"\xc0\xaf" * 15, b"hello world", b"\x80" * 40, b"z" * 20, b"\xf0\x9f\x98\x80" * 8]
    b_raw = [b_pat[i % 8] for i in range(n)]

    return pa.table({
        "id": pa.array(ids, type=pa.int32()),
        "rw": pa.array(rw, type=pa.int16()),
        "rh": pa.array(rh, type=pa.int16()),
        "rw_n": pa.array(rw_n, type=pa.int16()),
        "rh_n": pa.array(rh_n, type=pa.int16()),
        "u32": pa.array(u32, type=pa.uint32()),
        "big": pa.array(big, type=pa.int64()),
        "u64": pa.array(u64, type=pa.uint64()),
        "dbl": pa.array(dbl, type=pa.float64()),
        "neg0": pa.array(neg0, type=pa.float64()),
        "dec": pa.array(dec, type=pa.decimal128(12, 2)),
        "g": pa.array(g, type=pa.int32()),
        "div_b": pa.array(div_b, type=pa.int32()),
        "big_ov": pa.array(big_ov, type=pa.int64()),
        "s_req": pa.array(s_plain, type=pa.string()),
        "s_opt": pa.array(s_opt, type=pa.string()),
        "b_raw": pa.array(b_raw, type=pa.binary()),
    })

# Build 3 row groups: RG0 dictionary-coded, RG1 all-NULL optional cols, RG2 high-card dict+PLAIN fallback
schema = pa.schema([
    pa.field("id", pa.int32(), nullable=False),
    pa.field("rw", pa.int16(), nullable=False),
    pa.field("rh", pa.int16(), nullable=False),
    pa.field("rw_n", pa.int16(), nullable=True),
    pa.field("rh_n", pa.int16(), nullable=True),
    pa.field("u32", pa.uint32(), nullable=False),
    pa.field("big", pa.int64(), nullable=False),
    pa.field("u64", pa.uint64(), nullable=False),
    pa.field("dbl", pa.float64(), nullable=True),
    pa.field("neg0", pa.float64(), nullable=False),
    pa.field("dec", pa.decimal128(12, 2), nullable=False),
    pa.field("g", pa.int32(), nullable=False),
    pa.field("div_b", pa.int32(), nullable=False),
    pa.field("big_ov", pa.int64(), nullable=False),
    pa.field("s_req", pa.string(), nullable=False),
    pa.field("s_opt", pa.string(), nullable=True),
    pa.field("b_raw", pa.binary(), nullable=False),
])

with pq.ParquetWriter(path, schema, use_dictionary=True, dictionary_pagesize_limit=16384, data_page_size=16384) as w:
    w.write_table(make_rg(0, 2048, all_null=False, high_card=False).cast(schema))
    w.write_table(make_rg(2048, 256, all_null=True, high_card=False).cast(schema))
    w.write_table(make_rg(2304, 8192, all_null=False, high_card=True).cast(schema))
