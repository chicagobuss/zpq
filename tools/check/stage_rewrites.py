#!/usr/bin/env python3
"""Differential check of the earlier engine's R stage-boundary rewrites: default vs ZPQ_STAGE_REWRITE=0.

No query reaches those rewrites any more, so no gate runs this. `fuzz_r.py` takes its queries for the new engine from here.

Generates compact deterministic Parquet fixtures in `--workdir` (including all reviewer
reproducers B1-B6 and the portable 61+3 R2/D23 matrix), runs each query through the normal
CLI `zpq query --query ...` twice (production default vs `ZPQ_STAGE_REWRITE=0`), and asserts
parity on exit code, first error class, Parquet schema/nullability, Arrow IPC schema/nullability,
ordered values, and NDJSON output where requested.
"""
import argparse
import datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import random
import re
import shutil
import subprocess
import sys
import tempfile

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

TRACE_RE = re.compile(
    r"^stage_plan: decision=(\w+) rule=(\S+) reason=(\S+) recognize_us=(\d+)",
    re.MULTILINE,
)

TIGHT_LIMIT = 1_000_000_000
MAX_LINE = 120


def build_reviewer_fixtures(fdir: Path):
    # t1: 2000 rows, rg=500 -> id, k (i64 NN), kind, v, x (i32), f (f64), kn (i64 NULLs)
    n_t1 = 2000
    t1 = pa.table(
        {
            "id": pa.array(list(range(n_t1)), type=pa.int64()),
            "k": pa.array([i % 10 for i in range(n_t1)], type=pa.int64()),
            "kind": pa.array([f"k_{i % 5}" for i in range(n_t1)], type=pa.string()),
            "v": pa.array([(i * 17) % 1000 - 300 for i in range(n_t1)], type=pa.int64()),
            "x": pa.array([(i % 97) - 40 for i in range(n_t1)], type=pa.int32()),
            "f": pa.array([((i % 200) - 50) * 0.25 for i in range(n_t1)], type=pa.float64()),
            "kn": pa.array(
                [None if i % 4 == 0 else (i % 10) for i in range(n_t1)], type=pa.int64()
            ),
        },
        schema=pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                pa.field("k", pa.int64(), nullable=False),
                pa.field("kind", pa.string(), nullable=True),
                pa.field("v", pa.int64(), nullable=True),
                pa.field("x", pa.int32(), nullable=True),
                pa.field("f", pa.float64(), nullable=True),
                pa.field("kn", pa.int64(), nullable=True),
            ]
        ),
    )
    pq.write_table(t1, fdir / "t1.parquet", row_group_size=500)

    n_a = 500
    a_tbl = pa.table(
        {
            "kind": pa.array([f"g_{i % 4}" for i in range(n_a)], type=pa.string()),
            "v": pa.array([(i % 50) - 10 for i in range(n_a)], type=pa.int32()),
            "x": pa.array([i % 7 for i in range(n_a)], type=pa.int32()),
            "k": pa.array([i % 5 for i in range(n_a)], type=pa.int64()),
        }
    )
    pq.write_table(a_tbl, fdir / "a.parquet", row_group_size=250)

    n_b = 300
    b_tbl = pa.table(
        {
            "kind": pa.array([f"g_{i % 4}" for i in range(n_b)], type=pa.string()),
            "v": pa.array([(i % 60) * 10 for i in range(n_b)], type=pa.int64()),
            "x": pa.array([i % 11 for i in range(n_b)], type=pa.int64()),
            "k": pa.array([i % 5 for i in range(n_b)], type=pa.int64()),
        }
    )
    pq.write_table(b_tbl, fdir / "b.parquet", row_group_size=150)

    big_tbl = pa.table(
        {
            "kind": pa.array(["g_0" for _ in range(49)], type=pa.string()),
            "v": pa.array([9223372036854775000 for _ in range(49)], type=pa.int64()),
            "x": pa.array(list(range(49)), type=pa.int64()),
            "k": pa.array([1 for _ in range(49)], type=pa.int64()),
        }
    )
    pq.write_table(big_tbl, fdir / "big.parquet", row_group_size=49)

    abc_tbl = pa.table(
        {
            "a": pa.array([3, 1, 2, 5, 4] * 20, type=pa.int64()),
            "b": pa.array([10, 50, 30, 20, 40] * 20, type=pa.int64()),
            "c": pa.array(list(range(100)), type=pa.int64()),
        }
    )
    pq.write_table(abc_tbl, fdir / "abc.parquet", row_group_size=50)

    # Extra reserved/edge column fixture for randomized differential checks.
    n_res = 240
    res_tbl = pa.table(
        {
            "order": pa.array([i % 6 for i in range(n_res)], type=pa.int64()),
            "Mixed Case": pa.array([(i * 3) - 20 for i in range(n_res)], type=pa.int64()),
            "__zpq_g0": pa.array([i % 3 for i in range(n_res)], type=pa.int64()),
            "val": pa.array([None if i % 9 == 0 else (i % 19) for i in range(n_res)], type=pa.int64()),
        },
        schema=pa.schema(
            [
                pa.field("order", pa.int64(), nullable=False),
                pa.field("Mixed Case", pa.int64(), nullable=False),
                pa.field("__zpq_g0", pa.int64(), nullable=False),
                pa.field("val", pa.int64(), nullable=True),
            ]
        ),
    )
    pq.write_table(res_tbl, fdir / "reserved.parquet", row_group_size=120)

    # Case-distinct columns fixture: `k`/`K` and `id`/`ID` have opposite orders so wrong-case binding
    # produces both wrong values and wrong prefix cutoffs.
    n_cc = 200
    cc_tbl = pa.table(
        {
            "id": pa.array(list(range(n_cc)), type=pa.int64()),
            "ID": pa.array(list(range(n_cc - 1, -1, -1)), type=pa.int64()),
            "k": pa.array([i % 5 for i in range(n_cc)], type=pa.int64()),
            "K": pa.array([104 - (i % 5) for i in range(n_cc)], type=pa.int64()),
            "v": pa.array([(i % 40) + 1 for i in range(n_cc)], type=pa.int64()),
            "V": pa.array([10000 + (i % 40) for i in range(n_cc)], type=pa.int64()),
            "kind": pa.array([f"lo_{i % 3}" for i in range(n_cc)], type=pa.string()),
            "KIND": pa.array([f"HI_{i % 3}" for i in range(n_cc)], type=pa.string()),
        },
        schema=pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                pa.field("ID", pa.int64(), nullable=False),
                pa.field("k", pa.int64(), nullable=False),
                pa.field("K", pa.int64(), nullable=False),
                pa.field("v", pa.int64(), nullable=True),
                pa.field("V", pa.int64(), nullable=True),
                pa.field("kind", pa.string(), nullable=True),
                pa.field("KIND", pa.string(), nullable=True),
            ]
        ),
    )
    pq.write_table(cc_tbl, fdir / "case_cols.parquet", row_group_size=100)


def build_matrix_fixtures(fdir: Path):
    n_r1 = 4000
    pq.write_table(
        pa.table(
            {
                "tenant_shard": pa.array([i % 80 for i in range(n_r1)], type=pa.int64()),
                "region_id": pa.array([i % 15 for i in range(n_r1)], type=pa.int64()),
                "row_seq": pa.array(list(range(n_r1)), type=pa.int64()),
                "payload_amt": pa.array([(i % 200) * 1.5 for i in range(n_r1)], type=pa.float64()),
                "aux_code": pa.array(["vip" if i % 5 == 0 else "std" for i in range(n_r1)], type=pa.string()),
            }
        ),
        fdir / "r1_telemetry.parquet",
        row_group_size=1000,
    )
    pq.write_table(
        pa.table(
            {
                "region_code": pa.array(
                    [None if i % 9 == 0 else f"reg_{i % 35:02d}" for i in range(n_r1)],
                    type=pa.string(),
                ),
                "acct_tier": pa.array([i % 4 for i in range(n_r1)], type=pa.int64()),
                "amount_f64": pa.array(
                    [None if i % 13 == 0 else ((i % 300) - 50) * 0.5 for i in range(n_r1)],
                    type=pa.float64(),
                ),
                "posted_seq": pa.array(list(range(n_r1)), type=pa.int64()),
            }
        ),
        fdir / "r1_ledger.parquet",
        row_group_size=1000,
    )
    pq.write_table(
        pa.table(
            {
                "tenant_shard": pa.array([], type=pa.int64()),
                "row_seq": pa.array([], type=pa.int64()),
            }
        ),
        fdir / "r1_empty.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "tenant_shard": pa.array([i % 12 for i in range(120)], type=pa.int64()),
                "row_seq": pa.array(list(range(120)), type=pa.int64()),
                "zero_denom": pa.array([0 if i % 25 == 0 else 5 for i in range(120)], type=pa.int64()),
                "bad_text": pa.array(["notint" if i == 10 else "123" for i in range(120)], type=pa.string()),
            }
        ),
        fdir / "r1_fault.parquet",
        row_group_size=60,
    )
    pq.write_table(
        pa.table({
            "id": pa.array([1, 2, 3, 4, 5, 6], type=pa.int32()),
            "k": pa.array([1, 2, 3, None, 1, 4], type=pa.int32()),
            "s": pa.array(["bad", "2", "2", "2", "2", "2"], type=pa.string()),
        }),
        fdir / "opt_l.parquet",
    )
    pq.write_table(
        pa.table({
            "id": pa.array([16, 15, 13, 11, 14], type=pa.int32()),
            "k": pa.array([4, 5, 2, 1, None], type=pa.int32()),
        }),
        fdir / "opt_rr.parquet",
    )
    pq.write_table(
        pa.table({"k": pa.array([9007199254740993], type=pa.int64())}),
        fdir / "opt_wide.parquet",
    )
    pq.write_table(
        pa.table({
            "i32c": pa.array([2], type=pa.int32()),
            "i64c": pa.array([9007199254740993], type=pa.int64()),
            "f32c": pa.array([1.5], type=pa.float32()),
            "f64c": pa.array([1.5], type=pa.float64()),
            "decc": pa.array([Decimal("1.25")], type=pa.decimal128(10, 2)),
            "dtc": pa.array([datetime.date(2024, 1, 1)], type=pa.date32()),
            "sc": pa.array(["hi"], type=pa.string()),
            "bc": pa.array([True], type=pa.bool_()),
        }),
        fdir / "opt_types.parquet",
    )
    # The scan cannot filter a FLOAT16 column, which the staged window widens (P2-2).
    pq.write_table(
        pa.table(
            {
                "id": pa.array(list(range(60)), type=pa.int64()),
                "h": pa.array([float((i % 7) - 3) / 2 for i in range(60)], type=pa.float32()).cast(pa.float16()),
                "s_req": pa.array([f"s{i % 5}" for i in range(60)], type=pa.string()),
                "bin": pa.array([f"s{i % 5}".encode() for i in range(60)], type=pa.binary()),
                "s_nul": pa.array([f"n\x00{i % 7}" for i in range(60)], type=pa.string()),
            },
            # A REQUIRED string, which a set operation will not union with an OPTIONAL one (P2-7).
            schema=pa.schema(
                [
                    pa.field("id", pa.int64()),
                    pa.field("h", pa.float16()),
                    pa.field("s_req", pa.string(), nullable=False),
                    pa.field("bin", pa.binary()),
                    pa.field("s_nul", pa.string(), nullable=False),
                ]
            ),
        ),
        fdir / "r1_f16.parquet",
    )

    n_r2 = 3000
    grp_vals = [f"g_{i % 20:02d}" if i % 50 != 0 else "g_allnull" for i in range(n_r2)]
    dec_type = pa.decimal128(12, 2)
    pq.write_table(
        pa.table(
            {
                "alpha_grp": pa.array(grp_vals, type=pa.string()),
                "alpha_i64": pa.array(
                    [None if g == "g_allnull" else (i % 500) - 100 for i, g in enumerate(grp_vals)],
                    type=pa.int64(),
                ),
                "alpha_dec": pa.array(
                    [None if g == "g_allnull" else Decimal(f"{(i % 400) - 50}.25") for i, g in enumerate(grp_vals)],
                    type=dec_type,
                ),
                "alpha_f64": pa.array(
                    [None if g == "g_allnull" else ((i % 100) - 20) * 0.25 for i, g in enumerate(grp_vals)],
                    type=pa.float64(),
                ),
                "alpha_flag": pa.array([i % 100 for i in range(n_r2)], type=pa.int64()),
            }
        ),
        fdir / "r2_feed_alpha.parquet",
        row_group_size=1000,
    )
    pq.write_table(
        pa.table(
            {
                "beta_bucket": pa.array(grp_vals, type=pa.string()),
                "beta_qty": pa.array(
                    [None if g == "g_allnull" else (i % 600) - 200 for i, g in enumerate(grp_vals)],
                    type=pa.int64(),
                ),
                "beta_dec": pa.array(
                    [None if g == "g_allnull" else Decimal(f"{(i % 300) - 40}.50") for i, g in enumerate(grp_vals)],
                    type=dec_type,
                ),
                "beta_amt": pa.array(
                    [None if g == "g_allnull" else ((i % 80) - 10) * 0.5 for i, g in enumerate(grp_vals)],
                    type=pa.float64(),
                ),
                "beta_tier": pa.array([i % 100 for i in range(n_r2)], type=pa.int64()),
            }
        ),
        fdir / "r2_feed_beta.parquet",
        row_group_size=1000,
    )
    pq.write_table(
        pa.table(
            {
                "gamma_key": pa.array(grp_vals, type=pa.string()),
                "gamma_n": pa.array(
                    [None if g == "g_allnull" else (i % 700) - 50 for i, g in enumerate(grp_vals)],
                    type=pa.int64(),
                ),
                "gamma_dec": pa.array(
                    [None if g == "g_allnull" else Decimal(f"{(i % 250) + 10}.75") for i, g in enumerate(grp_vals)],
                    type=dec_type,
                ),
                "gamma_val": pa.array(
                    [None if g == "g_allnull" else ((i % 90) - 15) * 0.125 for i, g in enumerate(grp_vals)],
                    type=pa.float64(),
                ),
                "gamma_band": pa.array([i % 100 for i in range(n_r2)], type=pa.int64()),
            }
        ),
        fdir / "r2_feed_gamma.parquet",
        row_group_size=1000,
    )
    pq.write_table(
        pa.table(
            {
                "beta_bucket": pa.array(["g_null_only" for _ in range(200)], type=pa.string()),
                "beta_qty": pa.array([None] * 200, type=pa.int64()),
                "beta_dec": pa.array([None] * 200, type=dec_type),
                "beta_amt": pa.array([None] * 200, type=pa.float64()),
                "beta_tier": pa.array([i % 100 for i in range(200)], type=pa.int64()),
            }
        ),
        fdir / "r2_feed_allnull.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "gamma_key": pa.array([], type=pa.string()),
                "gamma_n": pa.array([], type=pa.int64()),
                "gamma_dec": pa.array([], type=dec_type),
                "gamma_val": pa.array([], type=pa.float64()),
                "gamma_band": pa.array([], type=pa.int64()),
            }
        ),
        fdir / "r2_feed_empty.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "grp": pa.array(["drop_me" if i < 20 else "keep_ok" for i in range(60)], type=pa.string()),
                "denom": pa.array([0 if i == 5 else 2 for i in range(60)], type=pa.int64()),
                "txt": pa.array(["abc" if i == 5 else "42" for i in range(60)], type=pa.string()),
            }
        ),
        fdir / "r2_fault_b1.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "grp": pa.array(["keep_ok" for _ in range(60)], type=pa.string()),
                "denom": pa.array([0 if i == 10 else 3 for i in range(60)], type=pa.int64()),
                "txt": pa.array(["99" for _ in range(60)], type=pa.string()),
            }
        ),
        fdir / "r2_fault_b2.parquet",
    )

    n_r3 = 5000
    r3_schema = pa.schema(
        [
            pa.field("acct_key", pa.int64(), nullable=False),
            pa.field("other_key", pa.int64(), nullable=False),
            pa.field("event_ts", pa.int64(), nullable=False),
            pa.field("seq_id", pa.int64(), nullable=False),
            pa.field("delta_i64", pa.int64(), nullable=False),
            pa.field("flag_i64", pa.int64(), nullable=False),
            pa.field("amt_f64", pa.float64(), nullable=False),
        ]
    )
    pq.write_table(
        pa.table(
            {
                "acct_key": pa.array([i % 50 for i in range(n_r3)], type=pa.int64()),
                "other_key": pa.array([(i * 7) % 30 for i in range(n_r3)], type=pa.int64()),
                "event_ts": pa.array([1000 + (i // 3) for i in range(n_r3)], type=pa.int64()),
                "seq_id": pa.array(list(range(n_r3)), type=pa.int64()),
                "delta_i64": pa.array([(i % 200) - 50 for i in range(n_r3)], type=pa.int64()),
                "flag_i64": pa.array([i % 3 for i in range(n_r3)], type=pa.int64()),
                "amt_f64": pa.array([((i % 100) + 1) * 0.5 for i in range(n_r3)], type=pa.float64()),
            },
            schema=r3_schema,
        ),
        fdir / "r3_orders.parquet",
        row_group_size=1250,
    )
    pq.write_table(
        pa.table(
            {
                "grp_id": pa.array([i % 40 for i in range(n_r3)], type=pa.int64()),
                "score_i64": pa.array([(i % 80) // 4 for i in range(n_r3)], type=pa.int64()),
                "row_id": pa.array(list(range(n_r3)), type=pa.int64()),
            },
            schema=pa.schema(
                [
                    pa.field("grp_id", pa.int64(), nullable=False),
                    pa.field("score_i64", pa.int64(), nullable=False),
                    pa.field("row_id", pa.int64(), nullable=False),
                ]
            ),
        ),
        fdir / "r3_ties.parquet",
        row_group_size=1250,
    )
    pq.write_table(
        pa.table(
            {
                "acct_key": pa.array([None if i % 10 == 0 else i % 20 for i in range(200)], type=pa.int64()),
                "seq_id": pa.array(list(range(200)), type=pa.int64()),
                "delta_i64": pa.array([i % 50 for i in range(200)], type=pa.int64()),
            }
        ),
        fdir / "r3_nullable.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "acct_key": pa.array([1 if i < 30 else 2 for i in range(60)], type=pa.int64()),
                "seq_id": pa.array(list(range(60)), type=pa.int64()),
                "huge_i64": pa.array([9223372036854775000 for _ in range(60)], type=pa.int64()),
            },
            schema=pa.schema(
                [
                    pa.field("acct_key", pa.int64(), nullable=False),
                    pa.field("seq_id", pa.int64(), nullable=False),
                    pa.field("huge_i64", pa.int64(), nullable=False),
                ]
            ),
        ),
        fdir / "r3_overflow.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "acct_key": pa.array([], type=pa.int64()),
                "seq_id": pa.array([], type=pa.int64()),
                "delta_i64": pa.array([], type=pa.int64()),
            }
        ),
        fdir / "r3_empty.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "acct_key": pa.array([i // 5 for i in range(100)], type=pa.int64()),
                "seq_id": pa.array(list(range(100)), type=pa.int64()),
                "zero_denom": pa.array([0 if i == 90 else 2 for i in range(100)], type=pa.int64()),
                "delta_i64": pa.array(list(range(100)), type=pa.int64()),
            },
            schema=pa.schema(
                [
                    pa.field("acct_key", pa.int64(), nullable=False),
                    pa.field("seq_id", pa.int64(), nullable=False),
                    pa.field("zero_denom", pa.int64(), nullable=False),
                    pa.field("delta_i64", pa.int64(), nullable=False),
                ]
            ),
        ),
        fdir / "r3_fault.parquet",
    )

    n_r4 = 7999
    pq.write_table(
        pa.table(
            {
                "row_id": pa.array(list(range(n_r4)), type=pa.int64()),
                "shard_mod": pa.array([i % 100 for i in range(n_r4)], type=pa.int64()),
                "metric_f64": pa.array([None if i % 37 == 0 else i * 0.25 for i in range(n_r4)], type=pa.float64()),
            }
        ),
        fdir / "r4_events.parquet",
        row_group_size=2000,
    )
    pq.write_table(
        pa.table(
            {
                "row_id": pa.array(list(range(12)), type=pa.int64()),
                "grp_k": pa.array([i % 3 for i in range(12)], type=pa.int64()),
                "val_i64": pa.array([i * 10 for i in range(12)], type=pa.int64()),
                "shard_mod": pa.array([i * 10 for i in range(12)], type=pa.int64()),
            }
        ),
        fdir / "r4_tiny_12rows.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "row_id": pa.array(list(range(7)), type=pa.int64()),
                "shard_mod": pa.array(list(range(7)), type=pa.int64()),
            }
        ),
        fdir / "r4_tiny_7rows.parquet",
    )
    pq.write_table(
        pa.table({"row_id": pa.array([], type=pa.int64()), "shard_mod": pa.array([], type=pa.int64())}),
        fdir / "r4_empty.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "row_id": pa.array(list(range(50)), type=pa.int64()),
                "zero_denom": pa.array([0 if i == 25 else 3 for i in range(50)], type=pa.int64()),
            }
        ),
        fdir / "r4_fault.parquet",
    )


def run_cli(binary: str, sql: str, out_path: str | None, rewrite: bool, trace: bool, fmt=None, extra=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith("ZPQ_STAGE_")}
    env["ZPQ_STAGE_REWRITE"] = "1" if rewrite else "0"
    env["ZPQ_ENGINE"] = "today"
    if trace:
        env["ZPQ_STAGE_TRACE"] = "1"
    cmd = [binary, "query", "--query", sql]
    if out_path is not None:
        cmd.extend(["-o", out_path])
    if fmt is not None:
        cmd.extend(["--format", fmt])
    if extra:
        cmd.extend(extra)
    p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=120)
    traces = TRACE_RE.findall(p.stderr)
    err_lines = [l for l in p.stderr.splitlines() if not l.startswith("stage_plan:")]
    return p.returncode, p.stdout, "\n".join(err_lines), traces


def duckdb_cases(f: Path):
    """Queries a rule answers where rewrites-off refuses (or moving-fault guards): must match DuckDB."""
    t1 = str(f / "t1.parquet")
    rf = str(f / "r1_fault.parquet")
    big = str(f / "big.parquet")
    nt = f"FROM (SELECT ntile(4) OVER (ORDER BY id) AS bkt FROM '{t1}') s GROUP BY bkt ORDER BY bkt"
    r1 = "window_partition_constant_predicate_pushdown"
    gk = "group_key_predicate_pushdown"
    return [
        ("R4_bucket_plus_count", f"SELECT bkt, COUNT(*) AS n, bkt + COUNT(*) AS b_plus_c {nt}", R4),
        ("R4_count_mod", f"SELECT bkt, COUNT(*) % 3 AS c_mod, COUNT(*) * 2 AS n2 {nt}", R4),
        ("R1_oracle_inner_div0", (
            f"SELECT seq_key, org_bucket, q_val, rn FROM (SELECT tenant_shard AS org_bucket, row_seq AS seq_key, "
            f"1000 // zero_denom AS q_val, row_number() OVER (PARTITION BY tenant_shard ORDER BY row_seq) AS rn "
            f"FROM '{rf}') AS s WHERE org_bucket = 7 ORDER BY seq_key"), r1),
        ("R1_oracle_outer_cast", (
            f"SELECT seq_key, org_bucket, rn FROM (SELECT tenant_shard AS org_bucket, bad_text AS txt_v, "
            f"row_seq AS seq_key, row_number() OVER (PARTITION BY tenant_shard ORDER BY row_seq) AS rn "
            f"FROM '{rf}') AS s WHERE org_bucket = 7 AND CAST(txt_v AS BIGINT) > 0 ORDER BY seq_key"), r1),
        ("OPT_oracle_derived_div0", (
            f"SELECT k, m FROM (SELECT tenant_shard AS k, avg(1000 // zero_denom) AS m FROM '{rf}' "
            f"GROUP BY tenant_shard) s WHERE k = 7 ORDER BY k"), gk),
        ("OPT_oracle_cte_cast", (
            f"WITH s AS (SELECT tenant_shard AS k, max(CAST(bad_text AS BIGINT)) AS m FROM '{rf}' "
            f"GROUP BY tenant_shard) SELECT k, m FROM s WHERE k = 7 ORDER BY k"), gk),
        ("OPT_oracle_having_key", (
            f"SELECT k, c FROM (SELECT tenant_shard AS k, count(*) AS c, avg(1000 // zero_denom) AS m "
            f"FROM '{rf}' GROUP BY tenant_shard HAVING count(*) > 0) s WHERE k = 7 ORDER BY k"), gk),
        ("OPT_oracle_unused_sum", (
            f"SELECT k, c FROM (SELECT k, count(*) AS c, sum(v) AS sv FROM '{big}' GROUP BY k) s "
            f"WHERE k = 999 ORDER BY k"), gk),
        ("OPT_oracle_union_div0", (
            f"SELECT k, count(*) AS n FROM (SELECT tenant_shard AS k, 1000 // zero_denom AS q FROM '{rf}' "
            f"UNION ALL SELECT tenant_shard AS k, CAST(bad_text AS BIGINT) AS q FROM '{rf}') u "
            f"WHERE k = 7 GROUP BY k ORDER BY k"), gk),
        ("OPT_guard_moving_div0", (
            f"SELECT tenant_shard, zero_denom FROM (SELECT tenant_shard, zero_denom FROM '{rf}' "
            f"WHERE zero_denom <> 0 GROUP BY tenant_shard, zero_denom) s "
            f"WHERE 1000 // zero_denom > 1 ORDER BY tenant_shard, zero_denom"), "none"),
        ("OPT_guard_moving_cast", (
            f"WITH s AS (SELECT tenant_shard, bad_text, count(*) AS n FROM '{rf}' WHERE tenant_shard = 7 "
            f"GROUP BY tenant_shard, bad_text) SELECT tenant_shard, n FROM s "
            f"WHERE CAST(bad_text AS BIGINT) > 0 ORDER BY tenant_shard"), "none"),
        ("OPT_codex_left_null_side", (
            f"SELECT i FROM (SELECT a.id i, b.id j FROM '{f / 'opt_l.parquet'}' a "
            f"LEFT JOIN '{f / 'opt_rr.parquet'}' b ON a.k = b.k) q WHERE j IS NULL ORDER BY i"), "none"),
        ("OPT_codex_win_str_cast", (
            f"SELECT id FROM (SELECT id, s, row_number() OVER (PARTITION BY s ORDER BY id) n "
            f"FROM '{f / 'opt_l.parquet'}') t WHERE n = 2 AND s = 1 + 1 ORDER BY id"), "none"),
        ("OPT_codex_union_avg_2p53", (
            f"SELECT k FROM (SELECT k FROM '{f / 'opt_wide.parquet'}' "
            f"UNION ALL SELECT avg(k) j FROM '{f / 'opt_wide.parquet'}') t "
            f"WHERE k = 9007199254740992 ORDER BY k"), "none"),
        ("OPT_codex_union_div_2p53", (
            f"SELECT k FROM (SELECT k FROM '{f / 'opt_wide.parquet'}' "
            f"UNION ALL SELECT k / 2 j FROM '{f / 'opt_wide.parquet'}') t "
            f"WHERE k = 9007199254740992 ORDER BY k"), "none"),
    ]


def check_infer_vs_duckdb_typeof(f: Path):
    """Verify every expression kind inferBoundType claims a known type for matches DuckDB typeof()."""
    import duckdb

    ot = str(f / "opt_types.parquet")
    # Every non-None entry is the exact DuckDB typeof() that inferBoundType asserts; None means inferBoundType returns unknown.
    cases = [
        ("i32c + i32c", None), ("i32c + i64c", "BIGINT"), ("i64c + i64c", "BIGINT"),
        ("i32c + decc", None), ("i64c + decc", None), ("decc + decc", None), ("decc * decc", None),
        ("dtc + 1", None), ("dtc - dtc", None),
        ("i64c / 2", "DOUBLE"), ("i32c / 2", "DOUBLE"),
        ("i64c // 2", "BIGINT"), ("i32c // i32c", None),
        ("i64c % 2", "BIGINT"), ("i32c % i32c", None), ("decc % i32c", None), ("f64c % i64c", "DOUBLE"),
        ("count(*)", "BIGINT"),
        ("sum(i32c)", None), ("sum(i64c)", None), ("sum(decc)", None),
        ("sum(f32c)", "DOUBLE"), ("sum(f64c)", "DOUBLE"),
        ("avg(i32c)", "DOUBLE"), ("avg(i64c)", "DOUBLE"), ("avg(f32c)", "DOUBLE"), ("avg(f64c)", "DOUBLE"),
        ("avg(decc)", None),
        ("CASE WHEN bc THEN i32c ELSE i64c END", None),
        ("CASE WHEN bc THEN i32c ELSE decc END", None),
        ("coalesce(i32c, NULL)", "INTEGER"), ("coalesce(i32c, i64c)", "BIGINT"),
        ("coalesce(i32c, decc)", None), ("coalesce(i64c, f64c)", "DOUBLE"),
        ("CAST(i64c AS INT)", None), ("CAST(i64c AS BIGINT)", "BIGINT"), ("CAST(i64c AS DOUBLE)", "DOUBLE"),
    ]
    for expr, want in cases:
        got = duckdb.sql(f"SELECT typeof({expr}) FROM '{ot}'").fetchall()[0][0]
        if want is not None and got != want:
            return f"OPT_typeof: {expr!r} inferBoundType={want} vs DuckDB={got}"
    return None


R4 = "count_only_single_partition_ntile"


def check_vs_duckdb(binary: str, workdir: Path, cid: str, sql: str, rule: str):
    import duckdb

    out = str(workdir / f"{cid}_duck.parquet")
    rc, _, err, tr = run_cli(binary, sql, out, rewrite=True, trace=True)
    got = tr[0][1] if tr else "none"
    rec = {"id": cid, "group": "duckdb", "actual_rule": got, "rc_on": rc}
    if got != rule or rc != 0:
        rec["passed"] = False
        return f"{cid}: expected {rule} answering, got {got} rc={rc} {err!r}", rec
    t = pq.read_table(out)
    # A reader holds DuckDB's default connection until it is drained: read it whole before the next question.
    want = duckdb.sql(sql).arrow().read_all()
    if t.column_names != want.column_names or t.to_pylist() != want.to_pylist():
        rec["passed"] = False
        return f"{cid}: differs from DuckDB: {t.to_pylist()[:3]} vs {want.to_pylist()[:3]}", rec
    rec["passed"] = True
    return None, rec


def schema_sig(schema):
    return [(f.name, str(f.type), f.nullable) for f in schema]


def arrow_read(path: str):
    with open(path, "rb") as f:
        return ipc.open_stream(f).read_all()


def error_tag(stderr_clean: str) -> str:
    for line in reversed(stderr_clean.splitlines()):
        if line.startswith("zpq query: "):
            return line
    return stderr_clean.splitlines()[0] if stderr_clean else ""


def check_pair(
    binary: str,
    workdir: Path,
    cid: str,
    sql: str,
    expect_dec=None,
    expect_rule=None,
    expect_rc=None,
    check_arrow=False,
    check_ndjson=False,
    require_nonnull_cols=(),
    extra=None,
    expect_ndjson_rc=None,
):
    out1 = str(workdir / f"{cid}_on.parquet")
    out0 = str(workdir / f"{cid}_off.parquet")
    rc1, so1, se1, tr1 = run_cli(binary, sql, out1, rewrite=True, trace=True, extra=extra)
    rc0, so0, se0, _ = run_cli(binary, sql, out0, rewrite=False, trace=False, extra=extra)

    dec, rule, reason, rec_us = tr1[0] if tr1 else ("none", "none", "no_trace", "0")
    rec = {
        "id": cid,
        "expect_dec": expect_dec,
        "expect_rule": expect_rule,
        "actual_dec": dec,
        "actual_rule": rule,
        "reason": reason,
        "recognize_us": int(rec_us),
        "rc_on": rc1,
        "rc_off": rc0,
    }

    def fail(msg: str):
        rec["passed"] = False
        rec["error"] = msg
        return msg, rec

    def ok():
        rec["passed"] = True
        rec["error"] = None
        return None, rec

    if expect_dec == "admit" and (dec != "admit" or (expect_rule and rule != expect_rule)):
        return fail(f"{cid}: expected admit/{expect_rule}, got {dec}/{rule} ({reason})")
    if expect_dec == "decline" and dec == "admit":
        return fail(f"{cid}: expected decline, got admit/{rule} ({reason})")
    if expect_rc is not None and (rc1 != expect_rc or rc0 != expect_rc):
        return fail(f"{cid}: expected rc={expect_rc}, got rc1={rc1} rc0={rc0} se1={se1!r}")
    if rc1 != rc0:
        return fail(f"{cid}: exit code mismatch ON={rc1} OFF={rc0} se1={se1!r} se0={se0!r}")
    if rc1 != 0:
        if error_tag(se1) != error_tag(se0):
            return fail(f"{cid}: error class mismatch ON={error_tag(se1)!r} OFF={error_tag(se0)!r}")
        if os.path.exists(out1):
            return fail(f"{cid}: partial output file left on failure")
        if check_ndjson:
            nrc1, nso1, nse1, _ = run_cli(
                binary, sql, None, rewrite=True, trace=False, fmt="ndjson", extra=extra
            )
            nrc0, nso0, nse0, _ = run_cli(
                binary, sql, None, rewrite=False, trace=False, fmt="ndjson", extra=extra
            )
            if expect_ndjson_rc is not None and (
                nrc1 != expect_ndjson_rc or nrc0 != expect_ndjson_rc
            ):
                return fail(
                    f"{cid}: expected ndjson rc={expect_ndjson_rc}, "
                    f"got {nrc1}/{nrc0} err={nse1!r}"
                )
            if nrc1 != nrc0:
                return fail(f"{cid}: ndjson exit code ON={nrc1} OFF={nrc0} se1={nse1!r} se0={nse0!r}")
            if nrc1 == 0:
                if nso1 != nso0:
                    return fail(f"{cid}: ndjson output mismatch")
            elif error_tag(nse1) != error_tag(nse0):
                return fail(
                    f"{cid}: ndjson error class ON={error_tag(nse1)!r} OFF={error_tag(nse0)!r}"
                )
        return ok()

    t1, t0 = pq.read_table(out1), pq.read_table(out0)
    sig1, sig0 = schema_sig(t1.schema), schema_sig(t0.schema)
    if sig1 != sig0:
        return fail(f"{cid}: parquet schema mismatch ON={sig1} vs OFF={sig0}")
    if t1.to_pylist() != t0.to_pylist():
        return fail(f"{cid}: parquet values/order mismatch (len {len(t1)} vs {len(t0)})")
    for cname in require_nonnull_cols:
        matched = [f for f in sig1 if f[0] == cname]
        if not matched or matched[0][2]:
            return fail(f"{cid}: column {cname!r} expected nullable=False, got {matched}")

    if check_arrow:
        a1, a0 = str(workdir / f"{cid}_on.arrow"), str(workdir / f"{cid}_off.arrow")
        arc1, _, ase1, _ = run_cli(binary, sql, a1, rewrite=True, trace=False, fmt="arrow", extra=extra)
        arc0, _, _, _ = run_cli(binary, sql, a0, rewrite=False, trace=False, fmt="arrow", extra=extra)
        if arc1 != 0 or arc0 != 0:
            return fail(f"{cid}: arrow exit rc={arc1}/{arc0} err={ase1!r}")
        at1, at0 = arrow_read(a1), arrow_read(a0)
        as1, as0 = schema_sig(at1.schema), schema_sig(at0.schema)
        if as1 != as0 or at1.to_pylist() != at0.to_pylist():
            return fail(f"{cid}: arrow schema/rows mismatch ON={as1} vs OFF={as0}")
        for cname in require_nonnull_cols:
            matched = [f for f in as1 if f[0] == cname]
            if not matched or matched[0][2]:
                return fail(f"{cid}: arrow column {cname!r} expected nullable=False, got {matched}")

    if check_ndjson:
        nrc1, nso1, nse1, _ = run_cli(binary, sql, None, rewrite=True, trace=False, fmt="ndjson", extra=extra)
        nrc0, nso0, _, _ = run_cli(binary, sql, None, rewrite=False, trace=False, fmt="ndjson", extra=extra)
        if nrc1 != 0 or nrc0 != 0 or nso1 != nso0:
            return fail(f"{cid}: ndjson mismatch rc={nrc1}/{nrc0} err={nse1!r}")

    return ok()


def reviewer_cases(f: Path):
    t1, a, b, big = str(f / "t1.parquet"), str(f / "a.parquet"), str(f / "b.parquet"), str(f / "big.parquet")
    abc = str(f / "abc.parquet")
    cc = str(f / "case_cols.parquet")
    r4_12 = str(f / "r4_tiny_12rows.parquet")
    r4_ev = str(f / "r4_events.parquet")
    f16, empty = str(f / "r1_f16.parquet"), str(f / "r1_empty.parquet")
    ab = f"(SELECT 'a' AS tag, k, v FROM '{a}' UNION ALL SELECT 'b' AS tag, k, v FROM '{b}') u "
    return [
        # B1: quoted outer & inner aliases across all four rules
        (
            "B1_r1_outer",
            (
                f'SELECT k, rn AS "Rank" FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER '
                f'BY id) AS rn FROM \'{t1}\') s WHERE k = 3 ORDER BY "Rank" LIMIT 5'
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "B1_r1_inner",
            (
                f'SELECT rn, k FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) '
                f'AS "rn" FROM \'{t1}\') s WHERE k = 3 ORDER BY rn LIMIT 5'
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "B1_r2_outer",
            (
                f'SELECT kind AS "order", COUNT(*) AS "Total" FROM (SELECT \'A\' AS tag, kind '
                f'FROM \'{a}\' UNION ALL SELECT \'B\' AS tag, kind FROM \'{b}\') u GROUP BY tag, '
                f'kind ORDER BY tag, "order"'
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            ("Total",),
        ),
        (
            "B1_r3_outer",
            (
                f'SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) AS "Rn" FROM \'{t1}\' '
                f'ORDER BY k, id LIMIT 10'
            ),
            "admit",
            "window_order_prefix_bound",
            0,
            True,
            True,
            (),
        ),
        (
            "B1_r4_outer",
            (
                f'SELECT bkt, COUNT(*) AS "N" FROM (SELECT NTILE(7) OVER (ORDER BY id) AS bkt '
                f'FROM \'{t1}\') s GROUP BY bkt ORDER BY bkt'
            ),
            "admit",
            "count_only_single_partition_ntile",
            0,
            True,
            True,
            ("N",),
        ),
        # B2: Rule 2 tag and non-tag alias shadowing base column
        (
            "B2_tag_shadow",
            (
                f"SELECT kind, COUNT(*) AS n, SUM(v) AS s FROM (SELECT 'A' AS kind, v FROM '{a}' "
                f"UNION ALL SELECT 'B' AS kind, v FROM '{b}') u GROUP BY kind ORDER BY kind"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            ("n",),
        ),
        (
            "B2_expr_shadow",
            (
                f"SELECT tag, k, COUNT(*) AS n FROM (SELECT 'A' AS tag, coalesce(x, 0) AS k FROM "
                f"'{a}' UNION ALL SELECT 'B' AS tag, coalesce(x, 0) AS k FROM '{b}') u GROUP "
                f"BY tag, k ORDER BY tag, k"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            ("n",),
        ),
        # B3: Canonical typed tag comparison & mixed tag literal decline
        (
            "B3_int_zero_pad",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT 1 AS tag, v FROM '{a}' UNION ALL SELECT "
                f"01 AS tag, v FROM '{b}') u GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            0,
            False,
            True,
            (),
        ),
        (
            "B3_neg_zero_pad",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT -1 AS tag, v FROM '{a}' UNION ALL SELECT "
                f"-01 AS tag, v FROM '{b}') u GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            0,
            False,
            True,
            (),
        ),
        (
            "B3_distinct_int_neg",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT -1 AS tag, v FROM '{a}' UNION ALL SELECT "
                f"1 AS tag, v FROM '{b}') u GROUP BY tag ORDER BY tag"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            False,
            True,
            ("n",),
        ),
        (
            "B3_mixed_type_tag",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT 1 AS tag, v FROM '{a}' UNION ALL SELECT "
                f"'1' AS tag, v FROM '{b}') u GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            1,
            False,
            False,
            (),
        ),
        # B4: Unused projections & ORDER BY column binding
        (
            "B4_r2_unused_bad",
            (
                f"SELECT tag, COUNT(*) AS n, MIN(v) AS lo FROM (SELECT 'A' AS tag, v, nosuch "
                f"FROM '{a}' UNION ALL SELECT 'B' AS tag, v, x FROM '{b}') u GROUP BY tag ORDER "
                f"BY tag"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B4_r2_unused_type_mismatch",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT 'A' AS tag, kind AS mix FROM '{a}' UNION "
                f"ALL SELECT 'B' AS tag, x AS mix FROM '{b}') u GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            1,
            False,
            False,
            (),
        ),
        (
            "B4_r4_unused_bad",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT nosuch, NTILE(7) OVER (ORDER BY id) "
                f"AS bkt FROM '{t1}') s GROUP BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B4_r4_order_bad",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(7) OVER (ORDER BY nosuch) AS bkt "
                f"FROM '{t1}') s GROUP BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        # B5: Wide SUM preservation (NDJSON succeeds with i128; Parquet raises AggIntTooWide cleanly on wide branch)
        (
            "B5_wide_sum_ndjson",
            (
                f"SELECT tag, SUM(v) AS s, MIN(v) AS lo FROM (SELECT 'A' AS tag, v FROM '{a}' "
                f"UNION ALL SELECT 'B' AS tag, v FROM '{big}') u GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            1,
            False,
            True,
            (),
        ),
        # Non-blocking: NTILE() OVER () unordered window + WHERE error preservation
        (
            "NB_ntile_empty_over_where",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(9) OVER () AS bkt FROM '{r4_12}' "
                f"WHERE row_id > 0) s GROUP BY bkt"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "NB_ntile_empty_over",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(9) OVER () AS bkt FROM '{r4_12}') "
                f"s GROUP BY bkt"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        # Budget boundary for Rule 4 huge B ledger funding
        (
            "NB_ntile_budget",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(50000000) OVER (ORDER BY row_id) "
                f"AS bkt FROM '{r4_ev}') s GROUP BY bkt ORDER BY bkt"
            ),
            "admit",
            "count_only_single_partition_ntile",
            1,
            False,
            False,
            (),
        ),
        # B7: Exact-case identifier binding across all four rules, quoted refs, case-distinct collisions,
        # and case-insensitive SQL keywords.
        (
            "B7_r1_inner_case_mismatch",
            (
                f"SELECT id, k, rn FROM (SELECT id, K, row_number() OVER (PARTITION BY K ORDER BY id) "
                f"AS rn FROM '{t1}') s WHERE k = 3 ORDER BY rn LIMIT 5"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r1_outer_case_mismatch",
            (
                f"SELECT k, rn FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}') s WHERE K = 3 ORDER BY rn LIMIT 5"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r1_order_unaliased_case",
            (
                f"SELECT k, rn FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}') s WHERE k = 3 ORDER BY K, rn LIMIT 5"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r1_order_expr_alias",
            (
                f'SELECT k, rn AS "Rank" FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) '
                f'AS rn FROM \'{t1}\') s WHERE k = 3 ORDER BY "Rank" + 1 LIMIT 5'
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r1_case_distinct_admit",
            (
                f'SeLeCt "K", rn FrOm (sElEcT "K", RoW_NuMbEr() oVeR (PaRtItIoN bY "K" OrDeR bY "ID") '
                f'aS rn FrOm \'{cc}\') s WhErE "K" = 102 OrDeR bY rn LiMiT 5'
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "B7_r2_outer_tag_case",
            (
                f"SELECT TAG, COUNT(*) AS n FROM (SELECT 'A' AS Tag, v FROM '{a}' UNION ALL "
                f"SELECT 'B' AS tAG, v FROM '{b}') u GROUP BY TAG ORDER BY TAG"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r2_branch_col_case",
            (
                f"SELECT Tag, SUM(V) AS s FROM (SELECT 'A' AS Tag, V FROM '{a}' UNION ALL "
                f"SELECT 'B' AS tAG, v FROM '{b}') u GROUP BY Tag ORDER BY Tag"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r2_branch_where_case",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT 'A' AS tag, v FROM '{a}' WHERE K < 3 "
                f"UNION ALL SELECT 'B' AS tag, v FROM '{b}') u GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r2_branch1_dup_case",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT 'A' AS tag, v FROM '{a}' UNION ALL "
                f"SELECT 'B' AS tAG, v AS tag FROM '{b}') u GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r2_case_distinct_admit",
            (
                f"SeLeCt Tag, SuM(V) aS s, CoUnT(*) aS n FrOm (sElEcT 'A' aS Tag, V FrOm '{cc}' "
                f"UnIoN aLl sElEcT 'B' aS tAG, V FrOm '{cc}') u GrOuP bY Tag OrDeR bY Tag"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            ("n",),
        ),
        (
            "B7_r2_order_alias_case_collision",
            (
                f'SELECT "src" AS "Order", SUM("Mixed Case") AS s_out, COUNT(*) AS plain_al FROM '
                f'(SELECT -1 AS "src", "order", "Mixed Case" FROM \'{f / "reserved.parquet"}\' '
                f'UNION ALL SELECT 1 AS "src", "order", "Mixed Case" FROM \'{f / "reserved.parquet"}\') u '
                f'GROUP BY "src", "order" ORDER BY "Order", "order"'
            ),
            "decline",
            None,
            0,
            False,
            True,
            (),
        ),
        (
            "B7_r3_quoted_case_mismatch",
            (
                f'SELECT "K", row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM \'{t1}\' '
                f'ORDER BY "K", id LIMIT 5'
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r3_bare_order_case",
            (
                f"SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM '{t1}' "
                f"ORDER BY k, ID LIMIT 5"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r3_wrapped_order_case",
            (
                f"SELECT k, rn FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}') s ORDER BY K, rn LIMIT 5"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r3_case_distinct_order_collision",
            (
                f"SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM '{cc}' "
                f"ORDER BY K, id LIMIT 5"
            ),
            "decline",
            None,
            0,
            False,
            True,
            (),
        ),
        (
            "B7_r3_case_distinct_admit",
            (
                f'SeLeCt "K", RoW_NuMbEr() oVeR (PaRtItIoN bY "K" OrDeR bY "ID") aS rn '
                f'FrOm \'{cc}\' OrDeR bY "K", "ID" LiMiT 5'
            ),
            "admit",
            "window_order_prefix_bound",
            0,
            True,
            True,
            (),
        ),
        (
            "B7_r4_inner_order_case",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(3) OVER (ORDER BY ID) AS bkt "
                f"FROM '{t1}') s GROUP BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r4_outer_groupby_case",
            (
                f"SELECT BKT, COUNT(*) AS n FROM (SELECT NTILE(3) OVER (ORDER BY id) AS bkt "
                f"FROM '{t1}') s GROUP BY BKT ORDER BY BKT"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r4_outer_where_case",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(3) OVER (ORDER BY id) AS bkt "
                f"FROM '{t1}') s WHERE BKT <= 2 GROUP BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r4_inner_dup_case",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT k, K, NTILE(3) OVER (ORDER BY id) AS bkt "
                f"FROM '{cc}') s GROUP BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r4_case_distinct_admit",
            (
                f'SeLeCt bkt, CoUnT(*) aS n FrOm (sElEcT NtIlE(4) oVeR (OrDeR bY "ID") aS bkt '
                f'FrOm \'{cc}\') s GrOuP bY bkt OrDeR bY bkt'
            ),
            "admit",
            "count_only_single_partition_ntile",
            0,
            True,
            True,
            ("n",),
        ),
        (
            "B7_qual_quoted_subalias",
            (
                f'SELECT "T".k, rn FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) '
                f'AS rn FROM \'{t1}\') AS "T" WHERE "T".k = 3 ORDER BY rn LIMIT 5'
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "B7_qual_r3_unaliased",
            (
                f"SELECT t.k, row_number() OVER (PARTITION BY t.k ORDER BY t.id) AS rn "
                f"FROM '{t1}' AS t ORDER BY t.k, t.id LIMIT 5"
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        (
            "B7_r3_escaped_quote_order",
            (
                f'SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) AS "x""q" '
                f'FROM \'{t1}\' ORDER BY k, "x""q" LIMIT 5'
            ),
            "decline",
            None,
            2,
            False,
            False,
            (),
        ),
        # Rule 2 tag-hoist & per-branch ORDER BY ... LIMIT pushdown (tag-only, multi-key, empty/filtered, unpushable)
        (
            "R2_tag_only_having_count",
            (
                f"WITH u AS (SELECT 'a' AS src, v FROM '{a}' UNION ALL SELECT 'b' AS src, v FROM '{b}') "
                f"SELECT src, count(*) AS n FROM u GROUP BY src HAVING count(*) > 200 ORDER BY src"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R2_tag_only_no_count_empty_filter",
            (
                f"WITH u AS (SELECT 'a' AS src, v FROM '{a}' WHERE x < 0 UNION ALL "
                f"SELECT 'b' AS src, v FROM '{b}' WHERE x < 5) "
                f"SELECT src, sum(v) AS s, max(v) AS hi FROM u GROUP BY src ORDER BY src"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            (),
        ),
        (
            "R2_multikey_limit_pushdown",
            (
                f"WITH u AS (SELECT 'a' AS src, k, v FROM '{a}' UNION ALL SELECT 'b' AS src, k, v FROM '{b}') "
                f"SELECT src, k, count(*) AS n, sum(v) AS s FROM u GROUP BY src, k "
                f"ORDER BY s DESC, src, k LIMIT 6 OFFSET 2"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R2_multikey_count_topk_decline",
            (
                f"WITH u AS (SELECT 'a' AS src, k, v FROM '{a}' UNION ALL SELECT 'b' AS src, k, v FROM '{b}') "
                f"SELECT src, k, count(*) AS n, max(v) AS hi FROM u GROUP BY src, k "
                f"ORDER BY n DESC, src, k LIMIT 6 OFFSET 2"
            ),
            "decline",
            None,
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R2_multikey_limit_zero",
            (
                f"WITH u AS (SELECT 1 AS src, k, v FROM '{a}' UNION ALL SELECT 2 AS src, k, v FROM '{b}') "
                f"SELECT src, k, count(*) AS n, sum(v) AS s FROM u GROUP BY src, k "
                f"ORDER BY s DESC, src ASC, k ASC LIMIT 0"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R2_multikey_having_limit_pushdown",
            (
                f"WITH u AS (SELECT 'a' AS src, k, v FROM '{a}' UNION ALL SELECT 'b' AS src, k, v FROM '{b}') "
                f"SELECT src, k, count(*) AS n FROM u GROUP BY src, k HAVING count(*) > 5 "
                f"ORDER BY n DESC, src, k LIMIT 5"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R2_multikey_unpushable_limit_tag_having",
            (
                f"WITH u AS (SELECT 'a' AS src, k, v FROM '{a}' UNION ALL SELECT 'b' AS src, k, v FROM '{b}') "
                f"SELECT src, k, count(*) AS n FROM u GROUP BY src, k HAVING src = 'a' AND count(*) > 5 "
                f"ORDER BY n DESC, src, k LIMIT 5"
            ),
            "decline",
            None,
            0,
            True,
            True,
            ("n",),
        ),
        # Rule 7: COUNT(*) over single-column SELECT DISTINCT -> COUNT(DISTINCT k)
        (
            "R7_cd_derived_aliased",
            f"SELECT count(*) AS n FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}')",
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R7_cd_unaliased_lower",
            f"SELECT count(*) FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}')",
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            ("count",),
        ),
        (
            "R7_cd_unaliased_upper",
            f"SELECT COUNT(*) FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}')",
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            ("COUNT",),
        ),
        (
            "R7_cd_unaliased_mixed_space",
            f"SELECT Count( * ) FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}')",
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            ("Count",),
        ),
        (
            "R7_cd_cte_with_where",
            (
                f"WITH d AS (SELECT DISTINCT alpha_grp FROM '{f / 'r2_feed_alpha.parquet'}' WHERE alpha_flag < 50) "
                f'SELECT count(*) AS "DistinctCnt" FROM d'
            ),
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            ("DistinctCnt",),
        ),
        (
            "R7_cd_empty_file",
            f"SELECT count(*) AS n FROM (SELECT DISTINCT gamma_n FROM '{f / 'r2_feed_empty.parquet'}')",
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R7_cd_decline_mixed_null",
            f"SELECT count(*) AS n FROM (SELECT DISTINCT alpha_i64 FROM '{f / 'r2_feed_alpha.parquet'}')",
            "decline",
            None,
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R7_cd_decline_allnull",
            f"SELECT count(*) AS n FROM (SELECT DISTINCT beta_qty FROM '{f / 'r2_feed_allnull.parquet'}')",
            "decline",
            None,
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R7_cd_decline_multi_col",
            f"SELECT count(*) AS n FROM (SELECT DISTINCT alpha_grp, alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}')",
            "decline",
            None,
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R7_cd_decline_outer_where",
            (
                f"SELECT count(*) AS n FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}') s "
                f"WHERE alpha_flag > 10"
            ),
            "decline",
            None,
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R7_cd_decline_outer_having",
            (
                f"SELECT count(*) AS n FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}') "
                f"HAVING count(*) > 0"
            ),
            "decline",
            None,
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R7_cd_decline_outer_group_by",
            (
                f"SELECT alpha_flag, count(*) AS n FROM "
                f"(SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}') GROUP BY alpha_flag"
            ),
            "decline",
            None,
            0,
            True,
            True,
            ("n",),
        ),
        (
            "R7_cd_decline_outer_limit",
            f"SELECT count(*) AS n FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}') LIMIT 0",
            "decline",
            None,
            0,
            True,
            True,
            ("n",),
        ),
        # Rule 7 plans from the user's own nodes: an alias names the column by its text, whatever its delimiters, as with
        # the rewrites off (P1-1), a literal keeps its token instead of printing as inf (P0-5), and a column-free
        # constant-false WHERE still filters (P0-6).
        (
            "R7_cd_alias_bracket",
            f"SELECT count(*) AS [n] FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}')",
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            (),
        ),
        (
            "R7_cd_alias_backtick",
            f"SELECT count(*) AS `n` FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}')",
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            (),
        ),
        (
            "R7_cd_alias_single_quoted",
            f"SELECT count(*) AS 'n' FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}')",
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            (),
        ),
        (
            "R7_cd_where_1e309",
            (
                f"SELECT count(*) AS n FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}' "
                f"WHERE alpha_f64 > -1e309)"
            ),
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            (),
        ),
        (
            "R7_cd_where_const_false",
            f"SELECT count(*) AS n FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}' WHERE 1 = 2)",
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            (),
        ),
        (
            "R7_cd_where_const_false_str",
            (
                f"SELECT count(*) AS n FROM (SELECT DISTINCT alpha_flag FROM '{f / 'r2_feed_alpha.parquet'}' "
                f"WHERE 'a' = 'b')"
            ),
            "admit",
            "count_distinct_fold",
            0,
            True,
            True,
            (),
        ),
        # Rule 1 top-level QUALIFY partition-constant predicate pushdown (admits + declines)
        (
            "R1_qualify_avg_and_range",
            (
                f"SELECT k, v, avg(v) OVER (PARTITION BY k) AS mean_v, "
                f"row_number() OVER (PARTITION BY k ORDER BY f DESC, id ASC) AS rn "
                f"FROM '{t1}' QUALIFY rn = 1 AND k < 4 ORDER BY k ASC"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1_qualify_in_and_mod",
            (
                f"SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY id ASC) AS rn "
                f"FROM '{t1}' QUALIFY rn <= 2 AND k IN (1, 2, 3, 7) AND k % 3 = 1 ORDER BY k, rn"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1_qualify_inline_win_null_or",
            (
                f"SELECT kn, v, id FROM '{t1}' "
                f"QUALIFY row_number() OVER (PARTITION BY kn ORDER BY v DESC NULLS LAST, id) <= 2 "
                f"AND (kn IS NULL OR kn = 1) ORDER BY kn NULLS FIRST, id"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1_qualify_all_pushed_no_residual",
            (
                f"SELECT k, id, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}' WHERE id < 500 QUALIFY k = 2 ORDER BY id"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1_qualify_decline_col_over_alias",
            (
                f"SELECT k AS x, id, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}' QUALIFY rn = 1 AND x > 0 ORDER BY id"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R1_qualify_decline_unpart",
            (
                f"SELECT k, id, row_number() OVER (ORDER BY id) AS rn "
                f"FROM '{t1}' QUALIFY rn <= 3 AND k = 1 ORDER BY id"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R1_qualify_decline_fault_reorder",
            (
                f"SELECT tenant_shard, row_seq, row_number() OVER (PARTITION BY tenant_shard ORDER BY row_seq) AS rn "
                f"FROM '{f / 'r1_fault.parquet'}' QUALIFY tenant_shard = 7 AND 1000 // zero_denom > 0 ORDER BY row_seq"
            ),
            "decline",
            None,
            1,
            False,
            False,
            (),
        ),
        # Rules 1/1Q unparse the user's own nodes: ORDER BY keeps its names (P0-3a/b/c), a literal its token (P0-5).
        # A FLOAT16 or computed partition key stays above the windows (P2-2, P2-3a); an ill-typed lag default
        # declines (P2-6).
        (
            "R1_P0_3a_alias_swap",
            (
                f"SELECT k AS v, v AS k, rn FROM (SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}') s WHERE k >= 2 ORDER BY k, rn LIMIT 5"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1_P0_3b_qualified_order",
            (
                f"SELECT id AS k, v, rn FROM (SELECT id, k, v, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}') s WHERE k >= 2 ORDER BY s.k, rn LIMIT 5"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1Q_P0_3c_alias_swap",
            (
                f"SELECT k AS v, v AS k, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}' QUALIFY k >= 2 AND rn <= 2 ORDER BY k, rn LIMIT 5"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1Q_alias_inlined_into_where",
            (
                f"SELECT k AS kk, id, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}' QUALIFY kk = 3 AND rn <= 2 ORDER BY id"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1_P0_5_literal_token",
            (
                f"SELECT f, rn FROM (SELECT f, row_number() OVER (PARTITION BY f ORDER BY id) AS rn "
                f"FROM '{t1}') s WHERE f < 1e309 AND rn = 1 ORDER BY f"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1_cte_or_where",
            (
                f"WITH w AS (SELECT k, id, row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM '{t1}' "
                f"WHERE id < 100 OR id > 1900) SELECT k, id, rn FROM w WHERE (k = 1 OR k = 2) AND rn <= 3 ORDER BY id"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1_P2_2_float16",
            (
                f"SELECT h, rn FROM (SELECT h, row_number() OVER (PARTITION BY h ORDER BY id) AS rn "
                f"FROM '{f16}') s WHERE h > 0 ORDER BY h, rn"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R1Q_P2_2_float16",
            (
                f"SELECT h, id, row_number() OVER (PARTITION BY h ORDER BY id) AS rn "
                f"FROM '{f16}' QUALIFY h > 0 AND rn = 1 ORDER BY h"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R1_P2_3a_computed_partition",
            (
                f"SELECT p, rn FROM (SELECT k % 3 AS p, row_number() OVER (PARTITION BY k % 3 ORDER BY id) AS rn "
                f"FROM '{t1}') s WHERE p BETWEEN 0 AND 1 ORDER BY p, rn LIMIT 5"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R1_P2_6_lag_default",
            (
                f"SELECT k, lg FROM (SELECT k, lag(id, 1, 'bad') OVER (PARTITION BY k ORDER BY id) AS lg "
                f"FROM '{t1}') s WHERE k = 9999"
            ),
            "decline",
            None,
            None,
            False,
            True,
            (),
        ),
        (
            "R1Q_P2_6_lag_default",
            (
                f"SELECT k, lag(id, 1, 'bad') OVER (PARTITION BY k ORDER BY id) AS lg "
                f"FROM '{t1}' QUALIFY k = 9999"
            ),
            "decline",
            None,
            None,
            False,
            True,
            (),
        ),
        (
            "R1_lag_default_fits",
            (
                f"SELECT k, lg FROM (SELECT k, id, lag(x, 1, -5) OVER (PARTITION BY k ORDER BY id) AS lg "
                f"FROM '{t1}') s WHERE k = 3 ORDER BY id LIMIT 10"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R1_lag_default_out_of_range",
            (
                f"SELECT k, lg FROM (SELECT k, lag(x, 1, 3000000000) OVER (PARTITION BY k ORDER BY id) AS lg "
                f"FROM '{t1}') s WHERE k = 9999"
            ),
            "decline",
            None,
            None,
            False,
            True,
            (),
        ),
        # Rule 2 from the user's nodes: a filter on the tag runs over the union (P0-1, P2-3b). It declines an int/float
        # union (P0-2), FLOAT16 (P2-2), a computed filter column (P2-3b), mixed repetition or bytes against strings
        # (P2-7), a column-free branch filter, and a NULL-literal item (left to the baseline until the engine's fix).
        (
            "R2_P0_1_tag_where_multikey",
            (
                f"SELECT tag, k, COUNT(*) AS n FROM "
                f"{ab}"
                f"WHERE tag = 'b' GROUP BY tag, k ORDER BY tag, k"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            (),
        ),
        (
            "R2_P0_1_tag_and_pushed_where",
            (
                f"SELECT tag, COUNT(*) AS n, SUM(v) AS s FROM "
                f"{ab}"
                f"WHERE tag <> 'a' AND k > 1 GROUP BY tag ORDER BY tag"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            (),
        ),
        (
            "R2_P2_3b_tag_in",
            (
                f"SELECT tag, COUNT(*) AS n FROM "
                f"{ab}"
                f"WHERE tag IN ('a', 'c') GROUP BY tag ORDER BY tag"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            (),
        ),
        (
            "R2_order_alias_swap",
            (
                f"SELECT tag AS k, k AS tag, COUNT(*) AS n FROM "
                f"{ab}"
                f"GROUP BY tag, k ORDER BY k, tag, n"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            (),
        ),
        (
            "R2_P2_4_unary_plus",
            (
                f"SELECT tag, k, SUM(v) AS s FROM "
                f"{ab}"
                f"WHERE k > +1 GROUP BY tag, k ORDER BY tag, k"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            (),
        ),
        (
            "R2_P0_1_branch_constant_filter",
            (
                f"SELECT tag, k, COUNT(*) AS n FROM (SELECT 'a' AS tag, k FROM '{a}' WHERE 1 = 2 "
                f"UNION ALL SELECT 'b' AS tag, k FROM '{b}') u GROUP BY tag, k ORDER BY tag, k"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R2_P0_2_int_float",
            (
                f"SELECT tag, x, COUNT(*) AS n FROM (SELECT 'a' AS tag, k AS x FROM '{a}' "
                f"UNION ALL SELECT 'b' AS tag, f AS x FROM '{t1}') u GROUP BY tag, x ORDER BY tag, x"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R2_P2_3b_computed_filter_column",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT 'a' AS tag, k % 3 AS p FROM '{a}' "
                f"UNION ALL SELECT 'b' AS tag, k AS p FROM '{b}') u WHERE p BETWEEN 0 AND 1 GROUP BY tag ORDER BY tag"
            ),
            "admit",
            "group_key_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        (
            "R2_P2_2_float16",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT 'a' AS tag, h FROM '{f16}' "
                f"UNION ALL SELECT 'b' AS tag, h FROM '{f16}') u WHERE h > 0 GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R2_P2_7_required_vs_optional",
            (
                f"SELECT tag, COUNT(*) AS n, MIN(s) AS lo FROM (SELECT 'a' AS tag, s_req AS s FROM '{f16}' "
                f"UNION ALL SELECT 'b' AS tag, kind AS s FROM '{t1}') u GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            None,
            False,
            True,
            (),
        ),
        (
            "R2_P2_7_bytes_vs_string",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT 'a' AS tag, bin AS s FROM '{f16}' "
                f"UNION ALL SELECT 'b' AS tag, s_req AS s FROM '{f16}') u GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            None,
            False,
            True,
            (),
        ),
        (
            "R2_null_literal_item",
            (
                f"SELECT tag, COUNT(*) AS n FROM (SELECT 'a' AS tag, v FROM '{a}' "
                f"UNION ALL SELECT 'b' AS tag, NULL AS v FROM '{b}') u GROUP BY tag ORDER BY tag"
            ),
            "decline",
            None,
            None,
            False,
            True,
            (),
        ),
        (
            "R2_first_branch_empty",
            (
                f"SELECT tag, COUNT(*) AS n, MAX(s) AS hi FROM (SELECT 'e' AS tag, row_seq AS s FROM '{empty}' "
                f"UNION ALL SELECT 'a' AS tag, k AS s FROM '{a}' UNION ALL SELECT 'b' AS tag, k AS s FROM '{b}') u "
                f"WHERE s > 1 GROUP BY tag ORDER BY tag"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
            0,
            True,
            True,
            (),
        ),
        (
            "R1Q_computed_alias_between_stays",
            (
                f"SELECT k % 3 AS p, id, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}' QUALIFY p BETWEEN 0 AND 1 AND k = 2 AND rn = 1 ORDER BY id"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
            0,
            True,
            True,
            (),
        ),
        # Rules 3 and 4: a NUL cutoff runs unrewritten (P2-1); an unordered (P0-4) or framed (P2-5) NTILE and a prefix
        # of half the rows or more (LE10) decline.
        (
            "R3_P2_1_nul_cutoff_runs_unrewritten",
            (
                f"SELECT s_nul, id, row_number() OVER (PARTITION BY s_nul ORDER BY id) AS rn "
                f"FROM '{f16}' ORDER BY s_nul, id LIMIT 3"
            ),
            "admit",
            "window_order_prefix_bound",
            0,
            True,
            True,
            (),
        ),
        (
            "R3_LE10_half_table_prefix",
            (
                f"SELECT k, id, row_number() OVER (PARTITION BY k ORDER BY id) AS rn "
                f"FROM '{t1}' ORDER BY k, id LIMIT 10 OFFSET 990"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R4_P0_4_unordered_groups",
            (
                f"SELECT bkt, COUNT(*) AS n "
                f"FROM (SELECT ntile(4) OVER (ORDER BY id) AS bkt FROM '{t1}') s "
                f"GROUP BY bkt LIMIT 2 OFFSET 1"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R4_P2_5_ntile_frame",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT ntile(4) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING "
                f"AND CURRENT ROW) AS bkt FROM '{t1}') s GROUP BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
            None,
            False,
            True,
            (),
        ),
        # Rules 3 and 4 from the user's nodes: ORDER BY reads the user's own names (P0-3d, P0-3e).
        (
            "R3_P0_3d_alias_swap",
            (
                f"SELECT id AS k, k AS id, row_number() OVER (PARTITION BY id ORDER BY k) AS rn "
                f"FROM '{t1}' ORDER BY k, rn LIMIT 5"
            ),
            "admit",
            "window_order_prefix_bound",
            0,
            True,
            True,
            (),
        ),
        (
            "R4_P0_3e_synthetic_aliases",
            (
                f"SELECT bkt AS \"__zpq_cnt\", COUNT(*) AS \"__zpq_bkt\" "
                f"FROM (SELECT ntile(4) OVER (ORDER BY id) AS bkt FROM '{t1}') s "
                f"GROUP BY bkt ORDER BY \"__zpq_cnt\" DESC LIMIT 2"
            ),
            "admit",
            "count_only_single_partition_ntile",
            0,
            True,
            True,
            (),
        ),
        # Rules 5/6 name an unaliased outer column by a delimited alias: a `"` in the name doubles.
        (
            "R56_quote_in_inlined_name",
            f'SELECT "x""y", v FROM (SELECT k AS "x""y", v FROM \'{t1}\') s ORDER BY 1, 2 LIMIT 5',
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        # Rules 5/6: targets + reviewer Findings 1, 2, 3 differential repros
        (
            "R56_sort_all_int",
            f"SELECT count(*), sum(x) FROM (SELECT id * 1 AS x FROM '{t1}' ORDER BY k)",
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        (
            "R56_agg_of_proj",
            f"SELECT count(*), sum(a) FROM (SELECT f * 2 + f AS a FROM '{t1}' WHERE k < 5)",
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        (
            "R56_cte_proj_grouped",
            (
                f"WITH p AS (SELECT k AS g, f * 2 AS val FROM '{t1}') "
                f"SELECT g, count(*) AS n, sum(val) AS s FROM p GROUP BY g ORDER BY g"
            ),
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        (
            "R56_cte_proj_grouped_unaliased_agg_decline",
            (
                f"WITH p AS (SELECT k AS g, f * 2 AS val FROM '{t1}') "
                f"SELECT g, count(*), sum(val) FROM p GROUP BY g ORDER BY g"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        # Finding 1 (P0): outer alias matching a different source column must decline (avoid ORDER BY capture)
        (
            "R56_F1_alias_capture_order",
            f"SELECT x AS b, y FROM (SELECT a AS x, b AS y FROM '{abc}') ORDER BY y LIMIT 6",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_F1_alias_capture_grouped",
            f"SELECT x AS b, y FROM (SELECT a AS x, b AS y FROM '{abc}') GROUP BY x, y ORDER BY y",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_F1_alias_capture_swapped",
            f"SELECT y AS a, x AS b FROM (SELECT a AS x, b AS y FROM '{abc}') ORDER BY x, y",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        # Finding 2 (P0): verbatim decimal literals and exponent refusal parity through Rule 6
        (
            "R56_F2_lit_150",
            f"SELECT c FROM (SELECT 1.50 AS c FROM '{t1}') LIMIT 2",
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        (
            "R56_F2_lit_long_decimal",
            f"SELECT c FROM (SELECT 12345678901234567890.123 AS c FROM '{t1}') LIMIT 2",
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        (
            "R56_F2_lit_neg010",
            f"SELECT c FROM (SELECT -0.10 AS c FROM '{t1}') LIMIT 2",
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        # The plan keeps the user's `1e10` token, so it answers as the staged query does: an exponent literal is a DOUBLE
        # (it was refused while the expression binder knew no exponent).
        (
            "R56_F2_lit_1e10",
            f"SELECT c FROM (SELECT 1e10 AS c FROM '{t1}') LIMIT 2",
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        # Finding 3 (P1): unread overflowing decimal projection must decline and preserve baseline error
        (
            "R56_F3_unread_decimal_overflow",
            f"SELECT count(*) AS n FROM (SELECT x, v * 99999999999999999999.9 AS q FROM '{big}')",
            "decline",
            None,
            1,
            False,
            False,
            (),
        ),
        # S3.4 review: shapes the engine folds only over a staged column, and the divide/constant guards.
        (
            "R56_acd_computed",
            f"SELECT approx_count_distinct(g) AS n FROM (SELECT k * 2 AS g FROM '{t1}')",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_acd_case",
            f"SELECT approx_count_distinct(g) AS n FROM (SELECT CASE WHEN k > 2 THEN 1 ELSE 0 END AS g FROM '{t1}')",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_postagg_min",
            f"SELECT min(x) + 1 AS s FROM (SELECT CASE WHEN k > 2 THEN 1 ELSE 0 END AS x FROM '{t1}')",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_postagg_max",
            f"SELECT max(x) + 1 AS s FROM (SELECT CASE WHEN k > 2 THEN 1 ELSE 0 END AS x FROM '{t1}')",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_postagg_min_grouped",
            (
                f"SELECT k, min(x) + 1 AS s FROM (SELECT k, CASE WHEN k > 2 THEN 1 ELSE 0 END AS x "
                f"FROM '{t1}') GROUP BY k ORDER BY k"
            ),
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_div_slash",
            f"SELECT sum(q) AS s FROM (SELECT v / (x + 100) AS q FROM '{t1}')",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_div_intdiv",
            f"SELECT sum(q) AS s FROM (SELECT v // 7 AS q FROM '{t1}')",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_div_mod",
            f"SELECT sum(q) AS s FROM (SELECT v % 7 AS q FROM '{t1}')",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_const_having",
            f"SELECT sum(c) AS s FROM (SELECT 1.50 AS c, k FROM '{t1}') HAVING count(k) > 0",
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        (
            "R56_alias_delims",
            f"SELECT k AS [grp], sum(v) AS `tot`, count(*) AS 'cnt' FROM (SELECT k, v FROM '{t1}') GROUP BY k ORDER BY k",
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        (
            "R56_div_in_literal",
            f"SELECT id, tag, pct, kw FROM (SELECT id, 'a/b' AS tag, '100%' AS pct, 'intdiv' AS kw FROM '{t1}') ORDER BY id LIMIT 10",
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
        # Negative controls: float sum under inner ORDER BY, inner LIMIT, FILTER
        (
            "R56_NEG_float_sum_ordered",
            f"SELECT sum(f) AS s FROM (SELECT f FROM '{t1}' ORDER BY id)",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        (
            "R56_NEG_inner_limit",
            f"SELECT count(*), sum(x) FROM (SELECT id * 1 AS x FROM '{t1}' ORDER BY k LIMIT 50)",
            "decline",
            None,
            0,
            True,
            True,
            (),
        ),
        # A FILTER clause is a node like any other: its column is substituted with the rest.
        (
            "R56_filter_clause",
            f"SELECT count(*) FILTER (WHERE g > 3) AS n FROM (SELECT k AS g FROM '{t1}')",
            "admit",
            "inline_projection_derived_table",
            0,
            True,
            True,
            (),
        ),
    ]


def portable_61_plus_3_cases(f: Path):
    fx = str(f)
    cases = [
        # Rule 1 (5 admits + 8 controls)
        (
            "R1_POS_01",
            (
                f"SELECT rn, part_cnt, gross_val, org_bucket, seq_key FROM (SELECT tenant_shard "
                f"AS org_bucket, payload_amt AS gross_val, row_seq AS seq_key, row_number() OVER "
                f"(PARTITION BY tenant_shard ORDER BY row_seq) AS rn, count(*) OVER (PARTITION "
                f"BY tenant_shard) AS part_cnt FROM '{fx}/r1_telemetry.parquet') AS win_sub WHERE "
                f"org_bucket = 17 OR org_bucket = 42 ORDER BY seq_key LIMIT 200"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
        ),
        (
            "R1_POS_02",
            (
                f"SELECT geo_area, tier_lvl, amt, seq_id, rn, geo_n FROM (SELECT region_code "
                f"AS geo_area, acct_tier AS tier_lvl, amount_f64 AS amt, posted_seq AS seq_id, "
                f"row_number() OVER (PARTITION BY region_code, acct_tier ORDER BY amount_f64 "
                f"DESC NULLS LAST, posted_seq) AS rn, count(*) OVER (PARTITION BY region_code) "
                f"AS geo_n FROM '{fx}/r1_ledger.parquet') AS ledger_w WHERE geo_area IN ('reg_01', "
                f"'reg_05', 'reg_10', 'reg_20', 'reg_30') AND rn <= 5 ORDER BY geo_area, tier_lvl, "
                f"rn LIMIT 300"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
        ),
        (
            "R1_POS_03",
            (
                f"SELECT prev_val, rk, pid, zone_tag, val FROM (SELECT region_code AS zone_tag, "
                f"amount_f64 AS val, posted_seq AS pid, rank() OVER (PARTITION BY region_code "
                f"ORDER BY amount_f64 ASC NULLS FIRST) AS rk, lag(amount_f64, 1) OVER (PARTITION "
                f"BY region_code ORDER BY posted_seq) AS prev_val FROM '{fx}/r1_ledger.parquet') "
                f"AS null_part_w WHERE zone_tag IS NULL ORDER BY pid LIMIT 250"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
        ),
        (
            "R1_POS_04a",
            (
                f"SELECT seq_key, org_bucket, rn FROM (SELECT tenant_shard AS org_bucket, row_seq "
                f"AS seq_key, row_number() OVER (PARTITION BY tenant_shard ORDER BY row_seq) "
                f"AS rn FROM '{fx}/r1_telemetry.parquet') AS s WHERE org_bucket = 999999 ORDER "
                f"BY seq_key"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
        ),
        (
            "R1_POS_04b",
            (
                f"SELECT seq_key, org_bucket, rn FROM (SELECT tenant_shard AS org_bucket, row_seq "
                f"AS seq_key, row_number() OVER (PARTITION BY tenant_shard ORDER BY row_seq) "
                f"AS rn FROM '{fx}/r1_empty.parquet') AS s WHERE org_bucket = 17 ORDER BY seq_key"
            ),
            "admit",
            "window_partition_constant_predicate_pushdown",
        ),
        (
            "R1_NEG_01",
            (
                f"SELECT seq_key, org_bucket, rn, rk_reg FROM (SELECT tenant_shard AS org_bucket, "
                f"region_id AS reg_key, row_seq AS seq_key, row_number() OVER (PARTITION BY tenant_shard "
                f"ORDER BY row_seq) AS rn, rank() OVER (PARTITION BY region_id ORDER BY payload_amt "
                f"DESC NULLS LAST) AS rk_reg FROM '{fx}/r1_telemetry.parquet') AS s WHERE org_bucket "
                f"= 17 ORDER BY seq_key LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R1_NEG_02",
            (
                f"SELECT seq_key, org_bucket, rn_part, rn_global FROM (SELECT tenant_shard AS "
                f"org_bucket, row_seq AS seq_key, row_number() OVER (PARTITION BY tenant_shard "
                f"ORDER BY row_seq) AS rn_part, row_number() OVER (ORDER BY row_seq) AS rn_global "
                f"FROM '{fx}/r1_telemetry.parquet') AS s WHERE org_bucket = 17 ORDER BY seq_key "
                f"LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R1_NEG_03",
            (
                f"SELECT seq_key, org_bucket, rn FROM (SELECT tenant_shard AS org_bucket, row_seq "
                f"AS seq_key, row_number() OVER (PARTITION BY tenant_shard ORDER BY row_seq) "
                f"AS rn FROM '{fx}/r1_telemetry.parquet') AS s WHERE rn <= 2 ORDER BY seq_key "
                f"LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R1_NEG_04",
            (
                f"SELECT seq_key, org_bucket, aux_renamed, rn FROM (SELECT tenant_shard AS org_bucket, "
                f"aux_code AS aux_renamed, row_seq AS seq_key, row_number() OVER (PARTITION BY "
                f"tenant_shard ORDER BY row_seq) AS rn FROM '{fx}/r1_telemetry.parquet') AS s "
                f"WHERE aux_renamed = 'vip' ORDER BY seq_key LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R1_NEG_05",
            (
                f"SELECT seq_key, org_bucket, aux_renamed, rn FROM (SELECT tenant_shard AS org_bucket, "
                f"aux_code AS aux_renamed, row_seq AS seq_key, row_number() OVER (PARTITION BY "
                f"tenant_shard ORDER BY row_seq) AS rn FROM '{fx}/r1_telemetry.parquet') AS s "
                f"WHERE org_bucket = 17 OR aux_renamed = 'vip' ORDER BY seq_key LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R1_NEG_08",
            (
                f"SELECT seq_key, org_bucket, rn FROM (SELECT tenant_shard AS org_bucket, row_seq "
                f"AS seq_key, row_number() OVER (PARTITION BY tenant_shard ORDER BY row_seq) "
                f"AS rn FROM '{fx}/r1_telemetry.parquet' LIMIT 5000) AS s WHERE org_bucket = "
                f"17 ORDER BY seq_key"
            ),
            "decline",
            None,
        ),
        # Rule 2 (5 admits + 9 controls)
        (
            "R2_POS_01",
            (
                f"SELECT SUM(m_dec) AS total_dec, COUNT(*) AS row_cnt, MIN(m_f64) AS min_f, MAX(m_i64) "
                f"AS max_i, COUNT(m_i64) AS nn_i, grp_key AS bucket_out, src_tag AS feed_out "
                f"FROM (SELECT 'feed_a' AS src_tag, alpha_grp AS grp_key, alpha_i64 AS m_i64, "
                f"alpha_dec AS m_dec, alpha_f64 AS m_f64 FROM '{fx}/r2_feed_alpha.parquet' UNION "
                f"ALL SELECT 'feed_b' AS src_tag, beta_bucket AS grp_key, beta_qty AS m_i64, "
                f"beta_dec AS m_dec, beta_amt AS m_f64 FROM '{fx}/r2_feed_beta.parquet' UNION "
                f"ALL SELECT 'feed_c' AS src_tag, gamma_key AS grp_key, gamma_n AS m_i64, gamma_dec "
                f"AS m_dec, gamma_val AS m_f64 FROM '{fx}/r2_feed_gamma.parquet') AS u GROUP "
                f"BY src_tag, grp_key ORDER BY feed_out, bucket_out"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
        ),
        (
            "R2_POS_02",
            (
                f"SELECT bucket_k AS grp_out, src_code AS code_out, COUNT(*) AS n_rows, SUM(m_i64) "
                f"AS sum_i, MAX(m_f64) AS max_f FROM (SELECT 101 AS src_code, alpha_grp AS bucket_k, "
                f"alpha_i64 AS m_i64, alpha_f64 AS m_f64 FROM '{fx}/r2_feed_alpha.parquet' WHERE "
                f"alpha_flag < 20 UNION ALL SELECT 202 AS src_code, beta_bucket AS bucket_k, "
                f"beta_qty AS m_i64, beta_amt AS m_f64 FROM '{fx}/r2_feed_beta.parquet' WHERE "
                f"beta_tier < 50 UNION ALL SELECT 303 AS src_code, gamma_key AS bucket_k, gamma_n "
                f"AS m_i64, gamma_val AS m_f64 FROM '{fx}/r2_feed_empty.parquet' UNION ALL SELECT "
                f"404 AS src_code, gamma_key AS bucket_k, gamma_n AS m_i64, gamma_val AS m_f64 "
                f"FROM '{fx}/r2_feed_gamma.parquet' WHERE gamma_band < 0) AS u GROUP BY src_code, "
                f"bucket_k ORDER BY code_out, grp_out"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
        ),
        (
            "R2_POS_03",
            (
                f"SELECT feed_id, COUNT(*) AS total_rows, COUNT(m_f64) AS non_null_f, SUM(m_i64) "
                f"AS sum_i, SUM(m_dec) AS sum_d, MIN(m_f64) AS min_f, MAX(m_i64) AS max_i FROM "
                f"(SELECT 'pop' AS feed_id, alpha_i64 AS m_i64, alpha_dec AS m_dec, alpha_f64 "
                f"AS m_f64 FROM '{fx}/r2_feed_alpha.parquet' UNION ALL SELECT 'allnull' AS feed_id, "
                f"beta_qty AS m_i64, beta_dec AS m_dec, beta_amt AS m_f64 FROM '{fx}/r2_feed_allnull.parquet' "
                f"UNION ALL SELECT 'empty_b' AS feed_id, gamma_n AS m_i64, gamma_dec AS m_dec, "
                f"gamma_val AS m_f64 FROM '{fx}/r2_feed_empty.parquet') AS u GROUP BY feed_id "
                f"HAVING COUNT(*) > 100 ORDER BY feed_id"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
        ),
        (
            "R2_POS_04",
            (
                f"SELECT feed_id, grp_key, COUNT(*) AS n, SUM(m_i64) AS sum_i FROM (SELECT 'e1' "
                f"AS feed_id, gamma_key AS grp_key, gamma_n AS m_i64 FROM '{fx}/r2_feed_empty.parquet' "
                f"UNION ALL SELECT 'e2' AS feed_id, gamma_key AS grp_key, gamma_n AS m_i64 FROM "
                f"'{fx}/r2_feed_empty.parquet') AS u GROUP BY feed_id, grp_key ORDER BY feed_id, "
                f"grp_key"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
        ),
        (
            "R2_POS_05",
            (
                f"SELECT MIN(m_i64) AS lo_i, SUM(m_dec) AS tot_d, COUNT(m_f64) AS n_f, bucket_k "
                f"AS grp_out, src_tag AS tag_out FROM (SELECT 'a' AS src_tag, alpha_grp AS bucket_k, "
                f"alpha_i64 AS m_i64, alpha_dec AS m_dec, alpha_f64 AS m_f64 FROM '{fx}/r2_feed_alpha.parquet' "
                f"WHERE alpha_flag < 10 UNION ALL SELECT 'b' AS src_tag, beta_bucket AS bucket_k, "
                f"beta_qty AS m_i64, beta_dec AS m_dec, beta_amt AS m_f64 FROM '{fx}/r2_feed_beta.parquet' "
                f"WHERE beta_tier < 80 UNION ALL SELECT 'c' AS src_tag, gamma_key AS bucket_k, "
                f"gamma_n AS m_i64, gamma_dec AS m_dec, gamma_val AS m_f64 FROM '{fx}/r2_feed_gamma.parquet' "
                f"WHERE gamma_band < 5) AS u WHERE bucket_k IN ('g_00', 'g_01', 'g_02', 'g_allnull') "
                f"GROUP BY src_tag, bucket_k ORDER BY tag_out, grp_out"
            ),
            "admit",
            "disjoint_tagged_union_partial_agg",
        ),
        (
            "R2_NEG_01",
            (
                f"SELECT src_tag, grp_key, COUNT(*) AS n FROM (SELECT 'dup' AS src_tag, alpha_grp "
                f"AS grp_key FROM '{fx}/r2_feed_alpha.parquet' WHERE alpha_flag = 0 UNION ALL "
                f"SELECT 'dup' AS src_tag, beta_bucket AS grp_key FROM '{fx}/r2_feed_beta.parquet' "
                f"WHERE beta_tier = 0) AS u GROUP BY src_tag, grp_key ORDER BY src_tag, grp_key "
                f"LIMIT 20"
            ),
            "decline",
            None,
        ),
        (
            "R2_NEG_02",
            (
                f"SELECT grp_key, COUNT(*) AS n FROM (SELECT alpha_grp AS grp_key, alpha_i64 "
                f"AS m_i64 FROM '{fx}/r2_feed_alpha.parquet' WHERE alpha_flag = 0 UNION ALL SELECT "
                f"beta_bucket AS grp_key, beta_qty AS m_i64 FROM '{fx}/r2_feed_beta.parquet' "
                f"WHERE beta_tier = 0) AS u GROUP BY grp_key ORDER BY grp_key LIMIT 20"
            ),
            "decline",
            None,
        ),
        (
            "R2_NEG_03",
            (
                f"SELECT grp_key, COUNT(*) AS n, SUM(m_i64) AS sum_i FROM (SELECT 'a' AS src_tag, "
                f"alpha_grp AS grp_key, alpha_i64 AS m_i64 FROM '{fx}/r2_feed_alpha.parquet' "
                f"WHERE alpha_flag = 0 UNION ALL SELECT 'b' AS src_tag, beta_bucket AS grp_key, "
                f"beta_qty AS m_i64 FROM '{fx}/r2_feed_beta.parquet' WHERE beta_tier = 0) AS "
                f"u GROUP BY grp_key ORDER BY grp_key LIMIT 20"
            ),
            "decline",
            None,
        ),
        (
            "R2_NEG_04",
            (
                f"SELECT src_tag, COUNT(DISTINCT m_i64) AS uniq_i FROM (SELECT 'a' AS src_tag, "
                f"alpha_i64 AS m_i64 FROM '{fx}/r2_feed_alpha.parquet' WHERE alpha_flag = 0 UNION "
                f"ALL SELECT 'b' AS src_tag, beta_qty AS m_i64 FROM '{fx}/r2_feed_beta.parquet' "
                f"WHERE beta_tier = 0) AS u GROUP BY src_tag ORDER BY src_tag"
            ),
            "decline",
            None,
        ),
        (
            "R2_NEG_05",
            (
                f"SELECT src_tag, COUNT(*) AS n FROM (SELECT 'a' AS src_tag, alpha_grp AS grp_key "
                f"FROM '{fx}/r2_feed_alpha.parquet' WHERE alpha_flag = 0 UNION SELECT 'b' AS "
                f"src_tag, beta_bucket AS grp_key FROM '{fx}/r2_feed_beta.parquet' WHERE beta_tier "
                f"= 0) AS u GROUP BY src_tag ORDER BY src_tag"
            ),
            "decline",
            None,
        ),
        (
            "R2_NEG_06",
            (
                f"SELECT src_tag, COUNT(*) AS n FROM (SELECT NULL AS src_tag, alpha_grp AS grp_key "
                f"FROM '{fx}/r2_feed_alpha.parquet' WHERE alpha_flag = 0 UNION ALL SELECT 'b' "
                f"AS src_tag, beta_bucket AS grp_key FROM '{fx}/r2_feed_beta.parquet' WHERE beta_tier "
                f"= 0) AS u GROUP BY src_tag ORDER BY src_tag NULLS FIRST"
            ),
            "decline",
            None,
        ),
        (
            "R2_NEG_07",
            (
                f"SELECT src_tag, grp_k, COUNT(*) AS n FROM (SELECT 'b1' AS src_tag, grp AS grp_k, "
                f"denom AS d_k FROM '{fx}/r2_fault_b1.parquet' UNION ALL SELECT 'b2' AS src_tag, "
                f"grp AS grp_k, denom AS d_k FROM '{fx}/r2_fault_b2.parquet') AS u WHERE grp_k "
                f"= 'keep_ok' AND 1000 // d_k > 0 GROUP BY src_tag, grp_k ORDER BY src_tag, grp_k"
            ),
            "admit",
            "group_key_predicate_pushdown",
        ),
        (
            "R2_NEG_08",
            (
                f"SELECT src_tag, COUNT(*) AS n, SUM(x_val) AS s FROM (SELECT 'b1' AS src_tag, "
                f"CAST(txt AS BIGINT) AS x_val FROM '{fx}/r2_fault_b1.parquet' UNION ALL SELECT "
                f"'b2' AS src_tag, 1000 // denom AS x_val FROM '{fx}/r2_fault_b2.parquet') AS "
                f"u GROUP BY src_tag ORDER BY src_tag"
            ),
            "decline",
            None,
        ),
        (
            "R2_NEG_09",
            (
                f"SELECT src_tag, grp_key, SUM(m_f64) AS sum_f FROM (SELECT 'a' AS src_tag, alpha_grp "
                f"AS grp_key, alpha_f64 AS m_f64 FROM '{fx}/r2_feed_alpha.parquet' WHERE alpha_flag "
                f"< 10 UNION ALL SELECT 'b' AS src_tag, beta_bucket AS grp_key, beta_amt AS m_f64 "
                f"FROM '{fx}/r2_feed_beta.parquet' WHERE beta_tier < 10) AS u GROUP BY src_tag, "
                f"grp_key ORDER BY src_tag, grp_key"
            ),
            "decline",
            None,
        ),
        # Rule 3 (6 admits + 11 controls)
        (
            "R3_POS_01",
            (
                f"SELECT SUM(delta_i64) OVER (PARTITION BY acct_key ORDER BY event_ts, seq_id "
                f"ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_delta, other_key "
                f"AS dept_id, seq_id AS rid, event_ts AS ts_val, acct_key AS cust_id FROM '{fx}/r3_orders.parquet' "
                f"ORDER BY cust_id, ts_val, rid LIMIT 250"
            ),
            "admit",
            "window_order_prefix_bound",
        ),
        (
            "R3_POS_02",
            (
                f"SELECT acct_key, seq_id, LAG(delta_i64) OVER (ORDER BY acct_key DESC, seq_id "
                f"DESC) AS prev_delta FROM '{fx}/r3_orders.parquet' ORDER BY acct_key DESC, seq_id "
                f"DESC LIMIT 200 OFFSET 50"
            ),
            "admit",
            "window_order_prefix_bound",
        ),
        (
            "R3_POS_03",
            (
                f"SELECT peer_cum, rk, pid, sc, bucket_k FROM (SELECT grp_id AS bucket_k, score_i64 "
                f"AS sc, row_id AS pid, COUNT(*) OVER (PARTITION BY grp_id ORDER BY score_i64, "
                f"row_id) AS peer_cum, RANK() OVER (PARTITION BY grp_id ORDER BY score_i64) AS "
                f"rk FROM '{fx}/r3_ties.parquet') AS sub ORDER BY bucket_k, sc, pid LIMIT 600"
            ),
            "admit",
            "window_order_prefix_bound",
        ),
        (
            "R3_POS_04",
            (
                f"SELECT rn, fv, s_out, k_out FROM (SELECT acct_key AS k_out, seq_id AS s_out, "
                f"ROW_NUMBER() OVER (ORDER BY acct_key, seq_id) AS rn, FIRST_VALUE(delta_i64) "
                f"OVER (ORDER BY acct_key, seq_id) AS fv FROM '{fx}/r3_orders.parquet' WHERE "
                f"flag_i64 = 1) AS sub ORDER BY k_out, s_out LIMIT 300"
            ),
            "admit",
            "window_order_prefix_bound",
        ),
        (
            "R3_POS_05",
            (
                f"SELECT acct_key, seq_id, LAG(delta_i64) OVER (ORDER BY acct_key, seq_id) AS "
                f"prev_delta FROM '{fx}/r3_empty.parquet' ORDER BY acct_key, seq_id LIMIT 100"
            ),
            "admit",
            "window_order_prefix_bound",
        ),
        (
            "R3_POS_06",
            (
                f"SELECT grp_id, score_i64, row_id, DENSE_RANK() OVER (PARTITION BY grp_id ORDER "
                f"BY score_i64) AS drk FROM '{fx}/r3_ties.parquet' ORDER BY grp_id, score_i64, "
                f"row_id LIMIT 1 OFFSET 10"
            ),
            "admit",
            "window_order_prefix_bound",
        ),
        (
            "R3_NEG_01",
            (
                f"SELECT acct_key, seq_id, LAG(delta_i64) OVER (ORDER BY acct_key, seq_id) AS "
                f"prev_d FROM '{fx}/r3_nullable.parquet' ORDER BY acct_key NULLS FIRST, seq_id "
                f"LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R3_NEG_02",
            (
                f"SELECT acct_key, seq_id, ROW_NUMBER() OVER (PARTITION BY other_key ORDER BY "
                f"seq_id) AS rn FROM '{fx}/r3_orders.parquet' ORDER BY acct_key, seq_id LIMIT "
                f"50"
            ),
            "decline",
            None,
        ),
        (
            "R3_NEG_03",
            (
                f"SELECT acct_key, seq_id, ROW_NUMBER() OVER (PARTITION BY acct_key ORDER BY "
                f"seq_id) AS rn1, RANK() OVER (PARTITION BY other_key ORDER BY seq_id) AS rk2 "
                f"FROM '{fx}/r3_orders.parquet' ORDER BY acct_key, seq_id LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R3_NEG_04",
            (
                f"SELECT acct_key, seq_id, LEAD(delta_i64) OVER (ORDER BY acct_key, seq_id) AS "
                f"nxt FROM '{fx}/r3_orders.parquet' ORDER BY acct_key, seq_id LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R3_NEG_05",
            (
                f"SELECT acct_key, seq_id, SUM(delta_i64) OVER (ORDER BY acct_key, seq_id ROWS "
                f"BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS tot_s FROM '{fx}/r3_orders.parquet' "
                f"ORDER BY acct_key, seq_id LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R3_NEG_06",
            (
                f"SELECT acct_key, seq_id, NTILE(10) OVER (ORDER BY acct_key, seq_id) AS bkt "
                f"FROM '{fx}/r3_orders.parquet' ORDER BY acct_key, seq_id LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R3_NEG_07",
            (
                f"SELECT acct_key, seq_id, LAG(delta_i64) OVER (ORDER BY acct_key ASC, seq_id "
                f"ASC) AS prev_d FROM '{fx}/r3_orders.parquet' ORDER BY acct_key DESC, seq_id "
                f"DESC LIMIT 50"
            ),
            "decline",
            None,
        ),
        (
            "R3_NEG_08",
            (
                f"SELECT acct_key, seq_id, LAG(delta_i64) OVER (ORDER BY acct_key, seq_id) AS "
                f"prev_d FROM '{fx}/r3_nullable.parquet' ORDER BY acct_key NULLS FIRST, seq_id"
            ),
            "decline",
            None,
        ),
        (
            "R3_NEG_09",
            (
                f"SELECT acct_key, seq_id, 1000 // zero_denom AS q, LAG(delta_i64) OVER (ORDER "
                f"BY acct_key, seq_id) AS prev_d FROM '{fx}/r3_fault.parquet' ORDER BY acct_key, "
                f"seq_id LIMIT 20"
            ),
            "decline",
            None,
        ),
        (
            "R3_NEG_10",
            (
                f"SELECT acct_key, seq_id, SUM(huge_i64) OVER (PARTITION BY acct_key) AS s FROM "
                f"'{fx}/r3_overflow.parquet' ORDER BY acct_key, seq_id LIMIT 20"
            ),
            "decline",
            None,
        ),
        (
            "R3_NEG_11",
            (
                f"SELECT acct_key, seq_id, amt_f64, LAG(delta_i64) OVER (ORDER BY acct_key, seq_id) "
                f"AS prev_d FROM '{fx}/r3_orders.parquet' ORDER BY acct_key, seq_id LIMIT 50"
            ),
            "decline",
            None,
        ),
        # Rule 4 (7 admits + 10 controls)
        (
            "R4_POS_01",
            (
                f"SELECT COUNT(*) AS tile_rows, b_out AS bucket_label FROM (SELECT NTILE(100) "
                f"OVER (ORDER BY metric_f64 DESC NULLS LAST, row_id) AS b_out FROM '{fx}/r4_events.parquet') "
                f"AS sub GROUP BY b_out ORDER BY bucket_label"
            ),
            "admit",
            "count_only_single_partition_ntile",
        ),
        (
            "R4_POS_02",
            (
                f"SELECT tile_b AS bkt_out, COUNT(*) AS cnt_out FROM (SELECT NTILE(64) OVER (ORDER "
                f"BY row_id) AS tile_b FROM '{fx}/r4_events.parquet' WHERE shard_mod < 35) AS "
                f"sub WHERE tile_b <= 40 GROUP BY tile_b HAVING COUNT(*) > 43 ORDER BY bkt_out "
                f"DESC LIMIT 15 OFFSET 5"
            ),
            "admit",
            "count_only_single_partition_ntile",
        ),
        (
            "R4_POS_03",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(1) OVER (ORDER BY row_id) AS bkt "
                f"FROM '{fx}/r4_events.parquet') AS sub GROUP BY bkt ORDER BY bkt"
            ),
            "admit",
            "count_only_single_partition_ntile",
        ),
        (
            "R4_POS_04",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(4) OVER (ORDER BY row_id) AS bkt "
                f"FROM '{fx}/r4_tiny_12rows.parquet') AS sub GROUP BY bkt ORDER BY bkt"
            ),
            "admit",
            "count_only_single_partition_ntile",
        ),
        (
            "R4_POS_05",
            (
                f"SELECT COUNT(*) AS n, bkt FROM (SELECT NTILE(25) OVER (ORDER BY row_id) AS "
                f"bkt FROM '{fx}/r4_tiny_7rows.parquet') AS sub GROUP BY bkt ORDER BY bkt"
            ),
            "admit",
            "count_only_single_partition_ntile",
        ),
        (
            "R4_POS_06a",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(10) OVER (ORDER BY row_id) AS "
                f"bkt FROM '{fx}/r4_events.parquet' WHERE shard_mod < 0) AS sub GROUP BY bkt "
                f"ORDER BY bkt"
            ),
            "admit",
            "count_only_single_partition_ntile",
        ),
        (
            "R4_POS_06b",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(10) OVER (ORDER BY row_id) AS "
                f"bkt FROM '{fx}/r4_empty.parquet') AS sub GROUP BY bkt ORDER BY bkt"
            ),
            "admit",
            "count_only_single_partition_ntile",
        ),
        (
            "R4_NEG_01",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(10) OVER (PARTITION BY grp_k ORDER "
                f"BY row_id) AS bkt FROM '{fx}/r4_tiny_12rows.parquet') AS sub GROUP BY bkt ORDER "
                f"BY bkt"
            ),
            "decline",
            None,
        ),
        (
            "R4_NEG_02",
            (
                f"SELECT bkt, grp_k, COUNT(*) AS n FROM (SELECT grp_k, NTILE(4) OVER (ORDER BY "
                f"row_id) AS bkt FROM '{fx}/r4_tiny_12rows.parquet') AS sub GROUP BY bkt, grp_k "
                f"ORDER BY bkt, grp_k"
            ),
            "decline",
            None,
        ),
        (
            "R4_NEG_03",
            (
                f"SELECT bkt, COUNT(*) AS n, SUM(val_i64) AS sv FROM (SELECT val_i64, NTILE(4) "
                f"OVER (ORDER BY row_id) AS bkt FROM '{fx}/r4_tiny_12rows.parquet') AS sub GROUP "
                f"BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
        ),
        (
            "R4_NEG_04",
            (
                f"SELECT bkt, COUNT(val_i64) AS nn_v FROM (SELECT val_i64, NTILE(4) OVER (ORDER "
                f"BY row_id) AS bkt FROM '{fx}/r4_tiny_12rows.parquet') AS sub GROUP BY bkt ORDER "
                f"BY bkt"
            ),
            "decline",
            None,
        ),
        (
            "R4_NEG_05",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(4) OVER (ORDER BY row_id) AS bkt, "
                f"ROW_NUMBER() OVER (ORDER BY row_id) AS rn FROM '{fx}/r4_tiny_12rows.parquet') "
                f"AS sub WHERE rn > 3 GROUP BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
        ),
        (
            "R4_NEG_06",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT shard_mod, NTILE(4) OVER (ORDER BY row_id) "
                f"AS bkt FROM '{fx}/r4_tiny_12rows.parquet') AS sub WHERE shard_mod < 50 GROUP "
                f"BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
        ),
        (
            "R4_NEG_07",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(0) OVER (ORDER BY row_id) AS bkt "
                f"FROM '{fx}/r4_tiny_7rows.parquet') AS sub GROUP BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
        ),
        (
            "R4_NEG_08",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(shard_mod) OVER (ORDER BY row_id) "
                f"AS bkt FROM '{fx}/r4_tiny_7rows.parquet') AS sub GROUP BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
        ),
        (
            "R4_NEG_09",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT 1000 // zero_denom AS bad_q, NTILE(10) "
                f"OVER (ORDER BY row_id) AS bkt FROM '{fx}/r4_fault.parquet') AS sub GROUP BY "
                f"bkt ORDER BY bkt"
            ),
            "decline",
            None,
        ),
        (
            "R4_NEG_10",
            (
                f"SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(-5) OVER (ORDER BY row_id) AS "
                f"bkt FROM '{fx}/r4_tiny_7rows.parquet') AS sub GROUP BY bkt ORDER BY bkt"
            ),
            "decline",
            None,
        ),
    ]
    d23 = [
        (
            "D23_bare",
            (
                f"SELECT acct_key, SUM(amt_f64) OVER (PARTITION BY acct_key ORDER BY seq_id) "
                f"AS s FROM '{fx}/r3_orders.parquet'"
            ),
        ),
        (
            "D23_limit",
            (
                f"SELECT acct_key, SUM(amt_f64) OVER (PARTITION BY acct_key ORDER BY seq_id) "
                f"AS s FROM '{fx}/r3_orders.parquet' ORDER BY acct_key, seq_id LIMIT 10"
            ),
        ),
        (
            "D23_where",
            (
                f"SELECT acct_key, s FROM (SELECT acct_key, SUM(amt_f64) OVER (PARTITION BY acct_key "
                f"ORDER BY seq_id) AS s FROM '{fx}/r3_orders.parquet') w WHERE acct_key = 1"
            ),
        ),
    ]
    return cases, d23


def generated_cases(f: Path, count: int = 72):
    rng = random.Random(20261204)
    t1 = str(f / "t1.parquet")
    a = str(f / "a.parquet")
    b = str(f / "b.parquet")
    big = str(f / "big.parquet")
    res = str(f / "reserved.parquet")
    cc = str(f / "case_cols.parquet")
    out = []

    alias_pool = ['"Order"', '"Rank"', '"N"', '"Mixed Case"', '"__zpq_g0"', 'plain_al', '"x""q"']
    # Safe non-reserved aliases for bare Rule 3 (which cannot ORDER BY escaped quotes in baseline sql_windows).
    r3_alias_pool = ['"Order"', '"Rank"', '"N"', '"Mixed Case"', '"__zpq_g0"', 'plain_al']
    admit_tag_pairs = [("'A'", "'B'"), ("1", "2"), ("-1", "1")]
    decline_tag_pairs = [("1", "01"), ("-3", "-03"), ("1", "'1'"), ("NULL", "'B'")]

    for i in range(count):
        kind_pick = i % 4
        slot = i // 4  # 0..17 per rule
        al0 = rng.choice(alias_pool)
        al1 = rng.choice(alias_pool)
        while al1 == al0:
            al1 = rng.choice(alias_pool)

        if kind_pick == 0:
            # Rule 1: mix of exact-spelling admits (incl case_cols + mixed keywords), case mismatches, and B4 declines.
            if slot % 3 == 0:
                use_cc = (slot % 6 == 0)
                src = cc if use_cc else t1
                col = '"K"' if use_cc else ("k" if slot % 2 else "kind")
                ord_c = '"ID"' if use_cc else "id"
                val = "102" if use_cc else ("3" if col == "k" else "'k_1'")
                kw_sel = "SeLeCt" if use_cc else "SELECT"
                kw_from = "FrOm" if use_cc else "FROM"
                kw_wh = "WhErE" if use_cc else "WHERE"
                sql = (
                    f"{kw_sel} k_in AS {al0}, w_col AS {al1} {kw_from} "
                    f"(SELECT {col} AS k_in, row_number() OVER (PARTITION BY {col} ORDER BY {ord_c}) AS w_col "
                    f"{kw_from} '{src}') sub {kw_wh} k_in = {val} ORDER BY {al1} LIMIT 7"
                )
                out.append((f"GEN_{i:02d}_r1_admit", sql, "admit", "window_partition_constant_predicate_pushdown", False))
            elif slot % 3 == 1:
                # Per-rule generated case-variant mismatches (inner col, outer WHERE, or unaliased ORDER BY).
                mode = (slot // 3) % 3
                if mode == 0:
                    sql = (
                        f"SELECT k_in AS {al0}, w_col AS {al1} FROM "
                        f"(SELECT k AS k_in, row_number() OVER (PARTITION BY K ORDER BY id) AS w_col "
                        f"FROM '{t1}') sub WHERE k_in = 3 ORDER BY {al1} LIMIT 7"
                    )
                elif mode == 1:
                    sql = (
                        f"SELECT k_in AS {al0}, w_col AS {al1} FROM "
                        f"(SELECT k AS k_in, row_number() OVER (PARTITION BY k ORDER BY id) AS w_col "
                        f"FROM '{t1}') sub WHERE K_IN = 3 ORDER BY {al1} LIMIT 7"
                    )
                else:
                    sql = (
                        f"SELECT k_in, w_col AS {al1} FROM "
                        f"(SELECT k AS k_in, row_number() OVER (PARTITION BY k ORDER BY id) AS w_col "
                        f"FROM '{t1}') sub WHERE k_in = 3 ORDER BY K_IN, {al1} LIMIT 7"
                    )
                out.append((f"GEN_{i:02d}_r1_case_decline", sql, "decline", None, False))
            else:
                bad_proj = ", nosuch_col" if slot % 2 == 0 else ""
                bad_ord = "id" if slot % 2 == 0 else "missing_k"
                sql = (
                    f"SELECT k_in AS {al0}, w_col AS {al1} FROM "
                    f"(SELECT k AS k_in{bad_proj}, row_number() OVER (PARTITION BY k ORDER BY {bad_ord}) AS w_col "
                    f"FROM '{t1}') sub WHERE k_in = 3 ORDER BY {al1} LIMIT 7"
                )
                out.append((f"GEN_{i:02d}_r1_decline", sql, "decline", None, False))

        elif kind_pick == 1:
            # Rule 2: 6+ exact-spelling admits (incl case_cols, reserved, shadowing tags), 6 case-variant declines,
            # and 6 B3/B4/B5 declines.
            if slot % 3 == 0:
                t_a, t_b = admit_tag_pairs[(slot // 3) % len(admit_tag_pairs)]
                variant = (slot // 3) % 3
                if variant == 0:
                    t_name = rng.choice(["tag", "kind", "__zpq_g0"])
                    key_decl = "coalesce(x, 0) AS gk"
                    key_ref = "gk"
                    sql = (
                        f"SELECT {t_name} AS {al0}, SUM(v) AS s_out, COUNT(*) AS {al1} FROM "
                        f"(SELECT {t_a} AS {t_name}, {key_decl}, v FROM '{a}' UNION ALL "
                        f"SELECT {t_b} AS {t_name}, {key_decl}, v FROM '{b}') u "
                        f"GROUP BY {t_name}, {key_ref} ORDER BY {al0}, {key_ref}"
                    )
                elif variant == 1:
                    sql = (
                        f'SeLeCt Tag aS {al0}, SuM(V) aS s_out, CoUnT(*) aS {al1} FrOm '
                        f'(sElEcT {t_a} aS Tag, "K", V FrOm \'{cc}\' UnIoN aLl '
                        f'sElEcT {t_b} aS tAG, "K", V FrOm \'{cc}\') u '
                        f'GrOuP bY Tag, "K" OrDeR bY {al0}, "K"'
                    )
                else:
                    al_safe = '"TagOut"' if al0.strip('"').lower() == "order" else al0
                    if al_safe == al1:
                        al_safe = '"TagOut2"'
                    sql = (
                        f'SELECT "src" AS {al_safe}, SUM("Mixed Case") AS s_out, COUNT(*) AS {al1} FROM '
                        f'(SELECT {t_a} AS "src", "order", "Mixed Case" FROM \'{res}\' UNION ALL '
                        f'SELECT {t_b} AS "src", "order", "Mixed Case" FROM \'{res}\') u '
                        f'GROUP BY "src", "order" ORDER BY {al_safe}, "order"'
                    )
                out.append((f"GEN_{i:02d}_r2_admit", sql, "admit", "disjoint_tagged_union_partial_agg", False))
            elif slot % 3 == 1:
                # Per-rule generated case-variant mismatches (outer tag, branch col, branch WHERE, or branch-1 dup).
                mode = (slot // 3) % 4
                if mode == 0:
                    sql = (
                        f"SELECT TAG AS {al0}, SUM(v) AS s_out, COUNT(*) AS {al1} FROM "
                        f"(SELECT 'A' AS Tag, v FROM '{a}' UNION ALL "
                        f"SELECT 'B' AS tAG, v FROM '{b}') u GROUP BY TAG ORDER BY {al0}"
                    )
                elif mode == 1:
                    sql = (
                        f"SELECT Tag AS {al0}, SUM(V) AS s_out, COUNT(*) AS {al1} FROM "
                        f"(SELECT 'A' AS Tag, V FROM '{a}' UNION ALL "
                        f"SELECT 'B' AS tAG, v FROM '{b}') u GROUP BY Tag ORDER BY {al0}"
                    )
                elif mode == 2:
                    sql = (
                        f"SELECT tag AS {al0}, SUM(v) AS s_out, COUNT(*) AS {al1} FROM "
                        f"(SELECT 'A' AS tag, v FROM '{a}' WHERE K < 3 UNION ALL "
                        f"SELECT 'B' AS tag, v FROM '{b}') u GROUP BY tag ORDER BY {al0}"
                    )
                else:
                    sql = (
                        f"SELECT tag AS {al0}, COUNT(*) AS {al1} FROM "
                        f"(SELECT 'A' AS tag, v FROM '{a}' UNION ALL "
                        f"SELECT 'B' AS tAG, v AS tag FROM '{b}') u GROUP BY tag ORDER BY {al0}"
                    )
                out.append((f"GEN_{i:02d}_r2_case_decline", sql, "decline", None, False))
            else:
                mode = (slot // 3) % 3
                if mode == 0:
                    t_a, t_b = decline_tag_pairs[(slot // 6) % len(decline_tag_pairs)]
                    sql = (
                        f"SELECT tag AS {al0}, SUM(v) AS s_out, COUNT(*) AS {al1} FROM "
                        f"(SELECT {t_a} AS tag, v FROM '{a}' UNION ALL "
                        f"SELECT {t_b} AS tag, v FROM '{b}') u GROUP BY tag ORDER BY {al0}"
                    )
                    out.append((f"GEN_{i:02d}_r2_tag_decline", sql, "decline", None, False))
                elif mode == 1:
                    sql = (
                        f"SELECT tag AS {al0}, SUM(v) AS s_out, COUNT(*) AS {al1} FROM "
                        f"(SELECT 'A' AS tag, v FROM '{a}' UNION ALL "
                        f"SELECT 'B' AS tag, v FROM '{big}') u GROUP BY tag ORDER BY {al0}"
                    )
                    out.append((f"GEN_{i:02d}_r2_wide_decline", sql, "decline", None, True))
                else:
                    sql = (
                        f"SELECT tag AS {al0}, SUM(v) AS s_out, COUNT(*) AS {al1} FROM "
                        f"(SELECT 'A' AS tag, v, missing_unused FROM '{a}' UNION ALL "
                        f"SELECT 'B' AS tag, v, x FROM '{b}') u GROUP BY tag ORDER BY {al0}"
                    )
                    out.append((f"GEN_{i:02d}_r2_unused_decline", sql, "decline", None, False))

        elif kind_pick == 2:
            # Rule 3: exact-spelling admits (incl case_cols + mixed keywords), case-variant declines, and guard declines.
            r3_al = rng.choice(r3_alias_pool)
            fn = rng.choice(["ROW_NUMBER()", "RANK()", "DENSE_RANK()", "SUM(v)"])
            desc = " DESC" if slot % 2 == 0 else ""
            if slot % 3 == 0:
                use_cc = (slot % 6 == 0)
                src = cc if use_cc else t1
                lead = '"K"' if use_cc else "k"
                ord_c = '"ID"' if use_cc else "id"
                fn_use = "SUM(V)" if (use_cc and fn == "SUM(v)") else fn
                sql = (
                    f"SeLeCt {lead}, {fn_use} oVeR (PaRtItIoN bY {lead} OrDeR bY {ord_c}) aS {r3_al} "
                    f"FrOm '{src}' OrDeR bY {lead}{desc}, {ord_c} LiMiT 5 OFFSET {slot % 3}"
                )
                out.append((f"GEN_{i:02d}_r3_admit", sql, "admit", "window_order_prefix_bound", False))
            elif slot % 3 == 1:
                mode = (slot // 3) % 3
                if mode == 0:
                    sql = (
                        f'SELECT "K", {fn} OVER (PARTITION BY k ORDER BY id) AS {r3_al} FROM \'{t1}\' '
                        f'ORDER BY "K"{desc}, id LIMIT 5'
                    )
                elif mode == 1:
                    sql = (
                        f"SELECT k, {fn} OVER (PARTITION BY k ORDER BY id) AS {r3_al} FROM '{t1}' "
                        f"ORDER BY k{desc}, ID LIMIT 5"
                    )
                else:
                    sql = (
                        f"SELECT k, rn AS {r3_al} FROM "
                        f"(SELECT k, row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM '{t1}') s "
                        f"ORDER BY K{desc}, rn LIMIT 5"
                    )
                out.append((f"GEN_{i:02d}_r3_case_decline", sql, "decline", None, False))
            else:
                lead = "kn" if slot % 2 == 0 else "missing_ord"
                sql = (
                    f"SELECT {lead}, {fn} OVER (PARTITION BY k ORDER BY id) AS {r3_al} FROM '{t1}' "
                    f"ORDER BY {lead}{desc}, id LIMIT 5"
                )
                out.append((f"GEN_{i:02d}_r3_decline", sql, "decline", None, False))

        else:
            # Rule 4: exact-spelling admits (incl case_cols + mixed keywords), case-variant declines, and guard declines.
            if slot % 3 == 0:
                use_cc = (slot % 6 == 0)
                src = cc if use_cc else t1
                ord_c = '"ID"' if use_cc else "id"
                bkt_n = rng.choice([4, 7, 9, 2500])
                wh = "WHERE b_in >= 1 " if slot % 2 == 0 else ""
                sql = (
                    f"SeLeCt b_in aS {al0}, CoUnT(*) aS {al1} FrOm "
                    f"(sElEcT NtIlE({bkt_n}) oVeR (OrDeR bY {ord_c}) aS b_in FrOm '{src}') s "
                    f"{wh}GrOuP bY b_in OrDeR bY {al0}"
                )
                out.append((f"GEN_{i:02d}_r4_admit", sql, "admit", "count_only_single_partition_ntile", False))
            elif slot % 3 == 1:
                mode = (slot // 3) % 3
                if mode == 0:
                    sql = (
                        f"SELECT b_in AS {al0}, COUNT(*) AS {al1} FROM "
                        f"(SELECT NTILE(7) OVER (ORDER BY ID) AS b_in FROM '{t1}') s "
                        f"GROUP BY b_in ORDER BY {al0}"
                    )
                elif mode == 1:
                    sql = (
                        f"SELECT B_IN AS {al0}, COUNT(*) AS {al1} FROM "
                        f"(SELECT NTILE(7) OVER (ORDER BY id) AS b_in FROM '{t1}') s "
                        f"GROUP BY B_IN ORDER BY {al0}"
                    )
                else:
                    sql = (
                        f"SELECT b_in AS {al0}, COUNT(*) AS {al1} FROM "
                        f"(SELECT NTILE(7) OVER (ORDER BY id) AS b_in FROM '{t1}') s "
                        f"WHERE B_IN >= 1 GROUP BY b_in ORDER BY {al0}"
                    )
                out.append((f"GEN_{i:02d}_r4_case_decline", sql, "decline", None, False))
            else:
                mode = (slot // 3) % 3
                if mode == 0:
                    bkt_n = rng.choice([0, -2])
                    sql = (
                        f"SELECT b_in AS {al0}, COUNT(*) AS {al1} FROM "
                        f"(SELECT NTILE({bkt_n}) OVER (ORDER BY id) AS b_in FROM '{t1}') s "
                        f"GROUP BY b_in ORDER BY {al0}"
                    )
                elif mode == 1:
                    sql = (
                        f"SELECT b_in AS {al0}, COUNT(*) AS {al1} FROM "
                        f"(SELECT NTILE(7) OVER () AS b_in FROM '{t1}') s "
                        f"GROUP BY b_in ORDER BY {al0}"
                    )
                else:
                    sql = (
                        f"SELECT b_in AS {al0}, COUNT(*) AS {al1} FROM "
                        f"(SELECT missing_p, NTILE(7) OVER (ORDER BY id) AS b_in FROM '{t1}') s "
                        f"GROUP BY b_in ORDER BY {al0}"
                    )
                out.append((f"GEN_{i:02d}_r4_decline", sql, "decline", None, False))
    return out


# Every query this gate runs, with the fixtures under a fixed directory, one JSON string a line. The parse -> unparse ->
# parse unit test (`src/core/expr/unparse_tests.zig`) reads it: the rules will unparse what these queries parse to.
CORPUS = Path(__file__).resolve().parents[2] / "src/core/expr/testdata/stage_rewrite_queries.jsonl"


# Queries and what `prepareForUnparse` makes of them (`unparse_tests.zig` holds it to this file): each unparse must
# answer as its query does with rewrites off, column names and types included, so no pinned header is made up.
PARITY = CORPUS.with_name("unparse_parity.jsonl")


def check_unparse_parity(binary: str, fdir: Path, rdir: Path) -> list:
    failures = []
    for n, line in enumerate(PARITY.read_text().splitlines()):
        case = json.loads(line)
        if "unparsed" not in case:
            continue
        got = []
        for side, sql in (("sql", case["sql"]), ("unparsed", case["unparsed"])):
            out = rdir / f"parity_{n}_{side}.parquet"
            rc, _, err, _ = run_cli(binary, sql.replace("/fx/", f"{fdir}/"), str(out), False, False)
            table = pq.read_table(out) if rc == 0 else None
            rows = sorted(map(repr, table.to_pylist())) if table is not None else error_tag(err)
            got.append((rc, schema_sig(table.schema) if table is not None else None, rows))
        if got[0] != got[1]:
            failures.append(f"unparse parity {n}: {case['sql']!r} -> {case['unparsed']!r}: "
                            f"{got[0][:2]} vs {got[1][:2]}")
    return failures


def corpus_text() -> str:
    f = Path("/fx")
    m_cases, d23_cases = portable_61_plus_3_cases(f)
    sqls = [c[1] for c in reviewer_cases(f)] + [c[1] for c in m_cases] + [d[1] for d in d23_cases]
    sqls += [c[1] for c in generated_cases(f)]
    sqls += [c[1] for c in duckdb_cases(f)]
    return "".join(json.dumps(q) + "\n" for q in sqls)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--binary", required=True, help="Path to zpq binary")
    ap.add_argument("--workdir", required=True, help="Directory for deterministic fixtures and scratch files")
    ap.add_argument("--only", choices=["reviewer", "matrix", "generated", "all"], default="all")
    ap.add_argument("--json-out", default=None, help="Optional path to write machine-readable JSON results")
    ap.add_argument("--emit-corpus", action="store_true", help=f"Rewrite {CORPUS.name} from the cases and exit")
    args = ap.parse_args()

    if args.emit_corpus:
        CORPUS.write_text(corpus_text())
        return 0
    # A case added here and not to the corpus would never be round-tripped.
    if not CORPUS.exists() or CORPUS.read_text() != corpus_text():
        print(f"stage-rewrites: FAIL {CORPUS.name} is stale: run with --emit-corpus", file=sys.stderr)
        return 1

    wdir = Path(args.workdir)
    fdir = wdir / "fixtures"
    fdir.mkdir(parents=True, exist_ok=True)
    build_reviewer_fixtures(fdir)
    build_matrix_fixtures(fdir)

    failures = []
    records = []
    checks = 0
    gen_admits_by_rule = {}

    with tempfile.TemporaryDirectory(dir=wdir, prefix="runs_") as rtmp:
        rdir = Path(rtmp)

        if args.only in ("reviewer", "all"):
            parity = check_unparse_parity(args.binary, fdir, rdir)
            checks += 1
            failures.extend(parity)

            for cid, sql, dec, rule, rc, arrow, ndj, nn in reviewer_cases(fdir):
                checks += 1
                extra = ["--max-memory", "16384"] if cid == "NB_ntile_budget" else None
                err, rec = check_pair(
                    args.binary,
                    rdir,
                    cid,
                    sql,
                    expect_dec=dec if cid != "NB_ntile_budget" else None,
                    expect_rule=rule if cid != "NB_ntile_budget" else None,
                    expect_rc=rc if cid != "NB_ntile_budget" else None,
                    check_arrow=arrow,
                    check_ndjson=ndj,
                    require_nonnull_cols=nn if cid != "NB_ntile_budget" else (),
                    extra=extra,
                    expect_ndjson_rc=0 if cid == "B5_wide_sum_ndjson" else None,
                )
                rec["group"] = "reviewer"
                records.append(rec)
                if err:
                    failures.append(err)

            for cid, sql, rule in duckdb_cases(fdir):
                checks += 1
                err, rec = check_vs_duckdb(args.binary, rdir, cid, sql, rule)
                records.append(rec)
                if err:
                    failures.append(err)
            checks += 1
            if terr := check_infer_vs_duckdb_typeof(fdir):
                failures.append(terr)

        if args.only in ("matrix", "all"):
            m_cases, d23_cases = portable_61_plus_3_cases(fdir)
            for idx, (cid, sql, dec, rule) in enumerate(m_cases):
                checks += 1
                nn = ()
                if cid == "R2_POS_01":
                    nn = ("row_cnt", "nn_i")
                elif cid == "R4_POS_01":
                    nn = ("tile_rows",)
                err, rec = check_pair(
                    args.binary,
                    rdir,
                    cid,
                    sql,
                    expect_dec=dec,
                    expect_rule=rule,
                    check_arrow=(dec == "admit" and idx % 3 == 0),
                    require_nonnull_cols=nn,
                )
                rec["group"] = "matrix"
                records.append(rec)
                if err:
                    failures.append(err)
            for did, dsql in d23_cases:
                checks += 1
                err, rec = check_pair(
                    args.binary,
                    rdir,
                    did,
                    dsql,
                    expect_dec="decline",
                    expect_rc=0,
                    check_arrow=True,
                )
                rec["group"] = "d23"
                records.append(rec)
                if err:
                    failures.append(err)

        if args.only in ("generated", "all"):
            for cid, sql, exp_dec, exp_rule, ndj in generated_cases(fdir):
                checks += 1
                err, rec = check_pair(
                    args.binary,
                    rdir,
                    cid,
                    sql,
                    expect_dec=exp_dec,
                    expect_rule=exp_rule,
                    check_ndjson=ndj,
                )
                rec["group"] = "generated"
                records.append(rec)
                if rec["actual_dec"] == "admit":
                    rname = rec["actual_rule"]
                    gen_admits_by_rule[rname] = gen_admits_by_rule.get(rname, 0) + 1
                if err:
                    failures.append(err)

    if args.json_out:
        out_p = Path(args.json_out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "binary": args.binary,
            "total": checks,
            "passed": checks - len(failures),
            "failed": len(failures),
            "generated_admits_by_rule": gen_admits_by_rule,
            "failures": failures,
            "cases": records,
        }
        out_p.write_text(json.dumps(payload, indent=2) + "\n")

    print(f"stage-rewrites: {checks - len(failures)}/{checks} checks passed")
    for f in failures:
        print(f"stage-rewrites: FAIL {f}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
