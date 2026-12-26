"""Queries of several stages written by hand (derived tables, windows, NTILE buckets, set operations, names that differ
in case), and the files they read. `fuzz_r.py` asks them before its random ones and holds the answers to DuckDB's."""
import json
import datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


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


def queries(folder: Path):
    """The queries over their files, which it writes to `folder`: pairs of a name and the SQL."""
    build_reviewer_fixtures(folder)
    build_matrix_fixtures(folder)
    lines = Path(__file__).with_name("stage_queries.jsonl").read_text().splitlines()
    return [(q["name"], q["sql"].replace("/fx/", f"{folder}/")) for q in map(json.loads, lines)]
