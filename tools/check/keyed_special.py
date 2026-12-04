"""Compare adversarial grouped DOUBLE bits against an independent ordered-block fold and references."""
import itertools
import json
import math
import os
import struct
import subprocess
from dataclasses import dataclass
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

import prepare_keyed_k0


LEGACY_PATHS = ("hash_group_by", "coded_group_by", "ordered_parts", "owner_groups")
EXH_SPECIALS = [  # name, f64 bits, f32 bits (mirrors zpq-070/review/keyed-k2-nan-probe.py)
    ("pinf", 0x7ff0000000000000, 0x7f800000),
    ("ninf", 0xfff0000000000000, 0xff800000),
    ("qnan42", 0x7ff8000000000042, 0x7fc00042),
    ("nnan43", 0xfff8000000000043, 0xffc00043),
    ("dnan", 0x7ff8000000000000, 0x7fc00000),
    ("negzero", 0x8000000000000000, 0x80000000),
    ("one", 0x3ff0000000000000, 0x3f800000),
    ("snan", 0x7ff0000000000001, 0x7f800001),
]
EXH_LAYOUTS = {"same": (0, 0, 0), "split3": (0, 1, 2), "split12": (0, 0, 1), "split1_23": (0, 1, 1)}
EXH_SQL = "SELECT k, sum(u) AS su, avg(u) AS au, avg(v) AS av, sum(v) AS sv FROM '{path}' GROUP BY k"


@dataclass(frozen=True)
class TypedSnapshot:
    schema_types: tuple[tuple[str, str], ...]
    rows: tuple[tuple[object, ...], ...]


def _unpack_float_raw(raw: bytes, width: int) -> float:
    return struct.unpack("<f" if width == 4 else "<d", raw)[0]


def read_typed_parquet(path: Path) -> TypedSnapshot:
    table = pq.read_table(path).combine_chunks()
    with duckdb.connect() as db:
        db.execute("SET memory_limit='4GB'")
        other = db.execute("SELECT * FROM read_parquet(?)", [str(path)]).to_arrow_table().combine_chunks()
    if (table.schema.names != other.schema.names
            or [f.type for f in table.schema] != [f.type for f in other.schema]):
        raise AssertionError(f"PyArrow and DuckDB disagree on schema for {path}")

    def extract(tbl):
        raw = []
        for field, column in zip(tbl.schema, tbl.columns):
            if pa.types.is_floating(field.type):
                arr = column.chunk(0)
                raw.append((memoryview(arr.buffers()[1]), arr.offset, field.type.bit_width // 8))
            else:
                raw.append(None)
        rows = []
        for idx, row in enumerate(tbl.to_pylist()):
            cells = []
            for value, buf in zip(row.values(), raw):
                if value is not None and buf is not None:
                    data, off, width = buf
                    value = bytes(data[(off + idx) * width:(off + idx + 1) * width])
                cells.append(value)
            rows.append(tuple(cells))
        return tuple(rows)

    py_rows = extract(table)
    if py_rows != extract(other):
        raise AssertionError(f"PyArrow and DuckDB disagree on typed rows for {path}")
    schema_types = tuple((f.name, str(f.type)) for f in table.schema)
    return TypedSnapshot(schema_types=schema_types, rows=py_rows)


def compare_typed(
    ref: TypedSnapshot,
    got: TypedSnapshot,
    *,
    key_cols: int = 0,
    nan_equiv_cols: frozenset[str] = frozenset(),
    require_same_order: bool = True,
    label: str = "",
) -> int:
    """Release ruling acfaf1fc: two NaNs match in FLOAT/DOUBLE sum/avg; everything else matches bit-exactly."""
    if ref.schema_types != got.schema_types:
        raise AssertionError(f"{label}: schema type mismatch ref={ref.schema_types} got={got.schema_types}")
    if len(ref.rows) != len(got.rows):
        raise AssertionError(f"{label}: row count mismatch ref={len(ref.rows)} got={len(got.rows)}")

    if key_cols > 0 and not require_same_order:
        ref_map = {r[:key_cols]: r for r in ref.rows}
        got_map = {r[:key_cols]: r for r in got.rows}
        if ref_map.keys() != got_map.keys():
            raise AssertionError(f"{label}: group key sets differ")
        pairs = ((ref_map[k], got_map[k]) for k in ref_map)
    else:
        pairs = zip(ref.rows, got.rows)

    nan_equiv = 0
    for rrow, grow in pairs:
        if key_cols > 0 and rrow[:key_cols] != grow[:key_cols]:
            raise AssertionError(f"{label}: row key/order mismatch ref={rrow[:key_cols]} got={grow[:key_cols]}")
        key_repr = rrow[:key_cols] if key_cols > 0 else "?"
        for idx, ((name, typ), rv, gv) in enumerate(zip(ref.schema_types, rrow, grow)):
            if rv == gv:
                continue
            if rv is None or gv is None:
                raise AssertionError(f"{label}: NULL vs non-NULL mismatch at key={key_repr} col={name}: {rv!r} vs {gv!r}")
            if (name in nan_equiv_cols and typ in ("float", "double")
                    and isinstance(rv, bytes) and isinstance(gv, bytes)):
                rf = _unpack_float_raw(rv, len(rv))
                gf = _unpack_float_raw(gv, len(gv))
                if math.isnan(rf) and math.isnan(gf):
                    nan_equiv += 1
                    continue
            raise AssertionError(
                f"{label}: raw value mismatch at key={key_repr} col={name} ({typ}): "
                f"ref={rv!r} got={gv!r}"
            )
    return nan_equiv


def self_test_comparator() -> None:
    def snap(typ_u: str, typ_m: str, val_u, val_m) -> TypedSnapshot:
        return TypedSnapshot(
            schema_types=(("k", "string"), ("su", typ_u), ("mi", typ_m)),
            rows=(("k0", val_u, val_m),),
        )

    q42_d = struct.pack("<Q", 0x7ff8000000000042)
    n43_d = struct.pack("<Q", 0xfff8000000000043)
    dnan_d = struct.pack("<Q", 0x7ff8000000000000)
    q42_f = struct.pack("<I", 0x7fc00042)
    n43_f = struct.pack("<I", 0xffc00043)
    pzero_d = struct.pack("<d", 0.0)
    nzero_d = struct.pack("<d", -0.0)
    pinf_d = struct.pack("<d", math.inf)
    ninf_d = struct.pack("<d", -math.inf)

    if compare_typed(snap("double", "double", q42_d, q42_d), snap("double", "double", n43_d, q42_d),
                     key_cols=1, nan_equiv_cols=frozenset({"su"}), label="self-accept-d") != 1:
        raise AssertionError("self-test failed to count DOUBLE NaN equivalence")
    if compare_typed(snap("float", "double", q42_f, q42_d), snap("float", "double", n43_f, q42_d),
                     key_cols=1, nan_equiv_cols=frozenset({"su"}), label="self-accept-f") != 1:
        raise AssertionError("self-test failed to count FLOAT NaN equivalence")
    print(json.dumps({"self_test": "nan-equiv-sum-avg", "accepted": True}), flush=True)

    reject_cases = [
        ("min-nan-payload", snap("double", "double", q42_d, q42_d), snap("double", "double", q42_d, n43_d)),
        ("nan-vs-finite", snap("double", "double", dnan_d, q42_d), snap("double", "double", pzero_d, q42_d)),
        ("nan-vs-inf", snap("double", "double", dnan_d, q42_d), snap("double", "double", pinf_d, q42_d)),
        ("signed-zero", snap("double", "double", nzero_d, q42_d), snap("double", "double", pzero_d, q42_d)),
        ("inf-sign", snap("double", "double", pinf_d, q42_d), snap("double", "double", ninf_d, q42_d)),
        ("null-vs-nan", snap("double", "double", None, q42_d), snap("double", "double", dnan_d, q42_d)),
        ("null-vs-zero", snap("double", "double", None, q42_d), snap("double", "double", pzero_d, q42_d)),
        ("type-mismatch", snap("double", "double", pzero_d, q42_d), snap("float", "double", struct.pack("<f", 0.0), q42_d)),
        ("key-mismatch",
         TypedSnapshot((("k", "string"), ("su", "double")), (("k0", pzero_d),)),
         TypedSnapshot((("k", "string"), ("su", "double")), (("k1", pzero_d),))),
    ]
    for name, a, b in reject_cases:
        try:
            compare_typed(a, b, key_cols=1, nan_equiv_cols=frozenset({"su"}), label=name)
        except AssertionError:
            print(json.dumps({"self_test": name, "rejected": True}), flush=True)
            continue
        raise AssertionError(f"self-test failed to reject {name}")


def _assert_forced_keyed_route(paths: list[str], context: str) -> None:
    if "keyed_fold" not in paths:
        raise AssertionError(f"{context}: missing keyed_fold route in {paths}")
    for unexpected in LEGACY_PATHS:
        if unexpected in paths:
            raise AssertionError(f"{context}: forced keyed_fold reported legacy {unexpected} in {paths}")


def _run_typed_only(binary: Path, path: Path, out: Path, jobs: int, forced: bool, require_paths: bool):
    env = {k: v for k, v in os.environ.items() if not k.startswith("ZPQ_")}
    if forced:
        env["ZPQ_KEYED_RECORDS"] = "1"
    cmd = [
        str(binary), "query", "--query", EXH_SQL.replace("{path}", str(path)),
        "-j", str(jobs), "--max-memory", "4G", "--summary=json", "--format", "parquet", "-o", str(out),
    ]
    process = subprocess.run(cmd, capture_output=True, check=True, env=env)
    summaries = [json.loads(line) for line in process.stderr.splitlines() if line.startswith(b"{")]
    summary = [s for s in summaries if s.get("type") == "summary"]
    if len(summary) != 1 or not summary[0].get("ok"):
        raise AssertionError(f"{binary} j{jobs}: missing summary")
    paths = summary[0].get("paths")
    if require_paths and paths is None:
        raise AssertionError(f"{binary} j{jobs}: missing paths in summary")
    return read_typed_parquet(out), paths


def _neumaier_add(acc, v):
    if acc is None:
        return (v, 0.0)
    s, c = acc
    t = s + v
    if math.isfinite(t):
        if abs(s) >= abs(v):
            c += (s - t) + v
        else:
            c += (v - t) + s
        return (t, c)
    return (t, 0.0)


def _neumaier_merge(dst, src):
    if src is None:
        return dst
    if dst is None:
        return src
    out = _neumaier_add(dst, src[0])
    if src[1] != 0.0:
        out = _neumaier_add(out, src[1])
    return out


def _neumaier_result(acc):
    s, c = acc
    if not math.isfinite(s) or c == 0.0:
        return s
    return s + c


def check_bounds(binary, directory, run, references=None):
    # Each tuple places (1e16, -1e16, 1.0) across block boundaries; uncompensated folding loses 1.0 on "c"
    # (where -1e16 and 1.0 share block 7), whereas Neumaier-compensated folding preserves 1.0 on every key.
    probes = {"a": (0, 1, 2), "b": (0, 6, 7), "c": (0, 7, 8)}
    path = directory / "bounds-v1.parquet"
    schema = pa.schema([("k", pa.string()), ("v", pa.float64())])
    with pq.ParquetWriter(path, schema, use_dictionary=False) as writer:
        for rg in range(72):
            values = []
            for positions in probes.values():
                values.append(next((v for p, v in zip(positions, (1e16, -1e16, 1.0)) if p == rg), None))
            writer.write_table(pa.table({"k": list(probes), "v": values}, schema=schema))

    def fold_naive(positions, blocks, ceiling=False):
        total = 0.0
        for block in range(blocks):
            bias = blocks - 1 if ceiling else 0
            lo = (block * 72 + bias) // blocks
            hi = ((block + 1) * 72 + bias) // blocks
            values = [v for p, v in zip(positions, (1e16, -1e16, 1.0)) if lo <= p < hi]
            if values:
                partial = 0.0
                for v in values:
                    partial += v
                total += partial
        return struct.pack("<d", total)

    def fold_compensated(positions, blocks):
        total = None
        for block in range(blocks):
            lo = (block * 72) // blocks
            hi = ((block + 1) * 72) // blocks
            values = [v for p, v in zip(positions, (1e16, -1e16, 1.0)) if lo <= p < hi]
            if values:
                partial = None
                for v in values:
                    partial = _neumaier_add(partial, v)
                total = _neumaier_merge(total, partial)
        return struct.pack("<d", _neumaier_result(total))

    golden = {"a": struct.pack("<d", 1.0), "b": struct.pack("<d", 1.0),
              "c": struct.pack("<d", 1.0)}
    if fold_naive(probes["c"], 64) != struct.pack("<d", 0.0):
        raise AssertionError("bounds fixture no longer exhibits uncompensated block cancellation on 'c'")
    if {k: fold_compensated(p, 64) for k, p in probes.items()} != golden:
        raise AssertionError("64-block Neumaier fixture differs from exact 1.0 reference")
    sql = "SELECT k, sum(v) AS s FROM '{path}' GROUP BY k ORDER BY k"
    ref_goldens = {}
    for ref_name, ref_bin in (references or {}).items():
        ref_ans = run(ref_bin, path, directory, 1, require_paths=False, sql=sql)
        ref_goldens[ref_name] = ref_ans[:2]
    for jobs in (1, 2, 16, 64):
        answer = run(binary, path, directory, jobs, sql=sql)
        if dict(answer[1]) != golden:
            raise AssertionError(f"j{jobs}: incorrect compensated 64-block raw bits: {answer[1]}")
        if "keyed_fold" in answer[2][1]["paths"]:
            raise AssertionError(f"j{jobs}: unforced bounds run reported keyed_fold")
        forced = run(binary, path, directory, jobs, force={"ZPQ_KEYED_RECORDS": "1"}, sql=sql)
        if dict(forced[1]) != golden:
            raise AssertionError(f"j{jobs}: forced K2 fold incorrect compensated 64-block raw bits: {forced[1]}")
        _assert_forced_keyed_route(forced[2][1]["paths"], f"bounds j{jobs}")
        print(f"bounds: jobs={jobs} compensated goldens matched (unforced + keyed_fold)", flush=True)


def check_exhaustive_nan(binary, directory, references=None, jobs_list=(1, 2, 16, 64)):
    refs = references or {}

    def f64(bits):
        return struct.unpack("<d", struct.pack("<Q", bits))[0]

    def f32(bits):
        return struct.unpack("<f", struct.pack("<I", bits))[0]

    for coded in (False, True):
        enc = "coded" if coded else "plain"
        path = directory / f"exh-{enc}.parquet"
        keys, rgs, u, v = [], [], [], []
        seqs = list(itertools.product(range(len(EXH_SPECIALS)), repeat=3))
        for lname, lay in EXH_LAYOUTS.items():
            for si, seq in enumerate(seqs):
                for pos, sp in enumerate(seq):
                    keys.append(f"{lname}:{si}")
                    rgs.append(lay[pos])
                    u.append(f64(EXH_SPECIALS[sp][1]))
                    v.append(f32(EXH_SPECIALS[sp][2]))
        for rg in range(4):
            keys.append("pad")
            rgs.append(rg)
            u.append(1.0)
            v.append(1.0)
        order = np.argsort(np.array(rgs), kind="stable")
        keys, rgs, u, v = ([arr[i] for i in order] for arr in (keys, rgs, u, v))
        table = pa.table({"k": pa.array(keys), "u": pa.array(u, type=pa.float64()), "v": pa.array(v, type=pa.float32())})
        with pq.ParquetWriter(path, table.schema, use_dictionary=coded) as writer:
            for rg in range(4):
                writer.write_table(table.take([i for i, r in enumerate(rgs) if r == rg]))
        assert pq.ParquetFile(path).metadata.num_row_groups == 4

    forced_ref_snap = None
    unforced_ref_snap = None
    nan_cols = frozenset({"su", "au", "av", "sv"})
    for enc in ("coded", "plain"):
        path = directory / f"exh-{enc}.parquet"
        for jobs in jobs_list:
            cand_auto, cand_auto_paths = _run_typed_only(
                binary, path, directory / f"exh-{enc}-auto-{jobs}.parquet", jobs, False, True
            )
            if "keyed_fold" in cand_auto_paths:
                raise AssertionError(f"exhaustive {enc} j{jobs}: unforced reported keyed_fold")
            if unforced_ref_snap is None:
                unforced_ref_snap = cand_auto
            else:
                compare_typed(unforced_ref_snap, cand_auto, key_cols=1, require_same_order=False,
                              label=f"exh-unforced:{enc}:j{jobs}")

            ref_snaps = {}
            for rname, rbin in refs.items():
                rsnap, _ = _run_typed_only(
                    rbin, path, directory / f"exh-{enc}-{rname}-{jobs}.parquet", jobs, False, False
                )
                compare_typed(rsnap, cand_auto, key_cols=1, require_same_order=False,
                              label=f"exh-unforced-vs-{rname}:{enc}:j{jobs}")
                ref_snaps[rname] = rsnap

            forced_snap, forced_paths = _run_typed_only(
                binary, path, directory / f"exh-{enc}-forced-{jobs}.parquet", jobs, True, True
            )
            _assert_forced_keyed_route(forced_paths, f"exhaustive {enc} j{jobs}")
            if forced_ref_snap is None:
                forced_ref_snap = forced_snap
            else:
                compare_typed(forced_ref_snap, forced_snap, key_cols=1, require_same_order=False,
                              label=f"exh-forced-invariance:{enc}:j{jobs}")

            auto_nan = compare_typed(cand_auto, forced_snap, key_cols=1, nan_equiv_cols=nan_cols,
                                     require_same_order=False, label=f"exh-forced-vs-auto:{enc}:j{jobs}")
            ref_nans = {}
            for rname, rsnap in ref_snaps.items():
                ref_nans[rname] = compare_typed(rsnap, forced_snap, key_cols=1, nan_equiv_cols=nan_cols,
                                                require_same_order=False,
                                                label=f"exh-forced-vs-{rname}:{enc}:j{jobs}")
            both_nan_cells = sum(
                1
                for row in forced_snap.rows
                for idx, (name, typ) in enumerate(forced_snap.schema_types)
                if name in nan_cols and typ in ("float", "double")
                and isinstance(row[idx], bytes) and math.isnan(_unpack_float_raw(row[idx], len(row[idx])))
            )
            if both_nan_cells == 0:
                raise AssertionError(f"exhaustive {enc} j{jobs}: expected both-NaN cells to occur")
            for rname, n in ref_nans.items():
                if n != auto_nan:
                    raise AssertionError(f"exhaustive {enc} j{jobs}: {rname} nan_equiv={n} != auto_nan={auto_nan}")
            print(json.dumps({
                "case": f"exhaustive_nan:{enc}",
                "jobs": jobs,
                "groups": len(forced_snap.rows),
                "cells": len(forced_snap.rows) * 4,
                "keyed_fold_participated": True,
                "keyed_paths": forced_paths,
                "references": sorted(refs),
                "auto_nan_equiv": auto_nan,
                "release_nan_equiv": ref_nans.get("release"),
                "pin_nan_equiv": ref_nans.get("pin"),
                "non_nan_diffs": 0,
            }), flush=True)


def check(binary, directory, run, references=None):
    self_test_comparator()
    refs = references or {}
    check_bounds(binary, directory, run, references=refs)
    paths = []
    for index in range(4):
        path = directory / f"special-{'coded' if index < 2 else 'plain'}-{index % 2}.parquet"
        prepare_keyed_k0.write(path, index % 2, index < 2)
        paths.append(path)
    groups = []
    for path in paths[:2]:
        parquet = pq.ParquetFile(path)
        groups.extend(parquet.read_row_group(i, columns=["r", "s", "k", "u", "selected"]).to_pylist()
                      for i in range(parquet.num_row_groups))
    bits = {struct.unpack("<Q", struct.pack("<d", row["u"]))[0]
            for group in groups for row in group if row["u"] is not None}
    required = {0, 0x8000000000000000, 0x7ff0000000000000, 0xfff0000000000000, 0x7ff8000000000042}
    if not required.issubset(bits) or not any(all(row["u"] is None for row in group) for group in groups):
        raise AssertionError("fixture lost a special bit pattern or an all-NULL group")
    totals, naive_totals, counts = {}, {}, {}
    blocks = min(64, len(groups))
    for block in range(blocks):
        partial = {}
        naive_partial = {}
        for group in groups[block * len(groups) // blocks:(block + 1) * len(groups) // blocks]:
            for row in group:
                r = row["r"]
                if not row["selected"] or r % 101 == 0 or r % 103 == 0 or r % 107 == 0:
                    continue
                key = row["s"], row["k"]
                counts[key] = counts.get(key, 0) + 1
                value = row["u"]
                if value is not None:
                    if not math.isfinite(value):
                        raise AssertionError("non-finite value in finite reference")
                    partial[key] = _neumaier_add(partial.get(key), value)
                    naive_partial[key] = naive_partial.get(key, 0.0) + value
        for key, value in partial.items():
            totals[key] = _neumaier_merge(totals.get(key), value)
        for key, value in naive_partial.items():
            naive_totals[key] = naive_totals.get(key, 0.0) + value
    if not any(struct.pack("<d", _neumaier_result(totals[k])) != struct.pack("<d", naive_totals[k]) for k in totals):
        raise AssertionError("fixture does not distinguish Neumaier-compensated and naive sums")
    expected = {key: (struct.pack("<d", _neumaier_result(totals[key])) if key in totals else None, count)
                for key, count in counts.items()}
    sql = ("SELECT s, k, sum(u) AS su, count(*) AS c FROM '{path}' WHERE selected "
           "AND r % 101 != 0 AND r % 103 != 0 AND r % 107 != 0 GROUP BY s, k")
    reference = None
    ref_pairs = {}
    for encoding in ("coded", "plain"):
        fixture = directory / f"special-{encoding}-*.parquet"
        for jobs in (1, 2, 16, 64):
            result = run(binary, fixture, directory, jobs, sql=sql)
            values = {(row[0], row[1]): (row[2], row[3]) for row in result[1]}
            if values != expected:
                raise AssertionError(f"{encoding} j{jobs}: ordered-block result differs")
            if "keyed_fold" in result[2][1]["paths"]:
                raise AssertionError(f"{encoding} j{jobs}: unforced special reported keyed_fold")
            if reference is None:
                reference = result[:2]
            elif result[:2] != reference:
                raise AssertionError(f"{encoding} j{jobs}: ordered result differs")
            for rname, rbin in refs.items():
                if rname not in ref_pairs:
                    ref_res = run(rbin, fixture, directory, 1, require_paths=False, sql=sql)
                    if ref_res[:2] != reference:
                        raise AssertionError(f"{rname} special finite differs from unforced")
                    ref_pairs[rname] = ref_res[:2]
            forced = run(binary, fixture, directory, jobs, force={"ZPQ_KEYED_RECORDS": "1"}, sql=sql)
            if forced[:2] != reference:
                raise AssertionError(f"{encoding} j{jobs}: forced K2 fold special result differs")
            for rname, rpair in ref_pairs.items():
                if forced[:2] != rpair:
                    raise AssertionError(f"{encoding} j{jobs}: forced K2 fold special differs from {rname}")
            _assert_forced_keyed_route(forced[2][1]["paths"], f"special {encoding} j{jobs}")
            print(f"special: encoding={encoding} jobs={jobs} groups={len(values)} "
                  f"paths={','.join(result[2][1]['paths'])} keyed={','.join(forced[2][1]['paths'])}", flush=True)
    special_sql = ("SELECT s, k, sum(u) AS su, min(u) AS lo, max(u) AS hi, avg(v) AS av "
                   "FROM '{path}' GROUP BY s, k")
    reference = None
    ref_snaps = {}
    forced_reference = None
    forced_ref_snap = None
    for encoding in ("coded", "plain"):
        fixture = directory / f"special-{encoding}-*.parquet"
        for jobs in (1, 2, 16, 64):
            result = run(binary, fixture, directory, jobs, sql=special_sql)
            auto_snap = read_typed_parquet(directory / f"answer-{jobs}-auto.parquet")
            if "keyed_fold" in result[2][1]["paths"]:
                raise AssertionError(f"{encoding} j{jobs}: unforced nonfinite reported keyed_fold")
            if reference is None:
                reference = result[:2]
            elif result[:2] != reference:
                raise AssertionError(f"{encoding} j{jobs}: non-finite bits or validity differ")
            for rname, rbin in refs.items():
                r_out = directory / f"answer-{rname}-{encoding}-{jobs}.parquet"
                r_env = {k: v for k, v in os.environ.items() if not k.startswith("ZPQ_")}
                r_cmd = [str(rbin), "query", "--query", special_sql.replace("{path}", str(fixture)),
                         "-j", str(jobs), "--summary=json", "--format", "parquet", "-o", str(r_out)]
                subprocess.run(r_cmd, capture_output=True, check=True, env=r_env)
                rsnap = read_typed_parquet(r_out)
                compare_typed(rsnap, auto_snap, key_cols=2, label=f"nonfinite-auto-vs-{rname}:{encoding}:j{jobs}")
                ref_snaps[(rname, encoding, jobs)] = rsnap

            forced = run(binary, fixture, directory, jobs, force={"ZPQ_KEYED_RECORDS": "1"}, sql=special_sql)
            forced_snap = read_typed_parquet(directory / f"answer-{jobs}-forced.parquet")
            _assert_forced_keyed_route(forced[2][1]["paths"], f"nonfinite {encoding} j{jobs}")
            if forced_reference is None:
                forced_reference = forced[:2]
                forced_ref_snap = forced_snap
            elif forced[:2] != forced_reference:
                raise AssertionError(f"{encoding} j{jobs}: forced K2 fold nonfinite result not worker-invariant")
            else:
                compare_typed(forced_ref_snap, forced_snap, key_cols=2,
                              label=f"nonfinite-forced-invariance:{encoding}:j{jobs}")
            if forced[0] != reference[0]:
                raise AssertionError(f"{encoding} j{jobs}: forced K2 fold nonfinite stdout differs")
            auto_nan = compare_typed(auto_snap, forced_snap, key_cols=2, nan_equiv_cols=frozenset({"su", "av"}),
                                     label=f"nonfinite-forced-vs-auto:{encoding}:j{jobs}")
            ref_nans = {}
            for rname in refs:
                ref_nans[rname] = compare_typed(
                    ref_snaps[(rname, encoding, jobs)], forced_snap, key_cols=2,
                    nan_equiv_cols=frozenset({"su", "av"}),
                    label=f"nonfinite-forced-vs-{rname}:{encoding}:j{jobs}",
                )
            print(json.dumps({
                "case": f"special:nonfinite:{encoding}",
                "jobs": jobs,
                "groups": len(forced_snap.rows),
                "keyed_fold_participated": True,
                "keyed_paths": forced[2][1]["paths"],
                "references": sorted(refs),
                "auto_nan_equiv": auto_nan,
                "release_nan_equiv": ref_nans.get("release"),
                "pin_nan_equiv": ref_nans.get("pin"),
                "non_nan_diffs": 0,
            }), flush=True)
    check_exhaustive_nan(binary, directory, references=refs)
