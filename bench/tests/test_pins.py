"""bench/pins.json: the cells it holds, what binds it to them, and which engines' answers it judges.

    .venv/bin/python -m unittest discover -s bench/tests
"""

import hashlib
import json
import tempfile
import unittest
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

from bench import lane, suites

LEGACY_DECIMAL_PINS = ["pdsh/ours-snappy-sf10/1", "reads-sf1/li_snappy/LS2_q6", "reads-sf1/li_zstd/LZ2_q6"]
FLOAT_AGG_PINS = [
    "pdsh/publisher-sf1/1", "pdsh/publisher-sf1/6", "pdsh/publisher-sf10/1", "pdsh/publisher-sf10/6",
    "pdsh/ours-snappy-sf30/1", "pdsh/ours-snappy-sf30/6",
    "reads-sf1/bench100/B1_fullscan", "reads-sf1/bench100/B2_proj3", "reads-sf1/bench100/B3_filter_broad",
    "reads-sf1/bench100/B4_filter_selective", "reads-sf1/bench100/B5_simple_agg",
    "neighbours/parts/sibling_type", "neighbours/parts/function", "neighbours/owner/sibling_type",
]
HELD = FLOAT_AGG_PINS + LEGACY_DECIMAL_PINS


def pins():
    return json.loads(suites.PINS.read_text(), parse_float=Decimal)


def planned():
    return {c["id"]: c for c in suites.pdsh() + suites.reads() + suites.neighbours()}


def fake_parquet(path, footer):
    path.write_bytes(b"PAR1" + b"\0" * 64 + footer + len(footer).to_bytes(4, "little") + b"PAR1")


class Pins(unittest.TestCase):
    def test_the_seventeen_held_cells_are_pinned_and_controls_are_not(self):
        self.assertEqual(sorted(pins()), sorted(HELD))
        all_planned = planned()
        self.assertIn("pdsh/ours-snappy-sf10/6", all_planned)
        self.assertIn("neighbours/owner/limit_5000", all_planned)
        self.assertNotIn("pdsh/ours-snappy-sf10/6", pins())
        self.assertNotIn("neighbours/owner/limit_5000", pins())

    def test_each_pin_names_the_fixture_and_the_query_of_its_case(self):
        for id_, p in pins().items():
            case = planned()[id_]
            self.assertEqual([str(suites.DATA / p["input"]["path"])], case["inputs"], id_)
            self.assertEqual(p["query_sha256"], suites.query_sha256(case), id_)
            for digest in (p["input"]["sha256"], p["input"]["footer_sha256"], p["query_sha256"]):
                self.assertEqual(len(digest), 64, id_)
            self.assertTrue(p["why"], id_)

    def test_each_value_is_its_columns_type_written_as_zpq_prints_it(self):
        for id_, p in pins().items():
            self.assertEqual(list(p["types"]), list(p["rows"][0]), id_)
            for row in p["rows"]:
                for name, ty in p["types"].items():
                    v = row[name]
                    if ty.startswith("DECIMAL"):
                        precision, scale = map(int, ty[8:-1].split(","))
                        # The type's scale, trailing zeros kept: zpq prints 377518399.00 for a DECIMAL(38,2).
                        self.assertEqual(-v.as_tuple().exponent, scale, (id_, name))
                        self.assertLessEqual(len(v.as_tuple().digits), precision, (id_, name))
                    elif ty == "DOUBLE":
                        self.assertEqual(str(v), repr(float(v)), (id_, name))  # the shortest text of one binary64
                    elif ty in ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "TIMESTAMP"):
                        self.assertIsInstance(v, int, (id_, name))
                        if ty == "TINYINT":
                            self.assertTrue(-128 <= v <= 127, (id_, name, v))
                    else:
                        self.assertEqual((ty, type(v)), ("VARCHAR", str), (id_, name))

    def test_a_zpq_arm_of_a_pinned_cell_answers_to_the_pin_and_every_other_arm_to_the_truth(self):
        # Legacy exact DECIMAL pin: zpq arms answer to the pin, rivals keep the case's truth.
        legacy_case = planned()["reads-sf1/li_snappy/LS2_q6"]
        truth = legacy_case["truth"]
        old = {"compare": truth["mode"], "sql": truth["sql"], "setup": truth["setup"], "ranks": truth["ranks"]}
        self.assertEqual(lane.spec(legacy_case, "zpq"), {**old, "text_numbers": False})
        legacy_case["pin"] = {"rows": suites.dumps(pins()[legacy_case["id"]]["rows"]), "why": "w"}
        pinned = lane.spec(legacy_case, "zpq")
        self.assertEqual((pinned["compare"], pinned["why"], "sql" in pinned), ("pinned", "w", False))
        self.assertEqual(json.loads(pinned["rows"], parse_float=Decimal), pins()[legacy_case["id"]]["rows"])
        self.assertEqual(lane.spec(legacy_case, "duckdb"), {**old, "text_numbers": True})
        self.assertEqual(lane.spec(legacy_case, "polars"), {**old, "text_numbers": False})

        # Exact-reference float-aggregate pin: every measured engine answers to the same independent exact truth.
        float_case = planned()["pdsh/publisher-sf1/6"]
        p = pins()[float_case["id"]]
        float_case["pin"] = {
            "rows": suites.dumps(p["rows"]),
            "why": p["why"],
            "column_types": [{"name": k, "type": v} for k, v in p["types"].items()],
            "float_agg": p["float_agg"],
        }
        for kind, expect_text_numbers in (("zpq", False), ("duckdb", True), ("polars", False)):
            sp = lane.spec(float_case, kind)
            self.assertEqual(sp["compare"], "pinned", kind)
            self.assertEqual(sp["text_numbers"], expect_text_numbers, kind)
            self.assertEqual(sp["float_agg"], p["float_agg"], kind)
            self.assertNotIn("sql", sp, kind)

    def test_float_agg_pins_carry_exact_rationals_consistent_with_typed_rows(self):
        all_pins = pins()
        all_planned = planned()
        float_ids = set(FLOAT_AGG_PINS)
        for id_, p in all_pins.items():
            if id_ not in float_ids:
                self.assertNotIn("float_agg", p, id_)
                continue
            fa = p["float_agg"]
            self.assertEqual(fa["max_ulps"], 4, id_)
            self.assertEqual(len(fa["exact_rows"]), len(p["rows"]), id_)
            for col in fa["columns"]:
                self.assertIn(p["types"][col], ("DOUBLE", "FLOAT", "REAL"), (id_, col))
            for row, er in zip(p["rows"], fa["exact_rows"], strict=True):
                for col in fa["columns"]:
                    self.assertEqual(float(Fraction(er[col])), float(row[col]), (id_, col))
            if id_.startswith("neighbours/"):
                tn = fa["top_n"]
                self.assertIn(tn["key_column"], p["types"], id_)
                self.assertIn(tn["value_column"], fa["columns"], id_)
                self.assertTrue(tn["descending"], id_)
                self.assertEqual(tn["secondary_key_asc"], all_planned[id_]["truth"]["ranks"] == [1, 0], id_)
                self.assertIsInstance(tn["peers"], list, id_)
            else:
                self.assertNotIn("top_n", fa, id_)

    def test_the_request_to_the_judge_keeps_every_digit_of_a_pinned_decimal(self):
        digits = Decimal("559276670892.116819")  # eighteen digits: a float holds fifteen to seventeen
        self.assertNotEqual(Decimal(repr(float(digits))), digits)
        case = {"inputs": ["f"], "truth": planned()["pdsh/publisher-sf1/6"]["truth"],
                "pin": {"rows": suites.dumps([{"k": "A", "v": digits}]), "why": "w"}}
        line = suites.dumps({"fixture": "f", "spec": lane.spec(case, "zpq")})
        self.assertNotIn("\n", line)
        self.assertEqual(json.loads(line, parse_float=Decimal)["spec"]["rows"], [{"k": "A", "v": digits}])

    def test_a_case_that_drifted_from_its_pin_fails_planning_and_one_that_did_not_takes_it(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            fake_parquet(root / "lineitem.parquet", b"footer-bytes")
            fake = root / "lineitem.parquet"
            self.assertEqual(suites.footer_sha256(fake), hashlib.sha256(b"footer-bytes").hexdigest())
            case = {"id": "x/y/1", "inputs": [str(root / "lineitem.parquet")],
                    "zpq": ["query", "--query", f"SELECT 1 FROM '{root / 'lineitem.parquet'}'"]}
            pin = {"input": {"path": "lineitem.parquet", "bytes": (root / "lineitem.parquet").stat().st_size,
                             "footer_sha256": suites.footer_sha256(root / "lineitem.parquet")},
                   "query_sha256": suites.query_sha256(case), "rows": [{"v": 1.5}], "why": "w"}
            (root / "pins.json").write_text(json.dumps({"x/y/1": pin}))
            old = suites.DATA, suites.PINS
            suites.DATA, suites.PINS = root, root / "pins.json"
            try:
                self.assertEqual(suites.pin([dict(case)])[0]["pin"], {"rows": '[{"v":1.5}]', "why": "w"})
                self.assertNotIn("pin", suites.pin([{"id": "other", "inputs": [], "zpq": []}])[0])
                moved = dict(case, zpq=case["zpq"][:-1] + ["SELECT 2"])  # another query
                with self.assertRaises(SystemExit):
                    suites.pin([moved])
                fake_parquet(root / "lineitem.parquet", b"another-bytes")  # same size, another footer
                with self.assertRaises(SystemExit):
                    suites.pin([dict(case)])
            finally:
                suites.DATA, suites.PINS = old


class PinScoring(unittest.TestCase):
    @staticmethod
    def _header(reps=3):
        return {"lane": "cold", "host": "h", "sha": "abc1234567890", "reps": reps, "psi": True, "smoke": False}

    @staticmethod
    def _rec(case, engine, elapsed_ns=10, status="ok", rep=1, **extra):
        r = {"case": case, "engine": engine, "rep": rep, "round": 0, "status": status, "elapsed_ns": elapsed_ns,
             "rss_bytes": 100, "rows": 1, "check": "ok", "cpu_user_ns": 1, "cpu_sys_ns": 0, "io_read_bytes": 0,
             "io_write_bytes": 0, "io_read_ops": 0, "io_write_ops": 0, "minor_faults": 0, "major_faults": 0,
             "voluntary_ctx": 0, "involuntary_ctx": 0, "psi_cpu_some_ns": 0, "psi_io_some_ns": 0,
             "psi_mem_some_ns": 0, "dmesg": ""}
        r.update(extra)
        return r

    def _cohort(self, case, zpq_ns, duck_ns, polars_ns, reps=3, **overrides):
        out = []
        for rep in range(1, reps + 1):
            for engine, ns in (("zpq", zpq_ns), ("duckdb20", duck_ns), ("polars", polars_ns)):
                extra = dict(overrides.get(engine, {}))
                out.append(self._rec(case, engine, elapsed_ns=ns, rep=rep, **extra))
        return out

    def test_observed_rival_failure_and_mixed_cells(self):
        from bench import score

        pinned_ids = sorted(pins())
        pin_a, pin_b = "pdsh/publisher-sf1/6", "reads-sf1/li_snappy/LS2_q6"
        self.assertIn(pin_a, pinned_ids)
        self.assertIn(pin_b, pinned_ids)
        planned_cases = [pin_a, pin_b, "expr/unpinned/fast", "expr/unpinned/both_wrong", "expr/unpinned/verified"]
        records = (
            self._cohort(pin_a, 25, 50, 10, polars={"status": "wrong", "reason": "row 0: overflow mismatch"})
            + self._cohort(pin_b, 30, 10, 20,
                           duckdb20={"status": "ok", "validation": "wrong", "check": "row 0 decimal mismatch"})
            + self._cohort("expr/unpinned/fast", 20, 40, 10,
                           polars={"status": "wrong", "reason": "unpinned wrong"})
            + self._cohort("expr/unpinned/both_wrong", 25, 10, 10,
                           duckdb20={"status": "wrong", "reason": "bad d"},
                           polars={"status": "wrong", "reason": "bad p"})
            + self._cohort("expr/unpinned/verified", 30, 20, 60)
        )
        scored = score.score(self._header(), records, planned_cases)
        bar = scored["ship_bar"]
        self.assertEqual(bar["beats"], {"duckdb20": 2, "polars": 1})
        self.assertEqual(bar["comparable"], {"duckdb20": 3, "polars": 2})
        self.assertEqual(bar["behind_cases"], 4)
        self.assertEqual(bar["behind"], 2)  # pin_b (30/20=1.5x) and expr/unpinned/verified (30/20=1.5x)
        self.assertEqual(bar["over_1_5x"], 0)
        expected_gm = (0.5 * 1.5 * 0.5 * 1.5) ** 0.25
        self.assertAlmostEqual(bar["geomean"], expected_gm, places=9)
        self.assertEqual(len(bar["rival_incorrect"]), 5)
        self.assertTrue(all(x["label"] == "rival answer incorrect: not timed" for x in bar["rival_incorrect"]))
        reasons = {(x["case"], x["engine"]): x["reason"] for x in bar["rival_incorrect"]}
        self.assertEqual(reasons[(pin_a, "polars")], "row 0: overflow mismatch")
        self.assertEqual(reasons[(pin_b, "duckdb20")], "row 0 decimal mismatch")
        rendered = score.render(scored)
        self.assertIn("zpq beats duckdb20: 2/3", rendered)
        self.assertIn("zpq beats polars: 1/2", rendered)
        self.assertIn("behind the best rival 2/4", rendered)
        self.assertIn("rival answer incorrect: not timed", rendered)
        self.assertIn("row 0: overflow mismatch", rendered)

    def test_missing_incomplete_unjudged_and_runtime_failures_distinct(self):
        from bench import score

        planned_cases = ["c/runtime_fail", "c/missing", "c/incomplete", "c/unjudged", "c/legacy"]
        records = (
            self._cohort("c/runtime_fail", 20, 10, 10,
                         duckdb20={"status": "timeout", "reason": "10s"},
                         polars={"status": "failed", "reason": "oom"})
            + [r for r in self._cohort("c/missing", 20, 40, 10) if r["engine"] != "polars"]
            + [r for r in self._cohort("c/incomplete", 20, 40, 10)
               if not (r["engine"] == "polars" and r["rep"] == 3)]
            + self._cohort("c/unjudged", 20, 40, 10, polars={"validation": "unchecked"})
            + self._cohort("c/legacy", 20, 40, 40)
        )
        scored = score.score(self._header(), records, planned_cases)
        bar = scored["ship_bar"]
        self.assertEqual(bar["beats"], {"duckdb20": 5, "polars": 2})  # runtime fail + c/legacy only
        self.assertEqual(bar["comparable"], {"duckdb20": 5, "polars": 5})
        self.assertEqual(bar["rival_incorrect"], [])
        self.assertEqual({(x["case"], x["engine"]): x["status"] for x in bar["rival_unjudged"]},
                         {("c/missing", "polars"): "missing",
                          ("c/incomplete", "polars"): "incomplete",
                          ("c/unjudged", "polars"): "unjudged"})
        self.assertIn("incomplete", scored["cells"]["c/incomplete"]["polars"])
        self.assertIn("unjudged", scored["cells"]["c/unjudged"]["polars"])
        self.assertIn("median_ns", scored["cells"]["c/legacy"]["polars"])

    def test_same_engine_confirmations_and_historical_render_preserved(self):
        from bench import score

        pin_id = "pdsh/publisher-sf1/1"
        records = self._cohort(pin_id, 16, 40, 10, polars={"status": "wrong", "reason": "bad"})
        for rep, ns in ((1, 9), (2, 10), (3, 11)):
            records.append(self._rec(pin_id, "zpq_prev", elapsed_ns=ns, rep=rep))
        scored = score.score(self._header(), records, [pin_id])
        self.assertEqual(score.confirmations(scored), [pin_id])
        self.assertEqual(scored["control"]["cases"], 1)
        self.assertAlmostEqual(scored["control"]["geomean"], 1.6, places=9)
        old_style = {
            "lane": "cold", "host": "h", "sha": "abc1234567890", "verdict": "COMPLETE",
            "quarantine_share": 0.0, "quarantined": {}, "pending_rerun": [], "missing": [],
            "psi": True, "control": None, "bounds": None, "cells": {},
            "ship_bar": {"cases": 1, "quarantined": 0, "beats": {"duckdb20": 1, "polars": 1},
                         "behind": 0, "over_1_5x": 0, "zpq_failed": [], "geomean": 0.5, "met": True, "worst": []},
        }
        rendered = score.render(old_style)
        self.assertIn("zpq beats duckdb20: 1/1", rendered)
        self.assertIn("behind the best rival 0/1", rendered)

    def test_long_rival_judge_reason_preserved_past_160_chars(self):
        import json
        from bench import score

        long_check = "  row 0 sum_charge mismatch: " + ("x" * 170) + " | TAIL_CHECK_TOKEN_98765  "
        long_reason = "  answer diff: " + ("y" * 170) + " | TAIL_REASON_TOKEN_43210  "
        self.assertGreater(len(long_check), 200)
        self.assertGreater(len(long_reason), 200)
        planned_cases = ["pdsh/publisher-sf1/6", "expr/unpinned/long_reason"]
        records = (
            self._cohort("pdsh/publisher-sf1/6", 20, 40, 60,
                         duckdb20={"status": "wrong", "validation": "wrong", "check": long_check})
            + self._cohort("expr/unpinned/long_reason", 20, 40, 60,
                           polars={"status": "wrong", "reason": long_reason})
        )
        scored = score.score(self._header(), records, planned_cases)
        payload = json.loads(json.dumps(scored))

        def assert_structured():
            self.assertEqual(payload["cells"]["pdsh/publisher-sf1/6"]["duckdb20"]["failed"], f"wrong: {long_check}")
            self.assertEqual(payload["cells"]["expr/unpinned/long_reason"]["polars"]["failed"], f"wrong: {long_reason}")
            reasons = {(x["case"], x["engine"]): x for x in payload["ship_bar"]["rival_incorrect"]}
            self.assertEqual(reasons[("pdsh/publisher-sf1/6", "duckdb20")]["label"],
                             "rival answer incorrect: not timed")
            self.assertEqual(reasons[("pdsh/publisher-sf1/6", "duckdb20")]["reason"], long_check)
            self.assertEqual(reasons[("expr/unpinned/long_reason", "polars")]["reason"], long_reason)

        assert_structured()
        rendered = score.render(payload)
        assert_structured()
        self.assertIn("rival answer incorrect: not timed", rendered)
        self.assertIn(f"({long_check[:160]})", rendered)
        self.assertIn(f"({long_reason[:160]})", rendered)
        self.assertNotIn("TAIL_CHECK_TOKEN_98765", rendered)
        self.assertNotIn("TAIL_REASON_TOKEN_43210", rendered)
        self.assertEqual(score.failure_reason({"failed": "wrong:   keep  "}), "  keep  ")
        self.assertEqual(score.failure_reason({"failed": "wrong:legacy"}), "legacy")
        self.assertEqual(score.failure_reason({"failed": "wrong: "}), "")
        self.assertEqual(score.failure_reason({"failed": "wrong:"}), "")
        self.assertEqual(score.failure_reason({"failed": "wrong"}), "")


class PinnedJudgeRoundTrip(unittest.TestCase):
    def test_pinned_judge_roundtrip_pass_one_ulp_and_decimal18(self):
        import math
        import os
        import sys
        import tempfile
        from bench import lane

        root = Path(__file__).resolve().parents[2]
        env_bin = os.environ.get("ZPQ_CHECK_BIN")
        zpq_check = Path(env_bin) if env_bin else root / "zig-out/bin/zpq-check"
        self.assertTrue(zpq_check.is_file(), f"missing zpq-check binary: {zpq_check}")
        cpus = sorted(os.sched_getaffinity(0))[:1] if hasattr(os, "sched_getaffinity") else [0]
        exact_dec = Decimal("559276670892.116819")
        float_rounded_dec = Decimal(repr(float(exact_dec)))
        self.assertNotEqual(float_rounded_dec, exact_dec)
        one_ulp = math.nextafter(1.0, 2.0)

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            fixture = td_path / "f.parquet"
            fixture.write_bytes(b"PAR1")
            case = {
                "id": "pin/roundtrip",
                "inputs": [str(fixture)],
                "pin": {"rows": suites.dumps([{"k": "A", "x": 1.0, "d": exact_dec}]), "why": "roundtrip test"},
            }
            ans_ok = td_path / "ok.jsonl"
            ans_ok.write_text('{"k":"A","x":1.0,"d":559276670892.116819}\n')
            ans_ulp = td_path / "ulp.jsonl"
            ans_ulp.write_text(f'{{"k":"A","x":{one_ulp!r},"d":559276670892.116819}}\n')
            ans_dec_float = td_path / "dec_float.jsonl"
            ans_dec_float.write_text(f'{{"k":"A","x":1.0,"d":{float_rounded_dec}}}\n')

            judge = lane.Judge(zpq_check, "missing-duckdb", sys.executable, cpus, None)
            try:
                ok, reason = judge(case, ans_ok, parquet=False, kind="zpq")
                self.assertTrue(ok, reason)

                ok_ulp, reason_ulp = judge(case, ans_ulp, parquet=False, kind="zpq")
                self.assertFalse(ok_ulp)
                self.assertTrue(reason_ulp)

                ok_dec, reason_dec = judge(case, ans_dec_float, parquet=False, kind="zpq")
                self.assertFalse(ok_dec)
                self.assertTrue(reason_dec)
            finally:
                judge.close()

    def test_float_agg_exact_reference_boundaries_types_schema_and_nonfloats(self):
        import math
        import os
        import struct
        import sys
        import tempfile
        from bench import lane

        root = Path(__file__).resolve().parents[2]
        env_bin = os.environ.get("ZPQ_CHECK_BIN")
        zpq_check = Path(env_bin) if env_bin else root / "zig-out/bin/zpq-check"
        self.assertTrue(zpq_check.is_file(), f"missing zpq-check binary: {zpq_check}")
        cpus = sorted(os.sched_getaffinity(0))[:1] if hasattr(os, "sched_getaffinity") else [0]

        def f64_step(x, steps):
            bits = struct.unpack(">Q", struct.pack(">d", x))[0]
            return struct.unpack(">d", struct.pack(">Q", bits + steps))[0]

        def f32_step(x, steps):
            bits = struct.unpack(">I", struct.pack(">f", x))[0]
            return struct.unpack(">f", struct.pack(">I", bits + steps))[0]

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            fixture = td_path / "f.parquet"
            fixture.write_bytes(b"PAR1")

            def write_ans(name, rows):
                p = td_path / f"{name}.jsonl"
                p.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
                return p

            # 1. Exact 4-ULP pass / 5-ULP fail on DOUBLE + exact non-aggregate DOUBLE + exact BIGINT/VARCHAR/TIMESTAMP
            exact_mid = "22517998136852482/22517998136852480"  # 1 + 0.4 * 2^-52 (rounds to 1.0)
            case = {
                "id": "float_agg/basic",
                "inputs": [str(fixture)],
                "pin": {
                    "rows": suites.dumps([{
                        "k": "A", "cnt": 42, "ts": 1769321930362132,
                        "agg_d": 1.0, "agg_f": 1.0, "nonagg_d": 2.0,
                    }]),
                    "why": "ruling 15781940 test",
                    "column_types": [
                        {"name": "k", "type": "VARCHAR"},
                        {"name": "cnt", "type": "BIGINT"},
                        {"name": "ts", "type": "TIMESTAMP"},
                        {"name": "agg_d", "type": "DOUBLE"},
                        {"name": "agg_f", "type": "FLOAT"},
                        {"name": "nonagg_d", "type": "DOUBLE"},
                    ],
                    "float_agg": {
                        "max_ulps": 4,
                        "columns": ["agg_d", "agg_f"],
                        "exact_rows": [{"agg_d": exact_mid, "agg_f": "1/1"}],
                    },
                },
            }

            judge = lane.Judge(zpq_check, "missing-duckdb", sys.executable, cpus, None)
            obs = case["pin"]["column_types"]
            try:
                base = {"k": "A", "cnt": 42, "ts": 1769321930362132, "agg_d": 1.0, "agg_f": 1.0, "nonagg_d": 2.0}
                # Pass at exactly +4 ULP (f64) and +4 ULP (f32)
                ok4, why4 = judge(case, write_ans("ok4", [{**base, "agg_d": f64_step(1.0, 4), "agg_f": f32_step(1.0, 4)}]), False, "zpq", observed_schema=obs)
                self.assertTrue(ok4, why4)

                # Fail at +5 ULP (f64)
                ok5d, _ = judge(case, write_ans("ok5d", [{**base, "agg_d": f64_step(1.0, 5)}]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok5d)

                # Fail at +5 ULP (f32)
                ok5f, _ = judge(case, write_ans("ok5f", [{**base, "agg_f": f32_step(1.0, 5)}]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok5f)

                # Exact-rational midpoint boundary: 1.0 - 4*2^-52 is 4.4 ULP from exact_mid -> MUST FAIL
                # whereas 1.0 - 3.5*2^-52 is 3.9 ULP from exact_mid -> MUST PASS.
                ok_mid_fail, _ = judge(case, write_ans("mid_fail", [{**base, "agg_d": f64_step(1.0, -8)}]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok_mid_fail)
                ok_mid_pass, why_mp = judge(case, write_ans("mid_pass", [{**base, "agg_d": f64_step(1.0, -7)}]), False, "zpq", observed_schema=obs)
                self.assertTrue(ok_mid_pass, why_mp)

                # Declared FLOAT value (+4 f32 ULP) MUST FAIL if tested against a DOUBLE column
                ok_prec, _ = judge(case, write_ans("prec", [{**base, "agg_d": f32_step(1.0, 4)}]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok_prec)

                # Non-aggregate float column MUST stay exact (1 ULP fails)
                ok_nonagg, _ = judge(case, write_ans("nonagg", [{**base, "nonagg_d": math.nextafter(2.0, 3.0)}]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok_nonagg)

                # Exact non-float failures: BIGINT, VARCHAR, TIMESTAMP
                ok_int, _ = judge(case, write_ans("int", [{**base, "cnt": 43}]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok_int)
                ok_str, _ = judge(case, write_ans("str", [{**base, "k": "B"}]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok_str)
                ok_ts, _ = judge(case, write_ans("ts", [{**base, "ts": 1769321930362133}]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok_ts)

                # DuckDB HUGEINT string & ISO timestamp pass for kind="duckdb"; string int FAILS for kind="zpq"
                duck_row = {**base, "cnt": "42", "ts": "2026-01-25 06:18:50.362132"}
                ok_duck, why_duck = judge(case, write_ans("duck", [duck_row]), False, "duckdb", observed_schema=obs)
                self.assertTrue(ok_duck, why_duck)
                ok_zpq_str_int, _ = judge(case, write_ans("zpq_str_int", [duck_row]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok_zpq_str_int)

                # Schema failures: wrong column order, renamed column, extra/missing column, wrong row count
                reordered = {"cnt": 42, "k": "A", "ts": 1769321930362132, "agg_d": 1.0, "agg_f": 1.0, "nonagg_d": 2.0}
                ok_col_order, _ = judge(case, write_ans("col_order", [reordered]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok_col_order)
                renamed = {"key": "A", "cnt": 42, "ts": 1769321930362132, "agg_d": 1.0, "agg_f": 1.0, "nonagg_d": 2.0}
                ok_col_name, _ = judge(case, write_ans("col_name", [renamed]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok_col_name)
                ok_row_cnt, _ = judge(case, write_ans("row_cnt", [base, base]), False, "zpq", observed_schema=obs)
                self.assertFalse(ok_row_cnt)
            finally:
                judge.close()

    def test_float_agg_top_n_cutoff_vs_interior_ties_and_order(self):
        import os
        import struct
        import sys
        import tempfile
        from bench import lane

        root = Path(__file__).resolve().parents[2]
        env_bin = os.environ.get("ZPQ_CHECK_BIN")
        zpq_check = Path(env_bin) if env_bin else root / "zig-out/bin/zpq-check"
        self.assertTrue(zpq_check.is_file(), f"missing zpq-check binary: {zpq_check}")
        cpus = sorted(os.sched_getaffinity(0))[:1] if hasattr(os, "sched_getaffinity") else [0]

        def f64_step(x, steps):
            bits = struct.unpack(">Q", struct.pack(">d", x))[0]
            return struct.unpack(">d", struct.pack(">Q", bits + steps))[0]

        def rat_1_5_step(steps):
            # 1.5 + steps * 2^-52 (strictly inside binade [1.0, 2.0), so ulp = 2^-52 on both sides).
            d = 1 << 52
            return f"{(3 * d) // 2 + steps}/{d}"

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            fixture = td_path / "f.parquet"
            fixture.write_bytes(b"PAR1")

            def write_ans(name, rows):
                p = td_path / f"{name}.jsonl"
                p.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
                return p

            # Top-4 descending:
            #   row 0: k=10, exact = 2.0 (exact tie with k=20)
            #   row 1: k=20, exact = 2.0 (exact tie with k=10)
            #   row 2: k=30, exact = 1.5 + 3 ULP (within 4 ULP of cutoff 1.5)
            #   row 3: k=40, exact = 1.5 (CUTOFF)
            # Outside peers:
            #   k=50: exact = 1.5 - 3 ULP (within 4 ULP of cutoff 1.5 -> direct peer of k=40, NOT direct peer of k=30 [6 ULP]!)
            #   k=60: exact = 1.5 - 5 ULP (> 4 ULP from cutoff -> NEVER eligible!)
            want_rows = [
                {"k": 10, "s": 2.0},
                {"k": 20, "s": 2.0},
                {"k": 30, "s": f64_step(1.5, 3)},
                {"k": 40, "s": 1.5},
            ]
            exact_rows = [
                {"s": "2/1"},
                {"s": "2/1"},
                {"s": rat_1_5_step(3)},
                {"s": "3/2"},
            ]
            peers = [
                {"row": {"k": 50, "s": f64_step(1.5, -3)}, "exact": {"s": rat_1_5_step(-3)}},
                {"row": {"k": 60, "s": f64_step(1.5, -5)}, "exact": {"s": rat_1_5_step(-5)}},
            ]

            def make_case(secondary):
                return {
                    "id": f"topn/sec_{secondary}",
                    "inputs": [str(fixture)],
                    "pin": {
                        "rows": suites.dumps(want_rows),
                        "why": "top-N cutoff vs interior tie test",
                        "column_types": [{"name": "k", "type": "BIGINT"}, {"name": "s", "type": "DOUBLE"}],
                        "float_agg": {
                            "max_ulps": 4,
                            "columns": ["s"],
                            "exact_rows": exact_rows,
                            "top_n": {
                                "key_column": "k",
                                "value_column": "s",
                                "descending": True,
                                "secondary_key_asc": secondary,
                                "peers": peers,
                            },
                        },
                    },
                }

            case_sec = make_case(True)
            case_nosec = make_case(False)
            obs_topn = case_sec["pin"]["column_types"]
            judge = lane.Judge(zpq_check, "missing-duckdb", sys.executable, cpus, None)
            try:
                # 1. Exact top-4 passes
                ok, why = judge(case_sec, write_ans("exact", want_rows), False, "zpq", observed_schema=obs_topn)
                self.assertTrue(ok, why)

                # 2. Authorized cutoff substitution: k=50 replaces k=40 (3 ULP apart) -> PASS
                sub_ok = want_rows[:3] + [{"k": 50, "s": f64_step(1.5, -3)}]
                ok_sub, why_sub = judge(case_sec, write_ans("sub_ok", sub_ok), False, "zpq", observed_schema=obs_topn)
                self.assertTrue(ok_sub, why_sub)

                # 3. Unauthorized cutoff substitution: k=60 (5 ULP below cutoff) -> FAIL
                sub_far = want_rows[:3] + [{"k": 60, "s": f64_step(1.5, -5)}]
                ok_far, _ = judge(case_sec, write_ans("sub_far", sub_far), False, "zpq", observed_schema=obs_topn)
                self.assertFalse(ok_far)

                # 4. Transitive widening blocked: k=50 (1.5 - 3 ULP) replacing k=30 (1.5 + 3 ULP) -> 6 ULP apart -> FAIL
                sub_wide = [want_rows[0], want_rows[1], {"k": 40, "s": 1.5}, {"k": 50, "s": f64_step(1.5, -3)}]
                ok_wide, _ = judge(case_sec, write_ans("sub_wide", sub_wide), False, "zpq", observed_schema=obs_topn)
                self.assertFalse(ok_wide)

                # 5. Interior exact tie reorder WITH secondary key (k=20 before k=10) -> FAIL
                int_tie = [want_rows[1], want_rows[0], want_rows[2], want_rows[3]]
                ok_int_sec, _ = judge(case_sec, write_ans("int_sec", int_tie), False, "zpq", observed_schema=obs_topn)
                self.assertFalse(ok_int_sec)

                # 6. Interior exact tie reorder WITHOUT secondary key -> PASS
                ok_int_nosec, why_in = judge(case_nosec, write_ans("int_nosec", int_tie), False, "zpq", observed_schema=obs_topn)
                self.assertTrue(ok_int_nosec, why_in)

                # 7. Interior non-tie swap (even 1 ULP apart above cutoff) -> FAIL even without secondary key
                int_nontie_case = {
                    "id": "topn/int_nontie",
                    "inputs": [str(fixture)],
                    "pin": {
                        "rows": suites.dumps([
                            {"k": 1, "s": f64_step(1.5, 1)},
                            {"k": 2, "s": 1.5},
                            {"k": 3, "s": 1.0},
                        ]),
                        "why": "interior near-tie cannot swap",
                        "column_types": [{"name": "k", "type": "BIGINT"}, {"name": "s", "type": "DOUBLE"}],
                        "float_agg": {
                            "max_ulps": 4,
                            "columns": ["s"],
                            "exact_rows": [{"s": rat_1_5_step(1)}, {"s": "3/2"}, {"s": "1/1"}],
                            "top_n": {
                                "key_column": "k", "value_column": "s",
                                "descending": True, "secondary_key_asc": False, "peers": [],
                            },
                        },
                    },
                }
                swapped_int = [{"k": 2, "s": f64_step(1.5, 1)}, {"k": 1, "s": 1.5}, {"k": 3, "s": 1.0}]
                ok_swapped_int, _ = judge(int_nontie_case, write_ans("swapped_int", swapped_int), False, "zpq", observed_schema=obs_topn)
                self.assertFalse(ok_swapped_int)

                # 8. Displayed SQL order violation (ascending in a DESC query) -> FAIL
                bad_disp = [want_rows[0], want_rows[1], {"k": 40, "s": 1.5}, {"k": 30, "s": f64_step(1.5, 3)}]
                ok_disp, _ = judge(case_sec, write_ans("bad_disp", bad_disp), False, "zpq", observed_schema=obs_topn)
                self.assertFalse(ok_disp)

                # 9. Substituted peer whose observed value exceeds 4 ULP of its OWN exact rational -> FAIL
                bad_peer_val = want_rows[:3] + [{"k": 50, "s": f64_step(1.5, -8)}]
                ok_bpv, _ = judge(case_sec, write_ans("bad_peer_val", bad_peer_val), False, "zpq", observed_schema=obs_topn)
                self.assertFalse(ok_bpv)

                # 10. Duplicate key -> FAIL
                dup_key = [want_rows[0], want_rows[1], want_rows[2], want_rows[2]]
                ok_dup, _ = judge(case_sec, write_ans("dup_key", dup_key), False, "zpq", observed_schema=obs_topn)
                self.assertFalse(ok_dup)
            finally:
                judge.close()

    def test_stock_suite_discovery_binds_all_14_float_agg_pins_and_ordinary_lane_journaling(self):
        import os
        import sys
        import tempfile
        from unittest.mock import patch
        from bench import engines, lane, score

        root = Path(__file__).resolve().parents[2]
        env_bin = os.environ.get("ZPQ_CHECK_BIN")
        zpq_check = Path(env_bin) if env_bin else root / "zig-out/bin/zpq-check"
        self.assertTrue(zpq_check.is_file(), f"missing zpq-check binary: {zpq_check}")
        cpus = sorted(os.sched_getaffinity(0))[:1] if hasattr(os, "sched_getaffinity") else [0]
        all_pins = pins()

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            data_dir = td_path / "data"
            size_by_path, footer_by_path = {}, {}
            for sel in HELD:
                inp = all_pins[sel]["input"]
                p = data_dir / inp["path"]
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(b"PAR1")
                size_by_path[str(p)] = inp["bytes"]
                footer_by_path[str(p)] = inp["footer_sha256"]

            orig_stat = Path.stat

            class FakeStat:
                def __init__(self, real, size):
                    self._real = real
                    self.st_size = size
                    self.st_mode = real.st_mode

                def __getattr__(self, k):
                    return getattr(self._real, k)

            def fake_stat(self_path, *a, **kw):
                real = orig_stat(self_path, *a, **kw)
                return FakeStat(real, size_by_path[str(self_path)]) if str(self_path) in size_by_path else real

            with patch.object(suites, "DATA", data_dir), \
                 patch.object(Path, "stat", fake_stat), \
                 patch.object(suites, "footer_sha256", lambda path: footer_by_path[str(path)]):
                discovered = suites.cases(suites=["pdsh", "reads-sf1", "neighbours"], only=HELD)

                # Integrity regression: footer drift on B1 or neighbour refuses planning.
                bad_footers = dict(footer_by_path)
                bad_footers[str(data_dir / "reads-sf1/bench100.parquet")] = "0" * 64
                with patch.object(suites, "footer_sha256", lambda path: bad_footers[str(path)]):
                    with self.assertRaises(SystemExit):
                        suites.cases(suites=["reads-sf1"], only=["reads-sf1/bench100/B1_fullscan"])

                bad_footers2 = dict(footer_by_path)
                bad_footers2[str(data_dir / "neighbours/keys.parquet")] = "0" * 64
                with patch.object(suites, "footer_sha256", lambda path: bad_footers2[str(path)]):
                    with self.assertRaises(SystemExit):
                        suites.cases(suites=["neighbours"], only=["neighbours/parts/sibling_type"])

            by_id = {c["id"]: c for c in discovered}
            self.assertEqual(set(by_id), set(HELD))

            # All 14 float_agg cases bind without injection and judge every engine against the same exact truth.
            for sel in FLOAT_AGG_PINS:
                c = by_id[sel]
                self.assertIn("float_agg", c["pin"], sel)
                for arm in ("zpq", "zpq_prev", "duckdb20", "polars"):
                    sp = lane.spec(c, engines.KINDS[arm])
                    self.assertEqual(sp["compare"], "pinned", (sel, arm))
                    self.assertEqual(sp["text_numbers"], engines.KINDS[arm] == "duckdb", (sel, arm))
                    self.assertIn("float_agg", sp, (sel, arm))

            # Legacy DECIMAL pins remain zpq-only (rivals keep case["truth"]).
            for sel in LEGACY_DECIMAL_PINS:
                c = by_id[sel]
                self.assertNotIn("float_agg", c["pin"], sel)
                self.assertEqual(lane.spec(c, "zpq")["compare"], "pinned", sel)
                self.assertNotEqual(lane.spec(c, "duckdb")["compare"], "pinned", sel)
                self.assertNotEqual(lane.spec(c, "polars")["compare"], "pinned", sel)

            # Ordinary Lane journaling + score.score() on stock-discovered PDS-H, B1, and neighbour cases.
            sample_ids = ["pdsh/publisher-sf1/6", "reads-sf1/bench100/B1_fullscan", "neighbours/parts/sibling_type"]
            sample_cases = [by_id[s] for s in sample_ids]
            run_dir = td_path / "run"
            run_dir.mkdir()
            head = {
                "schema": "zpq-bench-v1", "lane": "cold", "reps": 2, "timeout_s": 60, "host": "t",
                "sha": "abc1234567890", "psi": True, "smoke": False,
                "placement": {"timing": cpus, "housekeeping": cpus, "shared": True},
                "pyarrow_python": sys.executable,
                "engines": {e: {"kind": engines.KINDS[e], "version": e, "sha256": "0" * 64}
                            for e in ("zpq", "duckdb20", "polars")},
            }
            def mock_schema_probe(engine, spec, case, py_bin, tmp_dir, cpus=None):
                return {"ok": True, "schema": case["pin"]["column_types"], "source": "test-schema"}

            judge = lane.Judge(zpq_check, "missing-duckdb", sys.executable, cpus, None)
            ln = lane.Lane(run_dir, head, sample_cases, None, judge, td_path, schema_probe=mock_schema_probe)
            try:
                for sel in sample_ids:
                    c = by_id[sel]
                    good_rows = json.loads(c["pin"]["rows"])
                    good_file = td_path / f"{sel.replace('/', '_')}_ok.jsonl"
                    good_file.write_text("\n".join(json.dumps(r) for r in good_rows) + "\n")

                    # Construct an engine failure specific to each case (exact nonfloat / schema / interior tie).
                    if sel == "reads-sf1/bench100/B1_fullscan":
                        bad_rows = [dict(good_rows[0], a0=good_rows[0]["a0"] + 1)]  # exact non-float failure
                    elif sel == "neighbours/parts/sibling_type":
                        bad_rows = [good_rows[1], good_rows[0]] + good_rows[2:]  # interior exact-tie reorder
                    else:
                        bad_rows = [{"wrong_col": good_rows[0]["revenue"]}]  # schema failure
                    bad_file = td_path / f"{sel.replace('/', '_')}_bad.jsonl"
                    bad_file.write_text("\n".join(json.dumps(r) for r in bad_rows) + "\n")

                    for rep in (1, 2):
                        for arm, path in (("zpq", good_file), ("polars", good_file), ("duckdb20", bad_file)):
                            val, method, chk, dig, nrows = ln.judge_answer(c, arm, path, parquet=False)
                            self.assertEqual(method, "full" if rep == 1 else "hash", (sel, arm, rep))
                            ln.record(c, arm, rep, 0, status=("ok" if val == "ok" else "wrong"),
                                      validation=val, method=method, check=chk, answer_sha256=dig, rows=nrows,
                                      elapsed_ns=100, wall_ns=100, cpu_ns=100, rss_kib=10, read_bytes=0, rc=0,
                                      psi={}, foreign={"contended": False}, conditioning={})
            finally:
                judge.close()

            records = [json.loads(line) for line in (run_dir / "journal.jsonl").read_text().splitlines()]
            scored = score.score(head, records, sample_ids)
            self.assertEqual(scored["ship_bar"]["zpq_failed"], [])
            self.assertEqual(scored["ship_bar"]["comparable"]["polars"], 3)
            self.assertEqual(scored["ship_bar"]["comparable"]["duckdb20"], 0)
            self.assertEqual(len(scored["ship_bar"]["rival_incorrect"]), 3)

    def test_review_regressions_near_cutoff_inversion_exact_float_key_malformed_and_fixed_bound(self):
        import os
        import struct
        import sys
        import tempfile
        from bench import lane

        root = Path(__file__).resolve().parents[2]
        env_bin = os.environ.get("ZPQ_CHECK_BIN")
        zpq_check = Path(env_bin) if env_bin else root / "zig-out/bin/zpq-check"
        self.assertTrue(zpq_check.is_file(), f"missing zpq-check binary: {zpq_check}")
        cpus = sorted(os.sched_getaffinity(0))[:1] if hasattr(os, "sched_getaffinity") else [0]
        venv_py = root / ".venv/bin/python"
        py_bin = str(venv_py) if venv_py.is_file() else sys.executable

        def f64_step(x, steps):
            bits = struct.unpack(">Q", struct.pack(">d", x))[0]
            return struct.unpack(">d", struct.pack(">Q", bits + steps))[0]

        def rat_1_step(steps):
            d = 1 << 52
            return f"{d + steps}/{d}"

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            fixture = td_path / "f.parquet"
            fixture.write_bytes(b"PAR1")

            def write_ans(name, rows):
                p = td_path / f"{name}.jsonl"
                p.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
                return p

            judge = lane.Judge(zpq_check, "missing-duckdb", py_bin, cpus, None)
            try:
                # 1. Near-cutoff interior inversion when membership is unchanged (review finding #1):
                #    A=1+2 ULP, B=1+1 ULP, C=1; observed B=1+2 ULP, A=1+1 ULP, C=1 -> MUST FAIL!
                want_abc = [
                    {"k": "A", "s": f64_step(1.0, 2)},
                    {"k": "B", "s": f64_step(1.0, 1)},
                    {"k": "C", "s": 1.0},
                ]
                exact_abc = [{"s": rat_1_step(2)}, {"s": rat_1_step(1)}, {"s": "1/1"}]
                for sec in (False, True):
                    case_abc = {
                        "id": f"rev/interior_{sec}",
                        "inputs": [str(fixture)],
                        "pin": {
                            "rows": suites.dumps(want_abc),
                            "why": "near-cutoff interior inversion test",
                            "column_types": [{"name": "k", "type": "VARCHAR"}, {"name": "s", "type": "DOUBLE"}],
                            "float_agg": {
                                "max_ulps": 4,
                                "columns": ["s"],
                                "exact_rows": exact_abc,
                                "top_n": {
                                    "key_column": "k", "value_column": "s",
                                    "descending": True, "secondary_key_asc": sec, "peers": [],
                                },
                            },
                        },
                    }
                    inv_abc = [
                        {"k": "B", "s": f64_step(1.0, 2)},
                        {"k": "A", "s": f64_step(1.0, 1)},
                        {"k": "C", "s": 1.0},
                    ]
                    ok_inv, reason_inv = judge(case_abc, write_ans(f"inv_{sec}", inv_abc), False, "zpq", observed_schema=case_abc["pin"]["column_types"])
                    self.assertFalse(ok_inv, f"near-cutoff interior inversion unexpectedly passed (sec={sec})")
                    self.assertIn("retained top-N order inverted", reason_inv or "")

                # 2. Non-aggregate FLOAT key precision & cross-type BIGINT literal (review finding #2):
                #    key=1.0 (FLOAT) vs observed 1.00000001 -> MUST FAIL!
                #    id=1 (BIGINT) vs observed 1.0 -> MUST FAIL!
                case_exact = {
                    "id": "rev/exact_types",
                    "inputs": [str(fixture)],
                    "pin": {
                        "rows": suites.dumps([{"id": 1, "fk": 1.0, "agg": 2.0}]),
                        "why": "exact non-agg float & cross-type test",
                        "column_types": [
                            {"name": "id", "type": "BIGINT"},
                            {"name": "fk", "type": "FLOAT"},
                            {"name": "agg", "type": "DOUBLE"},
                        ],
                        "float_agg": {
                            "max_ulps": 4,
                            "columns": ["agg"],
                            "exact_rows": [{"agg": "2/1"}],
                        },
                    },
                }
                obs_exact = case_exact["pin"]["column_types"]
                ok_fk, _ = judge(case_exact, write_ans("fk_drift", [{"id": 1, "fk": 1.00000001, "agg": 2.0}]), False, "zpq", observed_schema=obs_exact)
                self.assertFalse(ok_fk)
                ok_xt, _ = judge(case_exact, write_ans("xt_bigint", [{"id": 1.0, "fk": 1.0, "agg": 2.0}]), False, "zpq", observed_schema=obs_exact)
                self.assertFalse(ok_xt)

                # 3. Malformed pin (exact_rows:[7]) must fail safely without killing the judge daemon,
                #    and contradictory pin (rows v=1.0 vs exact_rows v="2") must reject observed 2 (finding #3).
                bad_shape_case = {
                    "id": "rev/malformed_shape",
                    "inputs": [str(fixture)],
                    "pin": {
                        "rows": suites.dumps([{"v": 1.0}]),
                        "why": "malformed shape test",
                        "column_types": [{"name": "v", "type": "DOUBLE"}],
                        "float_agg": {"max_ulps": 4, "columns": ["v"], "exact_rows": [7]},
                    },
                }
                obs_v = [{"name": "v", "type": "DOUBLE"}]
                ok_mal, reason_mal = judge(bad_shape_case, write_ans("v1", [{"v": 1.0}]), False, "zpq", observed_schema=obs_v)
                self.assertFalse(ok_mal)
                self.assertIn("malformed pin", reason_mal or "")

                contradictory_case = {
                    "id": "rev/contradictory_pin",
                    "inputs": [str(fixture)],
                    "pin": {
                        "rows": suites.dumps([{"v": 1.0}]),
                        "why": "contradictory pin test",
                        "column_types": [{"name": "v", "type": "DOUBLE"}],
                        "float_agg": {"max_ulps": 4, "columns": ["v"], "exact_rows": [{"v": "2"}]},
                    },
                }
                ok_con, reason_con = judge(contradictory_case, write_ans("v2", [{"v": 2.0}]), False, "zpq", observed_schema=obs_v)
                self.assertFalse(ok_con)
                self.assertIn("contradicts exact", reason_con or "")

                # 4. Fixed 4-ULP bound: max_ulps=100 and duplicate float_agg columns must be rejected (finding #4).
                wide_bound_case = {
                    "id": "rev/wide_bound",
                    "inputs": [str(fixture)],
                    "pin": {
                        "rows": suites.dumps([{"v": 1.0}]),
                        "why": "mutable bound test",
                        "column_types": [{"name": "v", "type": "DOUBLE"}],
                        "float_agg": {"max_ulps": 100, "columns": ["v"], "exact_rows": [{"v": "1/1"}]},
                    },
                }
                ok_wide, reason_wide = judge(wide_bound_case, write_ans("v_5ulp", [{"v": f64_step(1.0, 5)}]), False, "zpq", observed_schema=obs_v)
                self.assertFalse(ok_wide)
                self.assertIn("max_ulps", reason_wide or "")

                dup_col_case = {
                    "id": "rev/dup_col",
                    "inputs": [str(fixture)],
                    "pin": {
                        "rows": suites.dumps([{"v": 1.0}]),
                        "why": "duplicate column test",
                        "column_types": [{"name": "v", "type": "DOUBLE"}],
                        "float_agg": {"max_ulps": 4, "columns": ["v", "v"], "exact_rows": [{"v": "1/1"}]},
                    },
                }
                ok_dup, reason_dup = judge(dup_col_case, write_ans("v1_dup", [{"v": 1.0}]), False, "zpq", observed_schema=obs_v)
                self.assertFalse(ok_dup)
                self.assertIn("duplicate", reason_dup or "")

                # 5. Subnormal, zero, and binade-boundary ULP checks (reviewer ulp.py 28-case matrix
                #    + subnormal.py ±4/±5 min subnormal steps from exact zero in one persistent checker).
                import math
                from fractions import Fraction
                ulp_cases = 0
                for base in (1.0, -1.0, 2.0, -2.0, 0.0, math.ldexp(1.0, -1022), -math.ldexp(1.0, -1022)):
                    unit = Fraction.from_float(math.ulp(base))
                    reference = Fraction.from_float(base)
                    ex_str = f"{reference.numerator}/{reference.denominator}"
                    for sign in (-1, 1):
                        for count in (4, 5):
                            obs = float(reference + sign * count * unit)
                            actual = Fraction.from_float(obs)
                            want_ok = abs(actual - reference) <= 4 * unit
                            ulp_case = {
                                "id": f"rev/ulp_{ulp_cases}",
                                "inputs": [str(fixture)],
                                "pin": {
                                    "rows": suites.dumps([{"v": base}]),
                                    "why": "exact 4-ULP boundary test",
                                    "column_types": [{"name": "v", "type": "DOUBLE"}],
                                    "float_agg": {
                                        "max_ulps": 4,
                                        "columns": ["v"],
                                        "exact_rows": [{"v": ex_str}],
                                    },
                                },
                            }
                            ok_u, why_u = judge(ulp_case, write_ans(f"ulp_{ulp_cases}", [{"v": obs}]), False, "zpq", observed_schema=obs_v)
                            self.assertEqual(
                                ok_u,
                                want_ok,
                                f"ulp mismatch base={base!r} sign={sign} count={count} obs={obs!r}: {why_u}",
                            )
                            ulp_cases += 1
                self.assertEqual(ulp_cases, 28)

                # Verify the long-lived judge daemon survived every malformed & subnormal request above cleanly!
                ok_alive, why_alive = judge(case_exact, write_ans("alive", [{"id": 1, "fk": 1.0, "agg": 2.0}]), False, "zpq", observed_schema=obs_exact)
                self.assertTrue(ok_alive, why_alive)

                # Physical Parquet schema verification via parquet=True when pyarrow is available.
                try:
                    import pyarrow as pa
                    import pyarrow.parquet as pq
                except ImportError:
                    pa = None
                if pa is not None:
                    good_pq = td_path / "good.parquet"
                    pq.write_table(pa.table({
                        "id": pa.array([1], type=pa.int64()),
                        "fk": pa.array([1.0], type=pa.float32()),
                        "agg": pa.array([f64_step(2.0, 4)], type=pa.float64()),
                    }), good_pq)
                    ok_pq, why_pq = judge(case_exact, good_pq, True, "zpq")
                    self.assertTrue(ok_pq, why_pq)

                    bad_pq_i32 = td_path / "bad_bigint_i32.parquet"
                    pq.write_table(pa.table({
                        "id": pa.array([1], type=pa.int32()),  # int32 instead of declared BIGINT (int64)
                        "fk": pa.array([1.0], type=pa.float32()),
                        "agg": pa.array([2.0], type=pa.float64()),
                    }), bad_pq_i32)
                    ok_bpq0, reason_bpq0 = judge(case_exact, bad_pq_i32, True, "zpq")
                    self.assertFalse(ok_bpq0)
                    self.assertIn("physical type", reason_bpq0 or "")

                    bad_pq_double = td_path / "bad_bigint_double.parquet"
                    pq.write_table(pa.table({
                        "id": pa.array([1.0], type=pa.float64()),  # lossy double instead of declared BIGINT
                        "fk": pa.array([1.0], type=pa.float32()),
                        "agg": pa.array([2.0], type=pa.float64()),
                    }), bad_pq_double)
                    ok_bpq, reason_bpq = judge(case_exact, bad_pq_double, True, "zpq")
                    self.assertFalse(ok_bpq)
                    self.assertIn("physical type", reason_bpq or "")

                    bad_pq_f32 = td_path / "bad_double_f32.parquet"
                    pq.write_table(pa.table({
                        "id": pa.array([1], type=pa.int64()),
                        "fk": pa.array([1.0], type=pa.float32()),
                        "agg": pa.array([2.0], type=pa.float32()),  # float32 instead of declared DOUBLE
                    }), bad_pq_f32)
                    ok_bpq2, reason_bpq2 = judge(case_exact, bad_pq_f32, True, "zpq")
                    self.assertFalse(ok_bpq2)
                    self.assertIn("physical type", reason_bpq2 or "")
            finally:
                judge.close()

    def test_off_clock_schema_evidence_unjudged_vs_wrong_and_duckdb_describe_vs_copy(self):
        import os
        import sys
        import tempfile
        from bench import engines, lane, score

        root = Path(__file__).resolve().parents[2]
        env_bin = os.environ.get("ZPQ_CHECK_BIN")
        zpq_check = Path(env_bin) if env_bin else root / "zig-out/bin/zpq-check"
        self.assertTrue(zpq_check.is_file(), f"missing zpq-check binary: {zpq_check}")
        cpus = sorted(os.sched_getaffinity(0))[:1] if hasattr(os, "sched_getaffinity") else [0]
        venv_py = root / ".venv/bin/python"
        py_bin = str(venv_py) if venv_py.is_file() else sys.executable

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            fixture = td_path / "sum.parquet"
            fixture.write_bytes(b"PAR1")

            case_a = {
                "id": "schema/test_case",
                "suite": "pdsh",
                "inputs": [str(fixture)],
                "output": "rows",
                "truth": {"setup": "", "sql": "SELECT 1", "mode": "tied_rows", "ranks": []},
                "pin": {
                    "rows": suites.dumps([{"s_int": 10, "s_dbl": 2.5}]),
                    "why": "schema evidence test",
                    "column_types": [
                        {"name": "s_int", "type": "BIGINT"},
                        {"name": "s_dbl", "type": "DOUBLE"},
                    ],
                    "float_agg": {
                        "max_ulps": 4,
                        "columns": ["s_dbl"],
                        "exact_rows": [{"s_dbl": "5/2"}],
                    },
                },
            }

            good_ans = td_path / "good.jsonl"
            good_ans.write_text(json.dumps({"s_int": 10, "s_dbl": 2.5}) + "\n")
            bad_ans = td_path / "bad.jsonl"
            bad_ans.write_text(json.dumps({"s_int": 11, "s_dbl": 2.5}) + "\n")

            probe_map = {
                # Valid logical DuckDB DESCRIBE schema (HUGEINT for SUM(BIGINT), DOUBLE for SUM(DOUBLE)).
                "zpq": {"ok": True, "schema": [{"name": "s_int", "type": "int64"}, {"name": "s_dbl", "type": "double"}], "source": "zpq-parquet"},
                # Unavailable schema evidence -> must yield unjudged (NOT wrong!) when values pass.
                "polars": {"ok": False, "reason": "polars binary missing"},
                # Lossy DuckDB COPY conversion (HUGEINT->double) -> must yield wrong (engine schema mismatch)!
                "duckdb20": {"ok": True, "schema": [{"name": "s_int", "type": "double"}, {"name": "s_dbl", "type": "double"}], "source": "lossy-copy"},
            }
            calls = []

            def fake_probe(engine, spec, case, pyarrow_python, tmp_dir, cpus=None):
                calls.append((case["id"], engine))
                return probe_map[engine]

            run_dir = td_path / "run"
            run_dir.mkdir()
            head = {
                "schema": "zpq-bench-v1", "lane": "cold", "reps": 2, "timeout_s": 60, "host": "t",
                "sha": "abc1234567890", "psi": True, "smoke": False,
                "placement": {"timing": cpus, "housekeeping": cpus, "shared": True},
                "pyarrow_python": py_bin,
                "engines": {e: {"kind": engines.KINDS[e], "version": e, "sha256": "0" * 64}
                            for e in ("zpq", "polars", "duckdb20")},
            }
            judge = lane.Judge(zpq_check, "missing-duckdb", py_bin, cpus, None)
            ln = lane.Lane(run_dir, head, [case_a], None, judge, td_path, schema_probe=fake_probe)
            try:
                for rep in (1, 2):
                    for arm in ("zpq", "polars", "duckdb20"):
                        val, method, chk, dig, nrows = ln.judge_answer(case_a, arm, good_ans, parquet=False)
                        if arm == "zpq":
                            self.assertEqual(val, "ok", chk)
                            self.assertEqual(method, "full" if rep == 1 else "hash")
                        elif arm == "polars":
                            self.assertEqual(val, "unjudged", chk)
                            self.assertIn("schema evidence unavailable", chk)
                            self.assertEqual(method, "full")
                        else:
                            self.assertEqual(val, "wrong", chk)
                            self.assertIn("observed schema:", chk)
                            self.assertEqual(method, "full" if rep == 1 else "hash")
                        ln.record(
                            case_a, arm, rep, 0,
                            status=("ok" if val in ("ok", "unjudged") else "wrong"),
                            validation=val, method=method, check=chk, answer_sha256=dig, rows=nrows,
                            elapsed_ns=100, wall_ns=100, cpu_ns=100, rss_kib=10, read_bytes=0, rc=0,
                            psi={}, foreign={"contended": False}, conditioning={},
                        )

                # Invalid values MUST remain validation="wrong" even when schema evidence is unavailable.
                val_bad, _, chk_bad, _, _ = ln.judge_answer(case_a, "polars", bad_ans, parquet=False)
                self.assertEqual(val_bad, "wrong", chk_bad)
                self.assertNotIn("schema evidence unavailable", chk_bad)

                # Off-clock probe is memoized once per (case, engine), not re-run per rep or per digest.
                self.assertEqual(sorted(calls), [
                    ("schema/test_case", "duckdb20"),
                    ("schema/test_case", "polars"),
                    ("schema/test_case", "zpq"),
                ])
            finally:
                judge.close()

            records = [json.loads(line) for line in (run_dir / "journal.jsonl").read_text().splitlines()]
            scored = score.score(head, records, ["schema/test_case"])
            self.assertEqual(scored["ship_bar"]["zpq_failed"], [])
            self.assertEqual(scored["cells"]["schema/test_case"]["polars"], {"unjudged": "2/2 reps unjudged"})
            self.assertTrue(scored["cells"]["schema/test_case"]["duckdb20"]["failed"].startswith("wrong: "))
            self.assertEqual(len(scored["ship_bar"]["rival_unjudged"]), 1)
            self.assertEqual(scored["ship_bar"]["rival_unjudged"][0]["engine"], "polars")
            self.assertEqual(scored["ship_bar"]["rival_unjudged"][0]["status"], "unjudged")
            self.assertEqual(len(scored["ship_bar"]["rival_incorrect"]), 1)
            self.assertEqual(scored["ship_bar"]["rival_incorrect"][0]["engine"], "duckdb20")
            self.assertEqual(scored["ship_bar"]["beats"]["polars"], 0)
            self.assertEqual(scored["ship_bar"]["comparable"]["duckdb20"], 0)

            # When zpq's own schema evidence is unavailable, zpq is also marked unjudged (never a median/pass).
            zpq_unjudged_records = [
                {**r, "validation": "unjudged", "check": "schema evidence unavailable: missing"}
                if r["engine"] == "zpq" else r
                for r in records
            ]
            scored_zu = score.score(head, zpq_unjudged_records, ["schema/test_case"])
            self.assertEqual(scored_zu["cells"]["schema/test_case"]["zpq"], {"unjudged": "2/2 reps unjudged"})
            self.assertEqual(scored_zu["ship_bar"]["zpq_failed"], ["schema/test_case"])

            # Real DuckDB logical DESCRIBE probe vs lossy COPY-to-Parquet HUGEINT->double conversion.
            duckdb_bin = next(
                (p for p in (
                    Path.home() / ".cache/zpq-duckdb2/bin-2.0.1/duckdb",
                    Path.home() / ".cache/zpq-duckdb2/bin-2.0.0/duckdb",
                ) if p.is_file()),
                None,
            )
            try:
                import pyarrow as pa
                import pyarrow.parquet as pq
            except ImportError:
                pa = None
            if duckdb_bin is not None and pa is not None:
                real_pq = td_path / "real.parquet"
                pq.write_table(pa.table({
                    "i": pa.array([4, 6], type=pa.int64()),
                    "f": pa.array([1.0, 1.5], type=pa.float64()),
                }), real_pq)
                sql = f"SELECT sum(i) AS s_int, sum(f) AS s_dbl FROM read_parquet('{real_pq}')"
                real_case = {
                    **case_a,
                    "inputs": [str(real_pq)],
                    "duckdb": {"setup": "", "sql": sql},
                }
                probed = engines.probe_schema(
                    "duckdb20", {"kind": "duckdb", "path": str(duckdb_bin)},
                    real_case, py_bin, td_path, cpus=cpus,
                )
                self.assertTrue(probed["ok"], probed)
                self.assertEqual(probed["source"], "duckdb-describe")
                self.assertEqual(probed["schema"], [
                    {"name": "s_int", "type": "HUGEINT"},
                    {"name": "s_dbl", "type": "DOUBLE"},
                ])
                judge2 = lane.Judge(zpq_check, str(duckdb_bin), py_bin, cpus, None)
                try:
                    # Strict width/signedness: DuckDB logical DESCRIBE returns HUGEINT for sum(BIGINT),
                    # which MUST BE REJECTED against declared BIGINT and ACCEPTED against declared HUGEINT!
                    ok_huge_vs_big, why_huge_vs_big = judge2(real_case, good_ans, False, "duckdb", observed_schema=probed["schema"])
                    self.assertFalse(ok_huge_vs_big)
                    self.assertIn("has type HUGEINT, want BIGINT", why_huge_vs_big or "")

                    huge_case = {
                        **real_case,
                        "pin": {
                            **real_case["pin"],
                            "column_types": [
                                {"name": "s_int", "type": "HUGEINT"},
                                {"name": "s_dbl", "type": "DOUBLE"},
                            ],
                        },
                    }
                    ok_desc_huge, why_desc_huge = judge2(huge_case, good_ans, False, "duckdb", observed_schema=probed["schema"])
                    self.assertTrue(ok_desc_huge, why_desc_huge)

                    # Real compatible-width DuckDB DESCRIBE positive hit: count(*) is BIGINT, sum(f) is DOUBLE.
                    sql_cnt = f"SELECT count(*) AS s_int, sum(f) AS s_dbl FROM read_parquet('{real_pq}')"
                    cnt_case = {
                        **real_case,
                        "duckdb": {"setup": "", "sql": sql_cnt},
                        "pin": {
                            **real_case["pin"],
                            "rows": suites.dumps([{"s_int": 2, "s_dbl": 2.5}]),
                        },
                    }
                    cnt_ans = td_path / "cnt.jsonl"
                    cnt_ans.write_text(json.dumps({"s_int": 2, "s_dbl": 2.5}) + "\n")
                    probed_cnt = engines.probe_schema(
                        "duckdb20", {"kind": "duckdb", "path": str(duckdb_bin)},
                        cnt_case, py_bin, td_path, cpus=cpus,
                    )
                    self.assertTrue(probed_cnt["ok"], probed_cnt)
                    self.assertEqual(probed_cnt["schema"], [
                        {"name": "s_int", "type": "BIGINT"},
                        {"name": "s_dbl", "type": "DOUBLE"},
                    ])
                    ok_cnt, why_cnt = judge2(cnt_case, cnt_ans, False, "duckdb", observed_schema=probed_cnt["schema"])
                    self.assertTrue(ok_cnt, why_cnt)

                    # Contrast with lossy COPY-to-Parquet schema where DuckDB converts HUGEINT -> double:
                    # rejected against BOTH BIGINT and HUGEINT!
                    copy_pq = td_path / "duckdb_copy.parquet"
                    import subprocess
                    subprocess.run(
                        [str(duckdb_bin), "-no-agent", "-init", "/dev/null", "-c",
                         f"COPY ({sql}) TO '{copy_pq}' (FORMAT PARQUET);"],
                        check=True, capture_output=True, text=True,
                    )
                    copy_schema = [{"name": f.name, "type": str(f.type)} for f in pq.ParquetFile(copy_pq).schema_arrow]
                    self.assertEqual(copy_schema[0]["type"], "double")
                    ok_copy, why_copy = judge2(real_case, good_ans, False, "duckdb", observed_schema=copy_schema)
                    self.assertFalse(ok_copy)
                    self.assertIn("observed schema:", why_copy or "")
                    ok_copy_h, why_copy_h = judge2(huge_case, good_ans, False, "duckdb", observed_schema=copy_schema)
                    self.assertFalse(ok_copy_h)
                    self.assertIn("observed schema:", why_copy_h or "")
                finally:
                    judge2.close()

    def test_schema_journal_binding_invalidation_cache_hit_and_subnormal_diagnostics(self):
        """Regression for REVIEW-NATIVE-FLOAT-JUDGE-070 BLOCK 6a7737a1 (schema_repro.py + subnormal.py):
        - Direct Judge rejects missing or mismatching observed_schema on JSON float_agg answers.
        - Lane binds journal/hash reuse and resume to (answer_sha256, schema_sha256):
          * Matching JSON + matching schema -> valid hash cache hit.
          * Identical JSON bytes + changed schema on resume -> cache invalidated and rejected.
          * Legacy journal entry lacking schema_sha256 -> cache invalidated.
          * Unavailable schema on resume -> cache invalidated, marked unjudged (never ok/hash).
        - Both ±5 minimum subnormal steps from exact zero fail cleanly and leave the persistent checker healthy.
        """
        import os
        import sys
        import tempfile
        from bench import engines, lane

        root = Path(__file__).resolve().parents[2]
        env_bin = os.environ.get("ZPQ_CHECK_BIN")
        zpq_check = Path(env_bin) if env_bin else root / "zig-out/bin/zpq-check"
        self.assertTrue(zpq_check.is_file(), f"missing zpq-check binary: {zpq_check}")
        cpus = sorted(os.sched_getaffinity(0))[:1] if hasattr(os, "sched_getaffinity") else [0]
        venv_py = root / ".venv/bin/python"
        py_bin = str(venv_py) if venv_py.is_file() else sys.executable

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            fixture = td_path / "f.parquet"
            fixture.write_bytes(b"PAR1")

            # Identical JSON bytes {"v": 1.0} originating from FLOAT vs DOUBLE (schema_repro.py).
            ans_f32 = td_path / "f32.jsonl"
            ans_f64 = td_path / "f64.jsonl"
            ans_f32.write_text('{"v": 1.0}\n')
            ans_f64.write_text('{"v": 1.0}\n')

            float_case = {
                "id": "synthetic/float_schema_binding",
                "suite": "synthetic",
                "inputs": [str(fixture)],
                "output": "rows",
                "truth": {"ranks": []},
                "pin": {
                    "rows": suites.dumps([{"v": 1.0}]),
                    "why": "schema binding control",
                    "column_types": [{"name": "v", "type": "FLOAT"}],
                    "float_agg": {"columns": ["v"], "exact_rows": [{"v": "1"}], "max_ulps": 4},
                },
            }
            head = {
                "lane": "hot", "reps": 2,
                "placement": {"timing": cpus, "housekeeping": cpus},
                "engines": {"zpq": {"kind": "zpq"}},
                "pyarrow_python": py_bin,
            }

            judge = lane.Judge(zpq_check, "missing-duckdb", py_bin, cpus, None)
            try:
                # 1. Direct Judge rejects missing observed_schema AND mismatching DOUBLE schema on JSON.
                ok_miss, why_miss = judge(float_case, ans_f64, False, "zpq")
                self.assertFalse(ok_miss)
                self.assertIn("missing observed schema", why_miss or "")

                ok_dbl, why_dbl = judge(
                    float_case, ans_f64, False, "zpq",
                    observed_schema=[{"name": "v", "type": "double"}],
                )
                self.assertFalse(ok_dbl)
                self.assertIn("observed schema:", why_dbl or "")

                # 2. Valid cache hit when BOTH JSON digest AND observed FLOAT schema match.
                run_dir = td_path / "journal_bind"
                run_dir.mkdir()
                probe_f32 = lambda *a, **kw: {
                    "ok": True, "schema": [{"name": "v", "type": "float"}], "source": "zpq-parquet",
                }
                ln1 = lane.Lane(run_dir, head, [float_case], None, judge, td_path, schema_probe=probe_f32)
                v1, m1, c1, d1, n1 = ln1.judge_answer(float_case, "zpq", ans_f32, False)
                self.assertEqual((v1, m1), ("ok", "full"), c1)
                ln1.record(float_case, "zpq", 1, 0, status="ok", validation=v1, method=m1, check=c1, answer_sha256=d1, rows=n1)

                v2, m2, c2, d2, n2 = ln1.judge_answer(float_case, "zpq", ans_f32, False)
                self.assertEqual((v2, m2), ("ok", "hash"), c2)
                self.assertEqual(d1, d2)
                ln1.record(float_case, "zpq", 2, 0, status="ok", validation=v2, method=m2, check=c2, answer_sha256=d2, rows=n2)

                journal_rows = [json.loads(line) for line in (run_dir / "journal.jsonl").read_text().splitlines()]
                self.assertEqual(len(journal_rows), 2)
                self.assertTrue(journal_rows[0].get("schema_sha256"))
                self.assertEqual(journal_rows[0]["schema_sha256"], journal_rows[1]["schema_sha256"])

                # 3. Resume on same journal with CHANGED observed schema (DOUBLE) + IDENTICAL JSON bytes:
                #    cache MUST invalidate (method="full") and REJECT (validation="wrong").
                probe_f64 = lambda *a, **kw: {
                    "ok": True, "schema": [{"name": "v", "type": "double"}], "source": "zpq-parquet",
                }
                ln_changed = lane.Lane(run_dir, head, [float_case], None, judge, td_path, schema_probe=probe_f64)
                vc, mc, cc, dc, _ = ln_changed.judge_answer(float_case, "zpq", ans_f64, False)
                self.assertEqual(dc, d1)  # identical JSON digest!
                self.assertEqual((vc, mc), ("wrong", "full"), cc)
                self.assertIn("observed schema:", cc)

                # 4. Resume on same journal when schema evidence becomes unavailable:
                #    cache MUST invalidate (never ok/hash) and return unjudged/full.
                probe_unavail = lambda *a, **kw: {"ok": False, "reason": "binary missing"}
                ln_unavail = lane.Lane(run_dir, head, [float_case], None, judge, td_path, schema_probe=probe_unavail)
                vu, mu, cu, du, _ = ln_unavail.judge_answer(float_case, "zpq", ans_f32, False)
                self.assertEqual(du, d1)
                self.assertEqual((vu, mu), ("unjudged", "full"), cu)
                self.assertIn("schema evidence unavailable", cu)

                # 5. Resume from a legacy pre-schema journal entry (lacking schema_sha256):
                #    cache MUST invalidate and run full validation with observed schema.
                legacy_dir = td_path / "journal_legacy"
                legacy_dir.mkdir()
                legacy_row = {k: v for k, v in journal_rows[0].items()
                              if k not in ("schema_sha256", "schema_source", "observed_schema")}
                (legacy_dir / "journal.jsonl").write_text(json.dumps(legacy_row) + "\n")
                ln_leg = lane.Lane(legacy_dir, head, [float_case], None, judge, td_path, schema_probe=probe_f32)
                vl, ml, cl, dl, _ = ln_leg.judge_answer(float_case, "zpq", ans_f32, False)
                self.assertEqual(dl, d1)
                self.assertEqual((vl, ml), ("ok", "full"), cl)

                # 5b. Previous unjudged OR previous wrong (mismatched schema) journal entry MUST NOT prevent
                #     a valid new full judgment when schema evidence changes to a matching schema!
                for prev_label, prev_probe, want_prev in (
                    ("unjudged", probe_unavail, "unjudged"),
                    ("wrong", probe_f64, "wrong"),
                ):
                    rec_dir = td_path / f"recover_from_{prev_label}"
                    rec_dir.mkdir()
                    ln_prev = lane.Lane(rec_dir, head, [float_case], None, judge, td_path, schema_probe=prev_probe)
                    vp, mp, cp, dp, np_ = ln_prev.judge_answer(float_case, "zpq", ans_f32, False)
                    self.assertEqual((vp, mp), (want_prev, "full"), cp)
                    ln_prev.record(
                        float_case, "zpq", 1, 0,
                        status=("ok" if vp == "unjudged" else "wrong"),
                        validation=vp, method=mp, check=cp, answer_sha256=dp, rows=np_,
                    )
                    # Resume with valid matching FLOAT schema on the SAME JSON bytes: must succeed with ok/full!
                    ln_rec = lane.Lane(rec_dir, head, [float_case], None, judge, td_path, schema_probe=probe_f32)
                    vr, mr, cr, dr, _ = ln_rec.judge_answer(float_case, "zpq", ans_f32, False)
                    self.assertEqual(dr, dp)
                    self.assertEqual((vr, mr), ("ok", "full"), (prev_label, cr))

                # 5c. Strict exact SQL result types: signedness, width, timestamp unit, and decimal precision/scale
                #     matter; reject UInt32, HUGEINT, int32, int8, UInt64, and scale-zero DECIMAL against BIGINT!
                strict_case = {
                    "id": "synthetic/strict_types",
                    "suite": "synthetic",
                    "inputs": [str(fixture)],
                    "output": "rows",
                    "truth": {"ranks": []},
                    "pin": {
                        "rows": suites.dumps([{"i": 42, "d": 1.0}]),
                        "why": "strict canonical type test",
                        "column_types": [{"name": "i", "type": "BIGINT"}, {"name": "d", "type": "DOUBLE"}],
                        "float_agg": {"columns": ["d"], "exact_rows": [{"d": "1"}], "max_ulps": 4},
                    },
                }
                strict_ans = td_path / "strict_int.jsonl"
                strict_ans.write_text('{"i": 42, "d": 1.0}\n')
                for good_i in ("BIGINT", "int64", "Int64"):
                    ok_g, why_g = judge(
                        strict_case, strict_ans, False, "zpq",
                        observed_schema=[{"name": "i", "type": good_i}, {"name": "d", "type": "Float64"}],
                    )
                    self.assertTrue(ok_g, (good_i, why_g))
                for bad_i in (
                    "UInt32", "uint32", "UINTEGER", "HUGEINT", "Int128",
                    "INTEGER", "int32", "Int32", "TINYINT", "int8", "Int8",
                    "UBIGINT", "uint64", "UInt64",
                    "DECIMAL(38, 0)", "decimal128(38, 0)", "Decimal(precision=38, scale=0)",
                    "DOUBLE", "double", "Float64",
                ):
                    ok_b, why_b = judge(
                        strict_case, strict_ans, False, "zpq",
                        observed_schema=[{"name": "i", "type": bad_i}, {"name": "d", "type": "double"}],
                    )
                    self.assertFalse(ok_b, f"{bad_i} unexpectedly matched BIGINT")
                    self.assertIn("observed schema:", why_b or "")

                # Exact decimal precision/scale and timestamp unit matching.
                dec_case = {
                    "id": "synthetic/strict_dec_ts",
                    "suite": "synthetic",
                    "inputs": [str(fixture)],
                    "output": "rows",
                    "truth": {"ranks": []},
                    "pin": {
                        "rows": suites.dumps([{"dec": 12.34, "ts": 1769321930362132, "v": 1.0}]),
                        "why": "decimal precision/scale and timestamp unit test",
                        "column_types": [
                            {"name": "dec", "type": "DECIMAL(18, 2)"},
                            {"name": "ts", "type": "TIMESTAMP"},
                            {"name": "v", "type": "DOUBLE"},
                        ],
                        "float_agg": {"columns": ["v"], "exact_rows": [{"v": "1"}], "max_ulps": 4},
                    },
                }
                dec_ans = td_path / "strict_dec.jsonl"
                dec_ans.write_text('{"dec": 12.34, "ts": 1769321930362132, "v": 1.0}\n')
                for good_dec, good_ts in (
                    ("DECIMAL(18,2)", "TIMESTAMP"),
                    ("decimal128(18, 2)", "timestamp[us]"),
                    ("Decimal(precision=18, scale=2)", "Datetime(time_unit='us', time_zone=None)"),
                ):
                    ok_dt, why_dt = judge(
                        dec_case, dec_ans, False, "zpq",
                        observed_schema=[
                            {"name": "dec", "type": good_dec},
                            {"name": "ts", "type": good_ts},
                            {"name": "v", "type": "double"},
                        ],
                    )
                    self.assertTrue(ok_dt, (good_dec, good_ts, why_dt))
                for bad_dec, bad_ts in (
                    ("DECIMAL(18, 3)", "TIMESTAMP"),
                    ("DECIMAL(19, 2)", "TIMESTAMP"),
                    ("decimal128(18, 0)", "TIMESTAMP"),
                    ("DECIMAL(18, 2)", "timestamp[ns]"),
                    ("DECIMAL(18, 2)", "Datetime(time_unit='ms', time_zone=None)"),
                ):
                    ok_bdt, why_bdt = judge(
                        dec_case, dec_ans, False, "zpq",
                        observed_schema=[
                            {"name": "dec", "type": bad_dec},
                            {"name": "ts", "type": bad_ts},
                            {"name": "v", "type": "double"},
                        ],
                    )
                    self.assertFalse(ok_bdt, (bad_dec, bad_ts))
                    self.assertIn("observed schema:", why_bdt or "")

                # 6. Subnormal diagnostics around exact zero (subnormal.py):
                #    ±4 min subnormal steps pass; ±5 min subnormal steps fail cleanly;
                #    follow-up valid request in the SAME persistent checker succeeds.
                sub_case = {
                    "id": "synthetic/subnormal_zero",
                    "inputs": [str(fixture)],
                    "pin": {
                        "rows": suites.dumps([{"v": 0.0}]),
                        "why": "subnormal zero bound",
                        "column_types": [{"name": "v", "type": "DOUBLE"}],
                        "float_agg": {"columns": ["v"], "exact_rows": [{"v": "0"}], "max_ulps": 4},
                    },
                }
                obs_dbl = [{"name": "v", "type": "DOUBLE"}]
                for v, want in ((-2e-323, True), (2e-323, True), (-2.5e-323, False), (2.5e-323, False)):
                    p = td_path / f"sub_{v}.jsonl"
                    p.write_text(json.dumps({"v": v}) + "\n")
                    ok_s, why_s = judge(sub_case, p, False, "zpq", observed_schema=obs_dbl)
                    self.assertEqual(ok_s, want, (v, why_s))
                # Persistent checker remains healthy immediately after both ±5 subnormal failures.
                p_ok = td_path / "sub_followup.jsonl"
                p_ok.write_text(json.dumps({"v": 0.0}) + "\n")
                ok_follow, why_follow = judge(sub_case, p_ok, False, "zpq", observed_schema=obs_dbl)
                self.assertTrue(ok_follow, why_follow)
            finally:
                judge.close()

    def test_b5_simple_agg_tinyint_min_max_schema_regression_and_q1_bigint(self):
        """Regression for B5_simple_agg MIN(int8)/MAX(int8) declared TINYINT and PDS-H Q1 canonical BIGINT."""
        import os
        import sys
        import tempfile
        from bench import engines, lane

        root = Path(__file__).resolve().parents[2]
        env_bin = os.environ.get("ZPQ_CHECK_BIN")
        zpq_check = Path(env_bin) if env_bin else root / "zig-out/bin/zpq-check"
        self.assertTrue(zpq_check.is_file(), f"missing zpq-check binary: {zpq_check}")
        cpus = sorted(os.sched_getaffinity(0))[:1] if hasattr(os, "sched_getaffinity") else [0]
        venv_py = root / ".venv/bin/python"
        py_bin = str(venv_py) if venv_py.is_file() else sys.executable

        b5_pin = json.loads(suites.PINS.read_text())["reads-sf1/bench100/B5_simple_agg"]
        self.assertEqual(
            b5_pin["types"],
            {"a0": "BIGINT", "a1": "BIGINT", "a2": "TINYINT", "a3": "TINYINT", "a4": "DOUBLE"},
        )
        self.assertEqual(b5_pin["input"]["columns"]["int8"], "TINYINT")
        self.assertEqual(b5_pin["input"]["bytes"], 174756546)
        self.assertEqual(
            b5_pin["input"]["footer_sha256"],
            "cdca1929e36c1b81059d627cf39d9d32d38d8b317b2a9e01e0ea1ab98904c549",
        )
        self.assertEqual(
            b5_pin["query_sha256"],
            "93a8908bf370c6467b937436c7b609e526b62fa92d42c0403cce9cd25e5ff3c7",
        )
        self.assertEqual(
            b5_pin["rows"],
            [{"a0": 2097152, "a1": 109970093891514, "a2": -128, "a3": 127, "a4": 0.0007673478091335466}],
        )
        self.assertEqual(
            b5_pin["float_agg"]["exact_rows"],
            [{"a4": "30397778463498659763269685/39614081257132168796771975168"}],
        )

        # PDS-H Q1 keeps canonical BIGINT for sum_qty and count_order.
        q1_pin = json.loads(suites.PINS.read_text())["pdsh/publisher-sf1/1"]
        self.assertEqual(q1_pin["types"]["sum_qty"], "BIGINT")
        self.assertEqual(q1_pin["types"]["count_order"], "BIGINT")

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            fixture = td_path / "bench100.parquet"
            fixture.write_bytes(b"PAR1")
            b5_case = {
                "id": "reads-sf1/bench100/B5_simple_agg",
                "suite": "reads-sf1",
                "inputs": [str(fixture)],
                "output": "rows",
                "truth": {"ranks": []},
                "pin": {
                    "rows": suites.dumps(b5_pin["rows"]),
                    "why": b5_pin["why"],
                    "column_types": [{"name": k, "type": v} for k, v in b5_pin["types"].items()],
                    "float_agg": b5_pin["float_agg"],
                },
            }
            b5_ans = td_path / "b5.jsonl"
            b5_ans.write_text(json.dumps(b5_pin["rows"][0]) + "\n")

            judge = lane.Judge(zpq_check, "missing-duckdb", py_bin, cpus, None)
            try:
                # zpq / zpq_prev (int8) and Polars (Int8) PASS against declared TINYINT a2/a3.
                for eng_kind, obs in (
                    ("zpq", [
                        {"name": "a0", "type": "int64"}, {"name": "a1", "type": "int64"},
                        {"name": "a2", "type": "int8"}, {"name": "a3", "type": "int8"},
                        {"name": "a4", "type": "double"},
                    ]),
                    ("polars", [
                        {"name": "a0", "type": "Int64"}, {"name": "a1", "type": "Int64"},
                        {"name": "a2", "type": "Int8"}, {"name": "a3", "type": "Int8"},
                        {"name": "a4", "type": "Float64"},
                    ]),
                ):
                    ok, why = judge(b5_case, b5_ans, False, eng_kind, observed_schema=obs)
                    self.assertTrue(ok, (eng_kind, why))

                # DuckDB DESCRIBE emits TINYINT for a2/a3 (matching) and HUGEINT for a1 (rejected vs BIGINT).
                ok_d, why_d = judge(b5_case, b5_ans, False, "duckdb", observed_schema=[
                    {"name": "a0", "type": "BIGINT"}, {"name": "a1", "type": "HUGEINT"},
                    {"name": "a2", "type": "TINYINT"}, {"name": "a3", "type": "TINYINT"},
                    {"name": "a4", "type": "DOUBLE"},
                ])
                self.assertFalse(ok_d)
                self.assertIn("column a1 has type HUGEINT, want BIGINT", why_d or "")

                # Wrong width or unsignedness on a2/a3 (BIGINT/int64, int16, uint8/UTINYINT) MUST FAIL.
                for bad_a2 in ("BIGINT", "int64", "Int64", "SMALLINT", "uint8", "UTINYINT"):
                    ok_bad, why_bad = judge(b5_case, b5_ans, False, "zpq", observed_schema=[
                        {"name": "a0", "type": "int64"}, {"name": "a1", "type": "int64"},
                        {"name": "a2", "type": bad_a2}, {"name": "a3", "type": "int8"},
                        {"name": "a4", "type": "double"},
                    ])
                    self.assertFalse(ok_bad, bad_a2)
                    self.assertIn("column a2 has type", why_bad or "")
                    self.assertIn("want TINYINT", why_bad or "")

                # Live local fixture verification when bench100.parquet + DuckDB/Polars exist.
                real_b100 = suites.DATA / "reads-sf1/bench100.parquet"
                duckdb_bin = Path.home() / ".cache/zpq-duckdb2/bin-2.0.1/duckdb"
                if real_b100.is_file() and duckdb_bin.is_file():
                    real_b5 = suites.cases(suites=["reads-sf1"], only=["reads-sf1/bench100/B5_simple_agg"])[0]
                    d_probe = engines.probe_schema(
                        "duckdb20", {"kind": "duckdb", "path": str(duckdb_bin)},
                        real_b5, py_bin, td_path, cpus=cpus,
                    )
                    self.assertTrue(d_probe["ok"], d_probe)
                    self.assertEqual(
                        d_probe["schema"],
                        [
                            {"name": "a0", "type": "BIGINT"}, {"name": "a1", "type": "HUGEINT"},
                            {"name": "a2", "type": "TINYINT"}, {"name": "a3", "type": "TINYINT"},
                            {"name": "a4", "type": "DOUBLE"},
                        ],
                    )
                    polars_py = Path.home() / "bench/zpq-fair/venv-polars2/bin/python"
                    if polars_py.is_file():
                        p_probe = engines.probe_schema(
                            "polars", {"kind": "polars", "path": str(polars_py)},
                            real_b5, py_bin, td_path, cpus=cpus,
                        )
                        self.assertTrue(p_probe["ok"], p_probe)
                        self.assertEqual(
                            p_probe["schema"],
                            [
                                {"name": "a0", "type": "Int64"}, {"name": "a1", "type": "Int64"},
                                {"name": "a2", "type": "Int8"}, {"name": "a3", "type": "Int8"},
                                {"name": "a4", "type": "Float64"},
                            ],
                        )
                        ok_p_live, why_p_live = judge(real_b5, b5_ans, False, "polars", observed_schema=p_probe["schema"])
                        self.assertTrue(ok_p_live, why_p_live)
            finally:
                judge.close()


if __name__ == "__main__":
    unittest.main()
