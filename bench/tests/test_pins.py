"""bench/pins.json: the cells it holds, what binds it to them, and which engines' answers it judges.

    .venv/bin/python -m unittest discover -s bench/tests
"""

import hashlib
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from bench import lane, suites

HELD = ["pdsh/publisher-sf1/1", "pdsh/publisher-sf1/6", "pdsh/publisher-sf10/1", "pdsh/publisher-sf10/6",
        "pdsh/ours-snappy-sf10/1", "pdsh/ours-snappy-sf30/1", "pdsh/ours-snappy-sf30/6",
        "reads-sf1/li_snappy/LS2_q6", "reads-sf1/li_zstd/LZ2_q6"]


def pins():
    return json.loads(suites.PINS.read_text(), parse_float=Decimal)


def planned():
    return {c["id"]: c for c in suites.pdsh() + suites.reads()}


def fake_parquet(path, footer):
    path.write_bytes(b"PAR1" + b"\0" * 64 + footer + len(footer).to_bytes(4, "little") + b"PAR1")


class Pins(unittest.TestCase):
    def test_the_nine_held_cells_are_pinned_and_the_tile_control_is_not(self):
        self.assertEqual(sorted(pins()), sorted(HELD))
        self.assertIn("pdsh/ours-snappy-sf10/6", planned())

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
                    elif ty == "BIGINT":
                        self.assertIsInstance(v, int, (id_, name))
                    else:
                        self.assertEqual((ty, type(v)), ("VARCHAR", str), (id_, name))

    def test_a_zpq_arm_of_a_pinned_cell_answers_to_the_pin_and_every_other_arm_to_the_truth(self):
        case = planned()["pdsh/publisher-sf1/6"]
        truth = case["truth"]
        old = {"compare": truth["mode"], "sql": truth["sql"], "setup": truth["setup"], "ranks": truth["ranks"]}
        self.assertEqual(lane.spec(case, "zpq"), {**old, "text_numbers": False})  # no pin attached: nothing changes
        case["pin"] = {"rows": suites.dumps(pins()[case["id"]]["rows"]), "why": "w"}
        pinned = lane.spec(case, "zpq")
        self.assertEqual((pinned["compare"], pinned["why"], "sql" in pinned), ("pinned", "w", False))
        self.assertEqual(json.loads(pinned["rows"], parse_float=Decimal), pins()[case["id"]]["rows"])
        self.assertEqual(lane.spec(case, "duckdb"), {**old, "text_numbers": True})
        self.assertEqual(lane.spec(case, "polars"), {**old, "text_numbers": False})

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


if __name__ == "__main__":
    unittest.main()
