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


if __name__ == "__main__":
    unittest.main()
