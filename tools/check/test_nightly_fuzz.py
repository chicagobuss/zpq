#!/usr/bin/env python3
"""nightly_fuzz.py must fail a suite that can't show it judged this commit."""
import contextlib
import io
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

import mixed_files
import nightly_fuzz

SHA = "0123456789abcdef0123456789abcdef01234567"
SEED = 7
# argv: the draw's folder, the report's text or "" for none, the exit code.
FAKE = """import pathlib, sys
draw = pathlib.Path(sys.argv[1]); draw.mkdir(exist_ok=True)
if sys.argv[2]: (draw / "report.json").write_text(sys.argv[2])
sys.exit(int(sys.argv[3]))"""


class NightlyFuzz(unittest.TestCase):
    def night(self, report, rc=0, seconds="0.01", old=None):
        """One fake suite through main: its exit status and its line in suites.txt."""
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "nightly"
            if old:
                (out / "fake" / str(SEED)).mkdir(parents=True)
                (out / "fake" / str(SEED) / "report.json").write_text(old)
            with mock.patch.object(nightly_fuzz, "OUT", out), \
                    mock.patch.object(nightly_fuzz, "command", lambda name, seed, draw: [
                        sys.executable, "-c", FAKE, str(draw), report, str(rc)]), \
                    mock.patch.object(nightly_fuzz.secrets, "randbits", lambda bits: SEED), \
                    mock.patch.dict(os.environ, {"EXPECT_SHA": SHA, "NIGHTLY_SECONDS": seconds}), \
                    contextlib.redirect_stdout(io.StringIO()):
                status = nightly_fuzz.main(("fake",))
            lines = (out / "suites.txt").read_text().splitlines()
        self.assertEqual(len(lines), 1)
        return status, lines[0]

    def fails(self, why, report, **how):
        status, line = self.night(report, **how)
        self.assertEqual(status, 1, line)
        self.assertRegex(line, "^fake: .*FAILED: .*" + why)

    @staticmethod
    def report(commit=SHA[:12], seed=SEED, judged=5, causes="[]"):
        return f'{{"commit": "{commit}", "seed": {seed}, "judged": {judged}, "causes": {causes}}}'

    def test_judged_draw_passes(self):
        status, line = self.night(self.report())
        self.assertEqual(status, 0, line)
        draws = int(line.split()[1])
        self.assertGreater(draws, 0)
        self.assertEqual(line, f"fake: {draws} draws, {5 * draws} queries judged, zpq {SHA[:12]}, ok")

    def test_finding_fails(self):
        status, line = self.night(self.report(causes='["sum"]'), rc=1)
        self.assertEqual((status, line.rsplit(", ", 1)[1]), (1, "1 causes found"))

    def test_no_report(self):
        for rc in (0, 1, 2):
            self.fails("no report", "", rc=rc)

    def test_old_report(self):
        self.fails("no report", "", old=self.report())

    def test_wrong_commit(self):
        for commit in ("f" * 12, SHA[:12] + "-dirty", SHA[:7], "unknown", ""):
            self.fails("the binary is", self.report(commit=commit))

    def test_wrong_seed(self):
        self.fails("the report is for seed 8", self.report(seed=8))

    def test_nothing_judged(self):
        self.fails("no query was judged", self.report(judged=0))

    def test_exit_code_and_causes_disagree(self):
        self.fails("harness exit 1 with 0 causes", self.report(), rc=1)
        self.fails("harness exit 2", self.report(), rc=2)

    def test_no_draw(self):
        self.fails("no draw was started", self.report(), seconds="-1")


class MixedFilesDraw(unittest.TestCase):
    def test_every_seed_builds(self):
        """A draw that dies while it is built ends the suite for the night."""
        for type_name in mixed_files.TYPES:
            self.assertIn(type_name, mixed_files.SQL)
        with mock.patch.object(mixed_files, "write_files", lambda directory, specs: "dim.parquet"):
            for mode in ("short", "long"):
                for seed in range(int(os.environ.get("MIXED_SEEDS") or 40)):
                    with self.subTest(mode=mode, seed=seed):
                        self.assertTrue(mixed_files.build("work", mode, seed))

    def test_hold_orders_stay_in_the_short_draw(self):
        """File order must not be left to the random sets. Every order is in the commit draw."""
        with mock.patch.object(mixed_files, "write_files", lambda directory, specs: "dim.parquet"):
            cases = mixed_files.build("work", "short", 70)
        ids = {case["id"] for case in cases}
        for order in mixed_files.HOLD_ORDERS:
            label = "hold-%s" % "-".join(order)
            for name, _, _, _ in mixed_files.hold_queries():
                self.assertIn("%s-%s" % (label, name), ids)
            summed = next(case for case in cases if case["id"] == label + "-sum")
            self.assertIn("DECIMAL(38,2)", summed["oracle"]["sql"])
            grouped = next(case for case in cases if case["id"] == label + "-group")
            self.assertIn("DECIMAL(22,2)", grouped["oracle"]["sql"])
        for order in mixed_files.FLOAT_ORDERS:
            label = "float-%s" % "-".join(order)
            for name, _, _, _ in mixed_files.hold_queries():
                self.assertIn("%s-%s" % (label, name), ids)
            grouped = next(case for case in cases if case["id"] == label + "-group")
            self.assertIn("DOUBLE", grouped["oracle"]["sql"])
            summed = next(case for case in cases if case["id"] == label + "-sum")
            self.assertIn("AS DOUBLE", summed["oracle"]["sql"])

    def test_double_holds_the_integer_float_refuses(self):
        def specs(*types):
            return [mixed_files.spec(t) for t in types]
        self.assertEqual(mixed_files.set_type(["i32", "f32", "f64"], specs("i32", "f32", "f64")), "DOUBLE")
        self.assertEqual(mixed_files.set_type(["u32", "f32", "f64"], specs("u32", "f32", "f64")), "DOUBLE")
        self.assertEqual(mixed_files.set_type(["i64", "f32", "f64"], specs("i64", "f32", "f64")), "refuses")
        self.assertEqual(mixed_files.set_type(["i32", "f32"], specs("i32", "f32")), "refuses")
        self.assertEqual(mixed_files.set_type(["i32", "dec0", "f64"], specs("i32", "dec0", "f64")), "refuses")
        self.assertEqual(mixed_files.set_type(["f32", "dec2"], specs("f32", "dec2")), "refuses")
        self.assertEqual(mixed_files.set_type(["dec2", "f64"], specs("dec2", "f64")), "refuses")
        self.assertEqual(mixed_files.set_type(["f32", "f64", "dec4"], specs("f32", "f64", "dec4")), "refuses")


class RegisteredSwitches(unittest.TestCase):
    def test_every_execution_switch_is_registered(self):
        import path_parity
        path_parity.assert_registered()


if __name__ == "__main__":
    unittest.main()
