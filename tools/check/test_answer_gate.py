"""Negative cases for the landing comparators. Run with the tier's Python."""
from contextlib import redirect_stderr, redirect_stdout
import csv
import io
from pathlib import Path
from subprocess import CompletedProcess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import tpc_answers as tpc


class TPC(unittest.TestCase):
    def test_stale_output_and_incomplete_runs(self):
        with TemporaryDirectory() as d:
            stale = Path(d, "h01_j1-out.parquet")
            for rc, log in [(139, ""), (-11, ""), (0, ""), (1, "check: 0/1 checks match\n")]:
                stale.touch()
                with patch.object(tpc.subprocess, "run") as run:
                    def fake(*args, **kwargs):
                        kwargs["stdout"].write(log)
                        return CompletedProcess([], rc)
                    run.side_effect = fake
                    with self.assertRaises(RuntimeError):
                        tpc.run_check(["h01_j1.json"], d)
                self.assertFalse(stale.exists())

    def test_bad_points_never_update_ledger(self):
        q = dict(suite="h", n=1, unchecked=False, sql="select 1", added_sql="select 1 order by 1")
        with TemporaryDirectory() as d, patch.object(tpc, "OUT", d), patch.object(tpc, "write_cases"), \
                patch.object(tpc, "type_pairs", return_value=[]), patch.object(tpc, "duck", return_value="1"):
            work = Path(d, "work")
            work.mkdir()
            for point in ("j1", "j16", "mem", "ord"):
                (work / f"h01_{point}-out.parquet").touch()
            ledger = Path(d, "ledger")
            for point, reason in [("j1", "zpq timeout"), ("j16", "point 0: the query is INT"),
                                  ("ord", "point 0: wrong order"), ("ord", "zpq signal 11")]:
                with patch.object(tpc, "run_check", return_value={"h01_" + point: reason}):
                    with redirect_stderr(io.StringIO()), redirect_stdout(io.StringIO()):
                        self.assertNotEqual(tpc.judge([q], ledger), 0)
                self.assertFalse(ledger.exists())
            with self.assertRaises(RuntimeError):
                tpc.shown_reason(CompletedProcess([], 0, "check: 1/1 checks match", ""))

    def test_full_refusals(self):
        a = "sql: HAVING x FROM '/tmp/.zpq-cte-1/cte0.parquet' not supported\nzpq query: HavingNotSupported"
        b = a.replace("cte-1", "cte-2")
        self.assertEqual(tpc.reason_of(a, ""), tpc.reason_of(b, ""))
        self.assertNotEqual(tpc.reason_of(a, ""), tpc.reason_of(b.replace("not supported", "new error"), ""))
        # The position moves with the length of the data paths.
        a = 'sql parse error: 1:765: near "SELECT": syntax error\nzpq query: invalid SQL'
        self.assertEqual(tpc.reason_of(a, ""), tpc.reason_of(a.replace("765", "829"), ""))
        self.assertNotEqual(tpc.reason_of(a, ""), tpc.reason_of(a.replace("SELECT", "FROM"), ""))

    def test_round_window_decimal_avgs(self):
        sql = (
            "SELECT g, avg(sum(x)) OVER (PARTITION BY g) AS avg_x, "
            "avg(y) OVER (PARTITION BY g) AS avg_y FROM t"
        )
        pairs = [{"column": "avg_x", "duck": "DOUBLE", "written": "DECIMAL(38,2)"}]
        rewritten, cols = tpc.round_window_decimal_avgs(sql, pairs)
        self.assertEqual(cols, [("avg_x", 38, 2)])
        self.assertIn("avg(y) OVER (PARTITION BY g) AS avg_y", rewritten)
        self.assertNotIn("avg(sum(x)) OVER", rewritten)
        # Positive, negative, half-way ties, zero, and all-NULL partitions in DuckDB.
        if Path(tpc.DUCK).exists():
            expr = tpc.rounded_window_avg("x", "PARTITION BY g", 38, 2)
            out = tpc.duck(
                "WITH t(g, x) AS (VALUES "
                "(1, 0.00::DECIMAL(10,2)), (1, 0.01::DECIMAL(10,2)), "
                "(2, 0.00::DECIMAL(10,2)), (2, 0.00::DECIMAL(10,2)), (2, 0.01::DECIMAL(10,2)), "
                "(3, 0.00::DECIMAL(10,2)), (3, -0.01::DECIMAL(10,2)), "
                "(4, 0.00::DECIMAL(10,2)), (4, 0.00::DECIMAL(10,2)), (4, -0.01::DECIMAL(10,2)), "
                "(5, -0.01::DECIMAL(10,2)), (5, -0.02::DECIMAL(10,2)), "
                "(6, NULL::DECIMAL(10,2))) "
                f"SELECT DISTINCT g, {expr} AS a, typeof({expr}) AS ty FROM t ORDER BY g"
            )
            got = list(csv.reader(out.strip().splitlines()))[1:]
            self.assertEqual(got, [
                ["1", "0.01", "DECIMAL(38,2)"],
                ["2", "0.00", "DECIMAL(38,2)"],
                ["3", "-0.01", "DECIMAL(38,2)"],
                ["4", "0.00", "DECIMAL(38,2)"],
                ["5", "-0.02", "DECIMAL(38,2)"],
                ["6", "", "DECIMAL(38,2)"],
            ])


if __name__ == "__main__":
    unittest.main()
