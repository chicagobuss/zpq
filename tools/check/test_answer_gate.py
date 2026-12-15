"""Negative cases for the landing comparators. Run with the tier's Python."""
from contextlib import redirect_stderr, redirect_stdout
import io
from pathlib import Path
from subprocess import CompletedProcess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

import fleet_compare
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
        self.assertNotEqual(tpc.reason_of("a"*150 + "x", ""), tpc.reason_of("a"*150 + "y", ""))


class Fleet(unittest.TestCase):
    @staticmethod
    def parquet(sign, extra=None, **options):
        table = {"x": [float("-nan" if sign < 0 else "nan"), 1.0, 2.0, 3.0]}
        if extra is not None:
            table["extra"] = extra
        out = io.BytesIO()
        pq.write_table(pa.table(table), out, **options)
        return out.getvalue()

    def test_parquet_layout(self):
        ref = self.parquet(1)
        self.assertTrue(fleet_compare.same_parquet(ref, self.parquet(-1)))
        for change in [dict(row_group_size=2), dict(write_statistics=False),
                       dict(compression="gzip"), dict(use_dictionary=False)]:
            self.assertFalse(fleet_compare.same_parquet(ref, self.parquet(-1, **change)))

    def test_signed_zero(self):
        for array in (lambda n: pa.array([n]*4, pa.float16()),
                      lambda n: pa.array([[n]]*4, pa.list_(pa.float32())),
                      lambda n: pa.array([{"v": n}]*4),
                      lambda n: pa.array([[("v", n)]]*4, pa.map_(pa.string(), pa.float64()))):
            a = self.parquet(1, array(0.0))
            self.assertTrue(fleet_compare.same_parquet(a, self.parquet(-1, array(0.0))))
            self.assertFalse(fleet_compare.same_parquet(a, self.parquet(-1, array(-0.0))))


if __name__ == "__main__":
    unittest.main()
