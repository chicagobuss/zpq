"""Bench rules that must never drift: stalls, quarantine, the denominator, verdicts, hashing, rank checks.

    .venv/bin/python -m unittest discover -s bench/tests
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from bench import engines, lane, replay, score, stalls, suites

MS = 1_000_000
PSI_ZERO = {"host": {"io_some": 0, "io_full": 0, "memory_some": 0, "memory_full": 0},
            "scope": {"io_some": 0, "io_full": 0, "memory_some": 0, "memory_full": 0}}


def rec(case, engine, rep, ms, rnd=0, status="ok", scope_io_us=0, host_full_us=0, read=100, psi=True):
    p = None
    if psi:
        p = json.loads(json.dumps(PSI_ZERO))
        p["scope"]["io_some"], p["host"]["io_full"] = scope_io_us, host_full_us
    return {"case": case, "engine": engine, "rep": rep, "round": rnd, "status": status, "elapsed_ns": ms * MS,
            "psi": p, "read_bytes": read}


def cohort(case, walls, rnd=0, **kw):
    return [rec(case, e, i + 1, w, rnd, **kw) for e in ("zpq", "duckdb20", "polars", "zpq_prev")
            for i, w in enumerate(walls)]


class Stalls(unittest.TestCase):
    def test_signature_needs_host_evidence(self):
        fastest = rec("c", "zpq", 1, 30)
        # +1 s over a 30 ms rep, the scope stalled for all of it, the same bytes: the device got slower.
        self.assertIsNotNone(stalls.stall_evidence(rec("c", "zpq", 2, 1040, scope_io_us=1_000_000), fastest))
        # The same wall with no stall in the scope is the engine's own slowness: scored.
        self.assertIsNone(stalls.stall_evidence(rec("c", "zpq", 2, 1040), fastest))
        # More bytes read means more I/O by the engine, never the host's fault.
        self.assertIsNone(stalls.stall_evidence(rec("c", "zpq", 2, 1040, scope_io_us=1_000_000, read=500), fastest))

    def test_threshold_is_one_second_and_twice_the_fastest(self):
        fastest = rec("c", "zpq", 1, 3000)
        self.assertIsNone(stalls.stall_evidence(rec("c", "zpq", 2, 8900, scope_io_us=9_000_000), fastest))
        self.assertIsNotNone(stalls.stall_evidence(rec("c", "zpq", 2, 9100, scope_io_us=9_000_000), fastest))

    def test_host_io_full_stalls_whatever_the_wall(self):
        self.assertIsNotNone(stalls.stall_evidence(rec("c", "zpq", 2, 31, host_full_us=1_500_000),
                                                   rec("c", "zpq", 1, 30)))

    def test_without_psi_the_signature_alone_stalls(self):
        fastest = rec("c", "zpq", 1, 30, psi=False)
        self.assertIn("no PSI", stalls.stall_evidence(rec("c", "zpq", 2, 1040, psi=False), fastest))

    def test_disturbed_reps_and_warmups(self):
        records = cohort("a", [30, 31, 29]) + cohort("b", [30, 31, 29])
        records.append({**rec("b", "zpq", 0, 5000, psi=False)})  # a slow warm-up is never judged
        self.assertEqual(stalls.disturbed(records, 0), set())
        records.append(rec("a", "polars", 4, 30, status="disturbed"))
        self.assertEqual(stalls.disturbed(records, 0), {"a"})


class Score(unittest.TestCase):
    def header(self, psi=True):
        return {"lane": "cold", "host": "h", "sha": "0" * 40, "reps": 3, "psi": psi}

    def test_quarantine_keeps_the_denominator_and_two_percent_is_incomplete(self):
        planned = [f"s/d/{i}" for i in range(100)]
        records = [r for c in planned for r in cohort(c, [30, 31, 29])]
        s = score.score(self.header(), records, planned)
        self.assertEqual((s["verdict"], s["ship_bar"]["cases"]), ("COMPLETE", 100))
        for i, c in enumerate(planned[:3]):
            for rnd in range(3):  # stalled in the first run and both re-runs
                records += cohort(c, [30, 2000, 29], rnd=rnd, psi=False)
        s = score.score(self.header(), records, planned)
        self.assertEqual(len(s["quarantined"]), 3)
        self.assertEqual(s["ship_bar"]["cases"], 100)
        self.assertEqual(s["verdict"], "INCOMPLETE")

    def test_a_rerun_that_comes_back_clean_is_scored(self):
        planned = ["s/d/0"]
        records = cohort("s/d/0", [30, 2000, 29], psi=False) + cohort("s/d/0", [30, 31, 29], rnd=1)
        s = score.score(self.header(), records, planned)
        self.assertEqual((s["verdict"], s["quarantined"]), ("COMPLETE", {}))
        self.assertEqual(s["cells"]["s/d/0"]["zpq"]["median_ns"], 30 * MS)

    def test_a_stall_without_a_rerun_yet_is_pending_not_scored(self):
        s = score.score(self.header(), cohort("s/d/0", [30, 2000, 29], psi=False), ["s/d/0"])
        self.assertEqual((s["verdict"], s["pending_rerun"]), ("INCOMPLETE", ["s/d/0"]))

    def test_no_psi_is_uncertified(self):
        planned = ["s/d/0"]
        self.assertEqual(score.score(self.header(psi=False), cohort("s/d/0", [30, 31, 29]), planned)["verdict"],
                         "UNCERTIFIED")

    def test_missing_cells_are_incomplete(self):
        self.assertEqual(score.score(self.header(), cohort("s/d/0", [30, 31, 29]), ["s/d/0", "s/d/1"])["verdict"],
                         "INCOMPLETE")

    def test_a_zpq_failure_is_a_failed_cell_and_rival_failures_split_by_reason(self):
        planned = ["s/d/0", "s/d/1", "s/d/2", "s/d/3"]
        records = [r for c in planned for r in cohort(c, [30, 31, 29])]
        for r in records:
            if r["case"] == "s/d/0" and r["engine"] == "zpq":
                r.update(status="failed", reason="sql parse error")
            if r["case"] == "s/d/1" and r["engine"] == "polars":
                r.update(status="wrong", reason="row 0 mismatch")
            if r["case"] == "s/d/2" and r["engine"] == "polars":
                r.update(status="failed", reason="oom")
        bar = score.score(self.header(), records, planned)["ship_bar"]
        self.assertEqual(bar["zpq_failed"], ["s/d/0"])
        self.assertEqual((bar["behind"], bar["over_1_5x"], bar["met"]), (1, 1, False))  # ties are not behind
        self.assertEqual(bar["beats"]["polars"], 1)  # s/d/2 execution failure counts as win; s/d/1 wrong excluded
        self.assertEqual(bar["comparable"]["polars"], 3)
        self.assertEqual(len(bar["rival_incorrect"]), 1)
        self.assertEqual(bar["rival_incorrect"][0]["label"], "rival answer incorrect: not timed")
        self.assertEqual(bar["rival_incorrect"][0]["reason"], "row 0 mismatch")

    def test_majority_and_twenty_percent(self):
        planned = [f"s/d/{i}" for i in range(10)]
        records = []
        for i, c in enumerate(planned):
            for e, ms in (("zpq", 100 if i < 8 else 120), ("duckdb20", 110), ("polars", 110)):
                records += [rec(c, e, k, ms) for k in (1, 2, 3)]
        self.assertTrue(score.score(self.header(), records, planned)["ship_bar"]["met"])
        for r in records:
            if r["engine"] == "zpq" and r["case"] == "s/d/0":
                r["elapsed_ns"] = 120 * MS
        self.assertFalse(score.score(self.header(), records, planned)["ship_bar"]["met"])


class Neighbours(unittest.TestCase):
    """Release gate G3's bench bound: each neighbour within the factor of its group's headline."""
    SPEC = {"bench": {"factor": 2.0, "factors": {"slow": 4.0}},
            "known_red": {"neighbours:fast:red": "OWNER"},
            "cases": [{"id": f"neighbours:{g}:{r}"} for g, r in (("fast", "headline"), ("fast", "near"),
                                                                    ("fast", "far"), ("fast", "red"),
                                                                    ("slow", "headline"), ("slow", "far"))]}

    def cell(self, ms):
        return {"zpq": {"median_ns": ms * MS}}

    def test_a_neighbour_past_its_factor_fails_the_bound_and_a_known_red_one_does_not(self):
        table = {"neighbours/fast/headline": self.cell(100), "neighbours/fast/near": self.cell(190),
                 "neighbours/fast/far": self.cell(480), "neighbours/fast/red": self.cell(500),
                 "neighbours/slow/headline": self.cell(100), "neighbours/slow/far": self.cell(390)}
        b = score.bounds(table, self.SPEC)
        self.assertFalse(b["met"])
        self.assertEqual([r["case"] for r in b["red"]], ["neighbours:fast:far"])
        self.assertEqual([(r["case"], r["owner"]) for r in b["known_red"]], [("neighbours:fast:red", "OWNER")])
        table["neighbours/fast/far"] = self.cell(150)
        self.assertTrue(score.bounds(table, self.SPEC)["met"])

    def test_a_known_red_neighbour_within_its_bound_is_named_and_a_missing_cell_fails(self):
        table = {"neighbours/fast/headline": self.cell(100), "neighbours/fast/near": self.cell(100),
                 "neighbours/fast/far": self.cell(100), "neighbours/fast/red": self.cell(120),
                 "neighbours/slow/headline": self.cell(100)}
        b = score.bounds(table, self.SPEC)
        self.assertEqual([r["case"] for r in b["known_red_within"]], ["neighbours:fast:red"])
        self.assertEqual(b["missing"], ["neighbours:slow:far"])
        self.assertFalse(b["met"])
        self.assertIsNone(score.bounds({"clickbench/hits/0": self.cell(1)}, self.SPEC))

    def test_the_suite_is_the_check_files_cases_with_their_oracle(self):
        spec = json.loads(suites.NEIGHBOURS.read_text())
        built = {c["id"]: c for c in suites.neighbours()}
        self.assertEqual(len(built), len(spec["cases"]))
        for c in spec["cases"]:
            _, group, role = c["id"].split(":")
            b = built[f"neighbours/{group}/{role}"]
            self.assertEqual(b["truth"]["mode"], c["oracle"]["compare"])
            self.assertNotIn("{path}", b["zpq"][2] + b["truth"]["sql"])
            self.assertTrue(c["oracle"]["took"], c["id"])
        for group in {c["id"].split(":")[1] for c in spec["cases"]}:
            self.assertIn(f"neighbours/{group}/headline", built)
        self.assertTrue(set(spec["known_red"]) <= {c["id"] for c in spec["cases"]})


class Answers(unittest.TestCase):
    def test_hash_keeps_order_only_where_the_query_orders(self):
        with tempfile.TemporaryDirectory() as d:
            a, b = Path(d, "a"), Path(d, "b")
            a.write_text('[{"k":1,"v":2.50},{"k":2,"v":1}]')
            b.write_text('{"k":2,"v":1}\n{"k":1,"v":2.50}\n')
            self.assertEqual(lane.canonical_hash(a, False), lane.canonical_hash(b, False))
            self.assertNotEqual(lane.canonical_hash(a, True), lane.canonical_hash(b, True))
            b.write_text('[{"k":1,"v":2.5},{"k":2,"v":1}]')  # 2.5 is not 2.50 as text: judged again, not trusted
            self.assertNotEqual(lane.canonical_hash(a, True), lane.canonical_hash(b, True))

    def test_ranks_are_answer_positions(self):
        self.assertEqual(suites.ranks("SELECT a, count(*) AS c FROM t GROUP BY a ORDER BY c DESC LIMIT 10"), [1])
        self.assertEqual(suites.ranks("SELECT UserID, extract(minute FROM toDateTime(EventTime)) AS m, COUNT(*) "
                                      "FROM hits GROUP BY 1, 2 ORDER BY COUNT(*) DESC LIMIT 10"), [2])
        self.assertEqual(suites.ranks("SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC"), [2])
        self.assertEqual(suites.ranks("SELECT SearchPhrase FROM hits ORDER BY EventTime LIMIT 10"), [])
        self.assertEqual(suites.ranks("SELECT a, b FROM t ORDER BY 2, a"), [1, 0])

    def test_a_session_splits_into_its_runs(self):
        out = "__RUN_0\n[{\"x\":1}]\nRun Time (s): real 0.004 user 0.1 sys 0.0\n__RUN_1\n[{\"x\":1}]\n" \
              "Run Time (s): real 0.002 user 0.1 sys 0.0\n"
        with tempfile.TemporaryDirectory() as d:
            answers = [str(Path(d, f"a{i}")) for i in range(2)]
            self.assertEqual(engines.split_session(out, answers), [4 * MS, 2 * MS])
            self.assertEqual(Path(answers[1]).read_text(), '[{"x":1}]')
            with self.assertRaises(ValueError):
                engines.split_session(out, answers + [str(Path(d, "a2"))])


class Replay(unittest.TestCase):
    def test_old_runs_are_quarantined_not_scored(self):
        with tempfile.TemporaryDirectory() as d:
            old = Path(d, "host-abc-cold")
            old.mkdir()
            cases = [{"suite": "s", "dataset": "d", "query_id": str(i)} for i in range(2)]
            Path(d, "host-abc-cold.config.json").write_text(json.dumps(
                {"reps": 3, "cases": cases, "engines": {"zpq": {}}, "candidates": {"zpq": {"revision": "f" * 40}}}))
            rows = [{"type": "attempt", "suite": "s", "dataset": "d", "query_id": str(i), "engine": e, "rep": k,
                     "status": "ok", "validation": "ok", "wall_ns": (2000 if (i, k) == (1, 2) else 30) * MS}
                    for i in range(2) for e in ("zpq", "duckdb20", "polars") for k in (1, 2, 3)]
            Path(old, "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            out = replay.convert(old, Path(d, "out"))
            head = json.loads(Path(out, "header.json").read_text())
            records = [json.loads(x) for x in Path(out, "journal.jsonl").read_text().splitlines()]
            s = score.score(head, records, json.loads(Path(out, "planned.json").read_text()), head["max_round"])
            self.assertEqual(list(s["quarantined"]), ["s/d/1"])
            self.assertNotIn("s/d/1", [c for _, c in s["ship_bar"]["worst"]])
            self.assertEqual(s["verdict"], "INCOMPLETE")


class CsvSuite(unittest.TestCase):
    def test_every_engine_writes_parquet_judged_on_values_against_the_texts_exact_reading_streamed(self):
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "csv").mkdir()
            for name in suites.CSV_TYPES:
                (Path(d) / "csv" / f"{name}.csv").write_text("x\n")
            old, suites.DATA = suites.DATA, Path(d)
            try:
                cases = suites.cases(["csv"])
            finally:
                suites.DATA = old
        self.assertEqual({c["dataset"] for c in cases}, set(suites.CSV_TYPES))
        for c in cases:
            self.assertEqual((c["output"], c["truth"]["mode"], c["polars"]["form"]), ("parquet", "written_hash", "csv"))
            self.assertIn("memory_limit", c["truth"]["setup"])  # the judge's DuckDB stays small beside the engines
            self.assertEqual(c["zpq"], ["query", c["inputs"][0]])
            sql = c["truth"]["sql"]
            # The text as written: every field VARCHAR, a quoted "" never NULL, then each column's exact type.
            self.assertIn("all_varchar=true", sql)
            self.assertIn("allow_quoted_nulls=false", sql)
            for name, ty in suites.CSV_TYPES[c["dataset"]]:
                self.assertIn(f'CAST("{name}" AS {ty}) AS "{name}"', sql)
        self.assertNotIn("csv", suites.SUITES)  # 21 GB of inputs: asked for by name, never a default


class ExpressionSuite(unittest.TestCase):
    def test_default_only_plans_every_expression_case(self):
        with tempfile.TemporaryDirectory() as d:
            source = Path(d) / "reads-sf1" / "bench100.parquet"
            source.parent.mkdir()
            source.touch()
            old, suites.DATA = suites.DATA, Path(d)
            try:
                ids = {c["id"] for c in suites.expressions()}
                planned = suites.cases(only=sorted(ids))
            finally:
                suites.DATA = old
        self.assertEqual(len(ids), 7)
        self.assertEqual({c["id"] for c in planned}, ids)


@unittest.skipUnless(engines.POLARS.is_file(), "no Polars 2 interpreter")
class PolarsAnswer(unittest.TestCase):
    def test_a_scalar_returning_plan_is_one_positional_cell(self):
        with tempfile.TemporaryDirectory() as d:
            output = Path(d, "answer.json")
            req = json.dumps({"runs": 1, "answers": [str(output)]})
            code = ("import sys; sys.path.insert(0, 'bench'); import polars_run as p; "
                    "p.plan = lambda pl, req: pl.DataFrame({'n': [3]}).item(); p.main()")
            result = subprocess.check_output([str(engines.POLARS), "-c", code, req],
                                             cwd=engines.ROOT, text=True)
            self.assertEqual(json.loads(output.read_text()), [{"column_0": 3}])
            self.assertEqual(len(json.loads(result)["engine_ns"]), 1)

    def test_a_derived_minute_named_event_time_is_not_a_timestamp(self):
        code = ("import sys, polars as pl; sys.path.insert(0, 'bench'); import polars_run as p; "
                "f = pl.DataFrame({'EventTime': pl.Series([28], dtype=pl.Int8), 'n': [3]}); "
                "g = pl.DataFrame({'EventTime': pl.Series([1373896800], dtype=pl.Int64)}).with_columns("
                "(pl.col('EventTime') * 1_000_000).cast(pl.Datetime('us'))); "
                "print(p.answer(pl, f, {})); print(p.answer(pl, g, {}))")
        out = subprocess.check_output([str(engines.POLARS), "-c", code], cwd=engines.ROOT, text=True).split()
        self.assertEqual(out, ['[{"EventTime":28,"n":3}]', '[{"EventTime":1373896800}]'])


class ComparatorPins(unittest.TestCase):
    def test_arch_duckdb_manifest_matches_installed_binary(self):
        manifest = json.loads((engines.ROOT / "bench/arch_duckdb.json").read_text())
        self.assertEqual(manifest["version"], engines.DUCKDB_VERSION)
        self.assertEqual(manifest["release"], f"https://github.com/duckdb/duckdb/releases/tag/v{manifest['version']}")
        self.assertEqual(set(manifest["platforms"]), {"linux-amd64", "linux-arm64", "osx-universal"})
        for plat, entry in manifest["platforms"].items():
            for field in ("archive_sha256", "binary_sha256"):
                digest = entry[field]
                self.assertEqual(len(digest), 64, f"{plat}.{field}")
                self.assertTrue(all(c in "0123456789abcdef" for c in digest), f"{plat}.{field}")
        if engines.DUCKDB.is_file() and os.uname().sysname == "Linux" and os.uname().machine == "x86_64":
            self.assertEqual(engines.sha256(engines.DUCKDB), manifest["platforms"]["linux-amd64"]["binary_sha256"])

    def test_arch_prepare_requires_manifest_duckdb_version(self):
        script = engines.ROOT / "bench/arch_prepare.sh"
        ver = json.loads((engines.ROOT / "bench/arch_duckdb.json").read_text())["version"]
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            study = root / "study"
            study.mkdir()
            dummy = root / "in.parquet"
            dummy.write_bytes(b"")
            out = root / "out"
            out.mkdir()
            (out / "manifest.json").write_text("{}")

            def run_with_version(v):
                stub = root / f"duckdb-{v}"
                stub.write_text(f"#!/bin/sh\necho 'v{v} (Cyanoptera)'\n")
                stub.chmod(0o755)
                return subprocess.run(
                    ["bash", str(script), "--duckdb", str(stub), "--study", str(study),
                     "--lineitem", str(dummy), "--clickbench", str(dummy), "--out", str(out)],
                    capture_output=True, text=True,
                )

            old = run_with_version("2.0.0")
            self.assertEqual(old.returncode, 2)
            self.assertIn(f"DuckDB {ver} required", old.stderr)

            cur = run_with_version(ver)
            self.assertEqual(cur.returncode, 2)
            self.assertIn("sealed set already exists", cur.stderr)

    def test_polars_version_mismatch_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            fake_py = root / "python"
            fake_py.write_text("#!/bin/sh\necho 2.0.0\n")
            fake_py.chmod(0o755)
            with self.assertRaisesRegex(ValueError, f"Polars {engines.POLARS_VERSION} required.*2\\.0\\.0"):
                engines.describe("polars", fake_py)

            # Also verify polars_run.py refuses a mismatched Polars module at runtime.
            fake_pkg = root / "polars"
            fake_pkg.mkdir()
            (fake_pkg / "__init__.py").write_text('__version__ = "2.0.0"\n')
            req = json.dumps({"runs": 1, "answers": []})
            env = {**os.environ, "PYTHONPATH": str(root)}
            res = subprocess.run(
                [sys.executable, str(engines.ROOT / "bench/polars_run.py"), req],
                capture_output=True, text=True, env=env,
            )
            self.assertNotEqual(res.returncode, 0)
            self.assertIn(f"Polars {engines.POLARS_VERSION} required", res.stderr)
            self.assertIn("2.0.0", res.stderr)

            # Also verify arch_polars.py refuses a mismatched Polars module at runtime.
            res_arch = subprocess.run(
                [sys.executable, str(engines.ROOT / "bench/arch_polars.py"), "unused.json", "unused.out"],
                capture_output=True, text=True, env=env,
            )
            self.assertNotEqual(res_arch.returncode, 0)
            self.assertIn(f"Polars {engines.POLARS_VERSION} required", res_arch.stderr)
            self.assertIn("2.0.0", res_arch.stderr)


if __name__ == "__main__":
    unittest.main()
