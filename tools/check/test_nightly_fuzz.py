#!/usr/bin/env python3
"""nightly_fuzz.py, nightly stage coverage, and controller judging self-tests."""
import contextlib
import copy
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools/release"))

import mixed_files
import nightly_fuzz
import nightly_judge

SHA = "0123456789abcdef0123456789abcdef01234567"
SEED = 7
# argv: the draw's folder, the report's text or "" for none, the exit code.
FAKE = """import pathlib, sys
draw = pathlib.Path(sys.argv[1]); draw.mkdir(exist_ok=True)
if sys.argv[2]: (draw / "report.json").write_text(sys.argv[2])
sys.exit(int(sys.argv[3]))"""


def check_nightly_coverage(full_stages, shards_doc, linux=True):
    """Raise AssertionError unless the nightly groups partition the full tier's stages."""
    groups = shards_doc["nightly"]["groups"]
    shards = shards_doc["shards"]
    missing_groups = [g for g in groups if g not in shards]
    if missing_groups:
        raise AssertionError(f"nightly groups absent from shards.json: {missing_groups}")
    seen = {}
    duplicates = []
    for g in groups:
        for st in shards[g]["stages"]:
            if st in seen:
                duplicates.append((st, seen[st], g))
            else:
                seen[st] = g
    if duplicates:
        raise AssertionError(f"stages in multiple nightly groups: {duplicates}")
    # build.zig shardStages prepends "fixtures" to every shard automatically.
    covered = set(seen) | {"fixtures"}
    expected = set(full_stages)
    if not linux:
        # stack-musl is Linux-only in build.zig, while nightly runs on Linux x86 and ARM.
        expected.add("stack-musl")
    missing = sorted(expected - covered)
    extra = sorted(covered - expected)
    if missing or extra:
        raise AssertionError(f"nightly coverage mismatch: missing={missing}, extra={extra}")


def full_tier_stages():
    zig = os.environ.get("ZIG") or shutil.which("zig")
    if not zig:
        raise AssertionError("ZIG not set and zig not on PATH")
    res = subprocess.run([zig, "build", "check-stages", "-Dtier=full"],
                         cwd=ROOT, text=True, capture_output=True, check=True)
    lines = [line.strip() for line in res.stdout.splitlines() if line.strip()]
    if not lines:
        raise AssertionError("zig build check-stages produced no output")
    return lines[-1].split(",")


def parse_workflow_jobs(text):
    """Extract per-job blocks from .github/workflows/nightly.yml without PyYAML."""
    jobs = {}
    in_jobs = False
    cur = None
    for line in text.splitlines():
        if line == "jobs:":
            in_jobs = True
            continue
        if not in_jobs:
            continue
        if line and not line.startswith(" "):
            break
        m = re.match(r"^  ([a-z0-9_-]+):\s*$", line)
        if m:
            cur = m.group(1)
            jobs[cur] = []
        elif cur is not None:
            jobs[cur].append(line)
    return {k: "\n".join(v) for k, v in jobs.items()}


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


class NightlyCoverage(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.shards_doc = json.loads((ROOT / "tools/check/shards.json").read_text())
        cls.full_stages = full_tier_stages()

    def test_nightly_groups_cover_full_tier(self):
        check_nightly_coverage(self.full_stages, self.shards_doc, linux=(sys.platform == "linux"))

    def test_missing_full_stage_fails_coverage(self):
        for removed in ("grammar", "units-core", "stack-musl"):
            doc = copy.deepcopy(self.shards_doc)
            for g in doc["nightly"]["groups"]:
                stages = doc["shards"][g]["stages"]
                if removed in stages:
                    stages.remove(removed)
            with self.assertRaisesRegex(AssertionError, re.escape(removed)):
                check_nightly_coverage(self.full_stages, doc, linux=(sys.platform == "linux"))

    def test_duplicate_and_unknown_stage_fails_coverage(self):
        doc = copy.deepcopy(self.shards_doc)
        g0, g1 = doc["nightly"]["groups"][:2]
        doc["shards"][g1]["stages"].append(doc["shards"][g0]["stages"][0])
        with self.assertRaisesRegex(AssertionError, "multiple nightly groups"):
            check_nightly_coverage(self.full_stages, doc, linux=(sys.platform == "linux"))

        doc2 = copy.deepcopy(self.shards_doc)
        doc2["shards"][g0]["stages"].append("nonexistent-stage")
        with self.assertRaisesRegex(AssertionError, "nonexistent-stage"):
            check_nightly_coverage(self.full_stages, doc2, linux=(sys.platform == "linux"))

    def test_nightly_workflow_matches_shards(self):
        jobs = parse_workflow_jobs((ROOT / ".github/workflows/nightly.yml").read_text())
        self.assertEqual(set(jobs), {"x86", "fuzz", "arm"})
        nightly = self.shards_doc["nightly"]

        for arch in ("x86", "arm"):
            m = re.search(r"^\s+group:\s*(\[[^\]]+\])\s*$", jobs[arch], re.M)
            self.assertIsNotNone(m, f"{arch} missing matrix group")
            self.assertEqual(json.loads(m.group(1)), nightly["groups"])
            self.assertIn("fail-fast: false", jobs[arch])
            self.assertIn(f"name: answers-{arch}-${{{{ matrix.group }}}}", jobs[arch])

        m = re.search(r"^\s+batch:\s*(\[[^\]]+\])\s*$", jobs["fuzz"], re.M)
        self.assertIsNotNone(m, "fuzz missing matrix batch")
        self.assertEqual(json.loads(m.group(1)), nightly["fuzz_batches"])
        self.assertIn("needs: [x86]", jobs["fuzz"])
        self.assertIn("if: always() && github.server_url != 'https://github.com'", jobs["fuzz"])
        self.assertIn("fail-fast: false", jobs["fuzz"])
        self.assertIn(f'NIGHTLY_SECONDS: "{nightly["fuzz_seconds"]}"', jobs["fuzz"])
        self.assertIn("name: answers-x86-${{ matrix.batch }}", jobs["fuzz"])

        for name, body in jobs.items():
            job_t = re.search(r"^    timeout-minutes:\s*(\d+)\s*$", body, re.M)
            self.assertIsNotNone(job_t, f"{name} missing job timeout-minutes")
            self.assertEqual(int(job_t.group(1)), 170, f"{name} job timeout must be 170")
            step_ts = [int(m.group(1)) for m in re.finditer(r"^        timeout-minutes:\s*(\d+)\s*$", body, re.M)]
            self.assertEqual(step_ts, [160], f"{name} step timeout must be 160")


class NightlyJudge(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.shards_doc = json.loads((ROOT / "tools/check/shards.json").read_text())

    def make_run(self, mode, overrides=None, drop=(), run_status="success", done=True, sha=SHA):
        overrides = overrides or {}
        nightly = self.shards_doc["nightly"]
        jobs = []
        job_docs = {}

        def add_job(name, status, steps, duration="12m34s"):
            if name in drop:
                return
            if name in overrides:
                status, steps = overrides[name]
            idx = len(jobs)
            jobs.append({"id": idx + 1, "name": name, "status": status, "duration": "" if status == "skipped" else duration})
            if status != "skipped":
                job_docs[idx] = {
                    "index": idx,
                    "name": name,
                    "status": status,
                    "steps": [{"summary": s, "status": st} for s, st in steps],
                }

        for g in nightly["groups"]:
            if mode == "fuzz":
                add_job(f"x86 ({g})", "skipped", [])
            elif mode == "smoke":
                add_job(f"x86 ({g})", "success", [("Prepare", "success"), ("Full x86", "skipped"), ("Evidence", "success")])
            else:
                add_job(f"x86 ({g})", "success", [("Prepare", "success"), ("Full x86", "success"), ("Evidence", "success")])

        for b in nightly["fuzz_batches"]:
            if mode == "smoke":
                add_job(f"fuzz ({b})", "success", [("Prepare", "success"), ("Fuzz binary", "skipped"), ("Long fuzzers", "skipped"), ("Evidence", "success")])
            else:
                add_job(f"fuzz ({b})", "success", [("Prepare", "success"), ("Fuzz binary", "success"), ("Long fuzzers", "success"), ("Evidence", "success")])

        for g in nightly["groups"]:
            if mode == "fuzz":
                add_job(f"arm ({g})", "skipped", [])
            elif mode == "smoke":
                add_job(f"arm ({g})", "success", [("Prepare", "success"), ("Full ARM", "skipped"), ("Evidence", "success")])
            else:
                add_job(f"arm ({g})", "success", [("Prepare", "success"), ("Full ARM", "success"), ("Evidence", "success")])

        view_doc = {
            "state": {
                "run": {
                    "status": run_status,
                    "done": done,
                    "commit": {"link": f"/joshua/zpq/commit/{sha}"},
                    "jobs": jobs,
                }
            }
        }
        return view_doc, job_docs

    def test_full_all_pass(self):
        view, docs = self.make_run("full")
        res = nightly_judge.judge("full", SHA, self.shards_doc, view, docs)
        self.assertTrue(res["ok"])
        self.assertTrue(res["full_ok"])
        self.assertEqual(res["failures"], [])
        self.assertEqual(len(res["jobs"]), 15)
        self.assertTrue(all(j["duration"] == "12m34s" for j in res["jobs"]))

    def test_full_missing_skipped_cancelled_failed_groups(self):
        view, docs = self.make_run("full", drop=("arm (night-cpu)",))
        res = nightly_judge.judge("full", SHA, self.shards_doc, view, docs)
        self.assertFalse(res["ok"])
        self.assertFalse(res["full_ok"])
        self.assertIn("arm (night-cpu): missing", res["failures"])

        view, docs = self.make_run("full", overrides={"x86 (night-deep)": ("skipped", [])})
        res = nightly_judge.judge("full", SHA, self.shards_doc, view, docs)
        self.assertFalse(res["ok"])
        self.assertFalse(res["full_ok"])
        self.assertIn("x86 (night-deep): skipped", res["failures"])

        view, docs = self.make_run("full", overrides={"arm (night-units)": ("cancelled", [])}, run_status="cancelled")
        res = nightly_judge.judge("full", SHA, self.shards_doc, view, docs)
        self.assertFalse(res["ok"])
        self.assertFalse(res["full_ok"])
        self.assertIn("arm (night-units): cancelled", res["failures"])

        view, docs = self.make_run(
            "full",
            overrides={"x86 (night-mixed)": ("failure", [("Prepare", "success"), ("Full x86", "failure"), ("Evidence", "success")])},
            run_status="failure",
        )
        res = nightly_judge.judge("full", SHA, self.shards_doc, view, docs)
        self.assertFalse(res["ok"])
        self.assertFalse(res["full_ok"])
        self.assertIn("x86 (night-mixed): failure (Full x86)", res["failures"])

        # A job reporting success whose required step was skipped must still fail.
        view, docs = self.make_run(
            "full",
            overrides={"arm (night-cases)": ("success", [("Prepare", "success"), ("Full ARM", "skipped"), ("Evidence", "success")])},
        )
        res = nightly_judge.judge("full", SHA, self.shards_doc, view, docs)
        self.assertFalse(res["ok"])
        self.assertFalse(res["full_ok"])
        self.assertIn("arm (night-cases): Full ARM skipped", res["failures"])

    def test_full_fuzz_failure_keeps_full_ok(self):
        view, docs = self.make_run(
            "full",
            overrides={"fuzz (fuzz-2)": ("failure", [("Prepare", "success"), ("Fuzz binary", "success"), ("Long fuzzers", "failure"), ("Evidence", "success")])},
            run_status="failure",
        )
        res = nightly_judge.judge("full", SHA, self.shards_doc, view, docs)
        self.assertFalse(res["ok"])
        self.assertTrue(res["full_ok"])
        self.assertEqual(res["failures"], ["fuzz (fuzz-2): failure (Long fuzzers)"])

    def test_fuzz_mode(self):
        view, docs = self.make_run("fuzz")
        res = nightly_judge.judge("fuzz", SHA, self.shards_doc, view, docs)
        self.assertTrue(res["ok"])
        self.assertFalse(res["full_ok"])
        self.assertEqual(res["failures"], [])
        self.assertEqual(len(res["jobs"]), 3)

        view, docs = self.make_run("fuzz", overrides={"fuzz (fuzz-3)": ("cancelled", [])}, run_status="cancelled")
        res = nightly_judge.judge("fuzz", SHA, self.shards_doc, view, docs)
        self.assertFalse(res["ok"])
        self.assertIn("fuzz (fuzz-3): cancelled", res["failures"])

    def test_smoke_mode(self):
        view, docs = self.make_run("smoke")
        res = nightly_judge.judge("smoke", SHA, self.shards_doc, view, docs)
        self.assertTrue(res["ok"])
        self.assertFalse(res["full_ok"])
        self.assertEqual(res["failures"], [])
        self.assertEqual(len(res["jobs"]), 15)

        view, docs = self.make_run("smoke", overrides={"arm (night-depth)": ("failure", [("Prepare", "success"), ("Evidence", "failure")])}, run_status="failure")
        res = nightly_judge.judge("smoke", SHA, self.shards_doc, view, docs)
        self.assertFalse(res["ok"])
        self.assertIn("arm (night-depth): failure (Evidence)", res["failures"])

    def test_wrong_commit_fails(self):
        view, docs = self.make_run("full", sha="f" * 40)
        res = nightly_judge.judge("full", SHA, self.shards_doc, view, docs)
        self.assertFalse(res["ok"])
        self.assertFalse(res["full_ok"])

    def run_cli(self, mode, sweep, kind, view, docs):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Path(tmp) / "rec"
            rec.mkdir()
            (rec / "view.json").write_text(json.dumps(view))
            for idx, doc in docs.items():
                (rec / f"job-{idx}.json").write_text(json.dumps(doc))
            last_full = Path(tmp) / "last-full"
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = nightly_judge.main([mode, SHA, str(ROOT / "tools/check/shards.json"), str(rec), sweep, kind, str(last_full)])
            return (
                rc,
                buf.getvalue(),
                (rec / "status").read_text().strip(),
                (rec / "timings").read_text() if (rec / "timings").exists() else "",
                last_full.read_text().strip() if last_full.exists() else None,
            )

    def test_cli_prints_timings_and_writes_last_full(self):
        view, docs = self.make_run("full")
        rc, out, status, timings, last_full = self.run_cli("full", "passed", "night", view, docs)
        self.assertEqual(rc, 0)
        self.assertEqual(status, "fleet passed, full")
        self.assertEqual(last_full, SHA)
        self.assertIn("arm (night-units)", out)
        self.assertIn("12m34s", out)
        self.assertEqual(out, timings)

        # Failed ARM group must not write last-full.
        view, docs = self.make_run("full", overrides={"arm (night-cpu)": ("cancelled", [])}, run_status="cancelled")
        rc, _, status, _, last_full = self.run_cli("full", "passed", "night", view, docs)
        self.assertEqual(rc, 1)
        self.assertIsNone(last_full)
        self.assertIn("arm (night-cpu): cancelled", status)

        # Failed fuzz batch still writes last-full when both full tiers and fleet sweep passed, but fails the night.
        view, docs = self.make_run(
            "full",
            overrides={"fuzz (fuzz-1)": ("failure", [("Prepare", "success"), ("Fuzz binary", "success"), ("Long fuzzers", "failure"), ("Evidence", "success")])},
            run_status="failure",
        )
        rc, _, status, _, last_full = self.run_cli("full", "passed", "night", view, docs)
        self.assertEqual(rc, 1)
        self.assertEqual(last_full, SHA)
        self.assertIn("fuzz (fuzz-1): failure (Long fuzzers)", status)

        # Failed fleet sweep must not write last-full.
        view, docs = self.make_run("full")
        rc, _, status, _, last_full = self.run_cli("full", "failed", "night", view, docs)
        self.assertEqual(rc, 1)
        self.assertIsNone(last_full)

        # ARM unavailable fallback runs fuzz mode with sweep != skipped and must fail naming ARM unavailable.
        view, docs = self.make_run("fuzz")
        rc, _, status, _, last_full = self.run_cli("fuzz", "passed", "night", view, docs)
        self.assertEqual(rc, 1)
        self.assertIsNone(last_full)
        self.assertEqual(status, "fleet passed, fuzz failed: ARM unavailable")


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
        self.assertEqual(mixed_files.set_type(["f64", "f32", "i32", "u32"], specs("f64", "f32", "i32", "u32")), "DOUBLE")
        self.assertEqual(mixed_files.set_type(["f64", "i32", "u32"], specs("f64", "i32", "u32")), "DOUBLE")
        self.assertEqual(mixed_files.set_type(["tsms", "tsms"], specs("tsms", "tsms")), "TIMESTAMP")
        self.assertEqual(mixed_files.set_type(["f32", "f32"], specs("f32", "f32")), "FLOAT")
        self.assertEqual(mixed_files.set_type(["dec2", "null"], specs("dec2", "null")), "DECIMAL(9,2)")
        rand18_types = ["f64", "f32", "u32", "u64"]
        rand18_specs = [mixed_files.spec(t, nullable=(j == 3)) for j, t in enumerate(rand18_types)]
        self.assertEqual(mixed_files.set_type(rand18_types, rand18_specs), "refuses")
        self.assertEqual(mixed_files.error_name(rand18_types, rand18_specs), "double")
        self.assertEqual(mixed_files.error_name(["f64", "i32", "u64"], specs("f64", "i32", "u64")), "double")
        self.assertEqual(mixed_files.error_name(["f64", "f32", "i32", "u64"], specs("f64", "f32", "i32", "u64")), "double")
        self.assertEqual(mixed_files.error_name(["f64", "f32", "u64", "str"], specs("f64", "f32", "u64", "str")), "schema")
        order_case = mixed_files.case_for(
            "rand18-order", "files/*.parquet", "SELECT h, k FROM '{path}' ORDER BY k LIMIT 4",
            True, [{"column": "k"}], "refuses", "order", rand18_types, rand18_specs,
        )
        self.assertIn("oracle", order_case)
        self.assertNotIn("refuse", order_case)
        group_case = mixed_files.case_for(
            "rand18-group1", "files/*.parquet", "SELECT h, count(*) AS c FROM '{path}' GROUP BY h",
            True, None, "refuses", "group1", rand18_types, rand18_specs,
        )
        self.assertEqual(group_case["refuse"]["error"], "IntegerNotDouble")


class RegisteredSwitches(unittest.TestCase):
    def test_every_execution_switch_is_registered(self):
        import path_parity
        path_parity.assert_registered()


if __name__ == "__main__":
    unittest.main()
