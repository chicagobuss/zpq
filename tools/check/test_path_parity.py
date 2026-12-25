#!/usr/bin/env python3
"""Automated negative and positive controls for tools/check/path_parity.py.

Verifies that path_parity rejects:
  - Both arms sharing an incorrect error class (e.g. OutOfMemory instead of declared UnexpectedPage)
  - Both arms sharing an incorrect diagnostic (not matching declared refuse.diag)
  - Arms diverging on error class or diagnostic
  - Partial output on error (non-empty JSON, or Parquet bytes beyond the 4-byte PAR1 preamble)
  - Missing, empty, truncated (dropped > 0), mismatched, duplicate, or incomplete event evidence
  - Generic-only evidence (scan_worker counts with empty paths) when route verification is requested
  - Invalid budget-recovery proofs (wrong off error/diag, missing route marks, missing off events)

And verifies that:
  - Valid error_parity_only runs pass strictly as status='parity_only' (never counted as verified)
  - Valid affirmative route proofs (row_run vs row_heap, row_run_fallback vs row_heap) pass
"""
from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import path_parity as pp  # noqa: E402


VALID_EVENTS = {"dropped": 0, "event_names": ["query", "scan_worker", "decode"], "events": [1, 0, 4]}
WORKER_EVENTS = {"dropped": 0, "event_names": ["query", "scan_worker", "decode"], "events": [1, 4, 24]}
DECLARED_DIAG_TMPL = (
    "zpq query: cannot decode input file {work}/f0-rows_auto_evicted.parquet\n"
    "  row group 0, column `v`, page 3:\n"
    "  the page's encoded data is invalid (UnexpectedPage)"
)


class PathParityControlsTest(unittest.TestCase):
    def _run_synthetic(self, knob_entry, make_arm):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            reg_path = td_path / "force_knobs.json"
            reg_path.write_text(json.dumps([knob_entry]))
            out_dir = td_path / "out"

            orig_registry = pp.REGISTRY
            orig_switches = pp.execution_switches
            orig_run = pp.subprocess.run
            try:
                pp.REGISTRY = reg_path
                pp.execution_switches = lambda _root: {knob_entry["name"]}

                def fake_run(cmd, **_kwargs):
                    work = Path(cmd[cmd.index("--work") + 1])
                    work.mkdir(parents=True, exist_ok=True)
                    is_off = "--force" in cmd
                    json_proof, parquet_proof, files = make_arm(work, is_off)
                    (work / "parity-json-proof.json").write_text(json.dumps(json_proof))
                    (work / "parity-proof.json").write_text(
                        json.dumps({"case_id": knob_entry["cases"][0], "fixture": "", "parquet": parquet_proof})
                    )
                    for name, payload in files.items():
                        (work / name).write_bytes(payload)
                    return types.SimpleNamespace(returncode=0)

                pp.subprocess.run = fake_run
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    pp.run(types.SimpleNamespace(check=Path("/unused"), zpq=None, duckdb=Path("/unused"), out=out_dir))
                results = json.loads((out_dir / "results.json").read_text())
                summary = json.loads((out_dir / "summary.json").read_text())
                return results, summary, buf.getvalue()
            finally:
                pp.REGISTRY = orig_registry
                pp.execution_switches = orig_switches
                pp.subprocess.run = orig_run

    def _error_knob(self, case_evidence="error_parity_only"):
        entry = {
            "name": "ZPQ_ROWS_RUN",
            "off": "0",
            "cases": ["rows:parity:auto-error"],
            "case_modes": {"rows:parity:auto-error": "error_parity"},
            "evidence": "rows_run",
        }
        if case_evidence is not None:
            entry["case_evidence"] = {"rows:parity:auto-error": case_evidence}
        return entry

    def test_rejects_common_wrong_error_class(self):
        # Reproduces review finding 1: both arms report OutOfMemory instead of declared UnexpectedPage.
        def make_arm(work, is_off):
            ev = VALID_EVENTS if is_off else WORKER_EVENTS
            p = {**ev, "paths": [], "error": "OutOfMemory", "diag": DECLARED_DIAG_TMPL.format(work=work)}
            return p, p, {}

        with self.assertRaisesRegex(AssertionError, "WRONG ERROR CLASS"):
            self._run_synthetic(self._error_knob(), make_arm)

    def test_rejects_common_wrong_diagnostic(self):
        # Both arms report declared UnexpectedPage but share an unrelated diagnostic.
        def make_arm(_work, is_off):
            ev = VALID_EVENTS if is_off else WORKER_EVENTS
            p = {**ev, "paths": [], "error": "UnexpectedPage", "diag": "same unrelated diagnostic"}
            return p, p, {}

        with self.assertRaisesRegex(AssertionError, "WRONG DIAGNOSTIC"):
            self._run_synthetic(self._error_knob(), make_arm)

    def test_rejects_diverging_diagnostic_matching_substring(self):
        def make_arm(work, is_off):
            ev = VALID_EVENTS if is_off else WORKER_EVENTS
            suffix = "extra-off" if is_off else "extra-default"
            p = {
                **ev,
                "paths": [],
                "error": "UnexpectedPage",
                "diag": DECLARED_DIAG_TMPL.format(work=work) + f" {suffix}",
            }
            return p, p, {}

        with self.assertRaisesRegex(AssertionError, "DIAGNOSTIC DIVERGENCE"):
            self._run_synthetic(self._error_knob(), make_arm)

    def test_rejects_partial_json_and_parquet_output_on_error(self):
        def make_bad_json(work, is_off):
            ev = VALID_EVENTS if is_off else WORKER_EVENTS
            p = {**ev, "paths": [], "error": "UnexpectedPage", "diag": DECLARED_DIAG_TMPL.format(work=work)}
            return p, p, {"parity.json": b'{"id":0}\n'}

        with self.assertRaisesRegex(AssertionError, "PARTIAL OUTPUT ON ERROR"):
            self._run_synthetic(self._error_knob(), make_bad_json)

        def make_bad_parquet(work, is_off):
            ev = VALID_EVENTS if is_off else WORKER_EVENTS
            p = {**ev, "paths": [], "error": "UnexpectedPage", "diag": DECLARED_DIAG_TMPL.format(work=work)}
            return p, p, {"parity.parquet": b"PAR1EXTRA"}

        with self.assertRaisesRegex(AssertionError, "PARTIAL OUTPUT ON ERROR"):
            self._run_synthetic(self._error_knob(), make_bad_parquet)

    def test_rejects_missing_truncated_and_malformed_event_evidence(self):
        # Reproduces review finding 2: missing event evidence on the disabled arm.
        bad_payloads = [
            ("missing_empty", {"dropped": 0, "event_names": [], "events": []}),
            ("missing_keys", {"dropped": 0}),
            ("truncated", {"dropped": 1, "event_names": ["query", "scan_worker"], "events": [1, 0]}),
            ("missing_dropped", {"event_names": ["query", "scan_worker"], "events": [1, 0]}),
            ("mismatched_len", {"dropped": 0, "event_names": ["query", "scan_worker"], "events": [1]}),
            ("duplicate_name", {"dropped": 0, "event_names": ["query", "query"], "events": [1, 1]}),
            ("negative_count", {"dropped": 0, "event_names": ["query", "scan_worker"], "events": [1, -1]}),
            ("bool_count", {"dropped": 0, "event_names": ["query", "scan_worker"], "events": [True, 0]}),
            ("missing_query", {"dropped": 0, "event_names": ["scan_worker"], "events": [0]}),
        ]
        for label, bad_ev in bad_payloads:
            with self.subTest(label=label):
                def make_arm(work, is_off, ev=bad_ev):
                    p = {
                        **(ev if is_off else WORKER_EVENTS),
                        "paths": [],
                        "error": "UnexpectedPage",
                        "diag": DECLARED_DIAG_TMPL.format(work=work),
                    }
                    return p, p, {}

                with self.assertRaises(AssertionError):
                    self._run_synthetic(self._error_knob(), make_arm)

    def test_rejects_generic_scan_worker_as_route_proof(self):
        # Generic scan_worker counts without affirmative route marks must NEVER pass rows_run route verification.
        def make_arm(work, is_off):
            ev = VALID_EVENTS if is_off else WORKER_EVENTS
            p = {**ev, "paths": [], "error": "UnexpectedPage", "diag": DECLARED_DIAG_TMPL.format(work=work)}
            return p, p, {}

        with self.assertRaisesRegex(AssertionError, "affirmative row_run_fallback"):
            self._run_synthetic(self._error_knob(case_evidence=None), make_arm)

        # Even if default has row_run_fallback, disabled arm with empty paths must still fail route verification.
        before = {**WORKER_EVENTS, "paths": ["row_run_fallback"]}
        after_generic = {**VALID_EVENTS, "paths": []}
        with self.assertRaisesRegex(AssertionError, "affirmative serial route mark"):
            pp.check_evidence("rows_run", before, after_generic, case_mode="error_parity")

        # Answer mode must also reject generic-only scan_worker without row_run/row_heap path marks.
        with self.assertRaises(AssertionError):
            pp.check_evidence("rows_run", {**WORKER_EVENTS, "paths": []}, {**VALID_EVENTS, "paths": []}, "answer")

    def test_accepts_valid_error_parity_only_as_distinct_parity_only_status(self):
        # Allows the 4-byte PAR1 writer-init header on Parquet error and reports parity_only (NOT verified).
        expected_evidence = (
            "The error and diagnostic matched. The failing query emitted no route-specific marks; "
            "its execution routes are unverified."
        )

        def make_arm(work, is_off):
            ev = VALID_EVENTS if is_off else WORKER_EVENTS
            p = {**ev, "paths": [], "error": "UnexpectedPage", "diag": DECLARED_DIAG_TMPL.format(work=work)}
            return p, p, {"parity.parquet": b"PAR1"}

        results, summary, stdout = self._run_synthetic(self._error_knob(), make_arm)
        self.assertEqual(results[0]["status"], "parity_only")
        self.assertFalse(results[0]["route_verified"])
        for fmt in ("json", "parquet"):
            fmt_rec = results[0]["formats"][fmt]
            self.assertEqual(fmt_rec["status"], "parity_only")
            self.assertFalse(fmt_rec["route_verified"])
            self.assertEqual(fmt_rec["error_parity"], "pass")
            self.assertEqual(fmt_rec["error"], "UnexpectedPage")
            self.assertEqual(fmt_rec["expected_error"], "UnexpectedPage")
            self.assertEqual(fmt_rec["evidence"], expected_evidence)
            self.assertNotIn("twin", fmt_rec["evidence"].lower())
        self.assertEqual(summary["verified"], 0)
        self.assertEqual(summary["parity_only"], 1)
        self.assertEqual(summary["unverified"], 0)
        self.assertEqual(summary["parity_only_cases"], ["ZPQ_ROWS_RUN:rows:parity:auto-error"])
        self.assertIn("PARITY-ONLY ZPQ_ROWS_RUN rows:parity:auto-error", stdout)
        self.assertNotIn("VERIFIED ZPQ_ROWS_RUN rows:parity:auto-error", stdout)

    def test_accepts_affirmative_route_proofs_and_rejects_bad_budget_recovery(self):
        # Positive answer route proof: row_run vs row_heap.
        msg = pp.check_evidence(
            "rows_run",
            {**WORKER_EVENTS, "paths": ["row_run", "row_run_select"]},
            {**VALID_EVENTS, "paths": ["row_heap"]},
            case_mode="answer",
        )
        self.assertIn("row_run", msg)

        # Positive affirmative error route proof: row_run_fallback vs row_heap.
        msg = pp.check_evidence(
            "rows_run",
            {**WORKER_EVENTS, "paths": ["row_run_fallback"]},
            {**VALID_EVENTS, "paths": ["row_heap"]},
            case_mode="error_parity",
        )
        self.assertIn("row_run_fallback", msg)

        # Budget recovery rejects missing --max-memory diagnostic or missing off-arm event evidence.
        good_default = {**WORKER_EVENTS, "paths": ["row_run", "row_run_full", "row_run_recovered"]}
        good_off = {
            **VALID_EVENTS,
            "paths": [],
            "error": "ExceededMemoryBudget",
            "diag": "zpq query: the query needs more memory than --max-memory allows",
        }
        pp.check_evidence("rows_run", good_default, good_off, case_mode="budget_recovery")

        bad_off_diag = {**good_off, "diag": "unrelated error"}
        with self.assertRaisesRegex(AssertionError, "--max-memory"):
            pp.check_evidence("rows_run", good_default, bad_off_diag, case_mode="budget_recovery")

        bad_off_events = {**good_off, "event_names": [], "events": []}
        with self.assertRaises(AssertionError):
            pp.check_evidence("rows_run", good_default, bad_off_events, case_mode="budget_recovery")


if __name__ == "__main__":
    unittest.main()
