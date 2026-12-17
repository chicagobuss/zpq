"""Unit tests for tools/release/check_claims.py data schema and drift detection."""

import importlib.util
import json
import sys
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("check_claims.py")
CLAIMS = Path(__file__).with_name("claims.json")


def load_module():
    spec = importlib.util.spec_from_file_location("check_claims_under_test", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class CheckClaimsTests(unittest.TestCase):
    def test_check_drifts_flags_verdict_and_exit_changes(self):
        mod = load_module()
        claims = [
            {"id": "A", "expect": "match", "src": "s"},
            {"id": "B", "expect": "refuse", "exit": 2, "src": "s", "recorded": {"verdict": "OUT OF DATE", "rc": 0}},
        ]
        ok = [
            {"id": "A", "verdict": "RIGHT", "zpq_rc": 0, "src": "s", "detail": "ok"},
            {"id": "B", "verdict": "OUT OF DATE", "zpq_rc": 0, "src": "s", "detail": "still ok"},
        ]
        self.assertEqual(mod.check_drifts(claims, ok), [])

        drifted = [
            {"id": "A", "verdict": "WRONG", "zpq_rc": 2, "src": "s", "detail": "broke"},
            {"id": "B", "verdict": "RIGHT", "zpq_rc": 2, "src": "s", "detail": "fixed"},
        ]
        drifts = mod.check_drifts(claims, drifted)
        self.assertEqual(len(drifts), 2)
        self.assertTrue(any("DRIFT A" in d for d in drifts))
        self.assertTrue(any("DRIFT B" in d for d in drifts))

    def test_claims_json_is_compact_and_runner_stays_small(self):
        data = json.loads(CLAIMS.read_text())
        self.assertEqual(len(data["claims"]), 185)
        self.assertEqual(len({c["id"] for c in data["claims"]}), 185)
        self.assertLessEqual(len(SCRIPT.read_text().splitlines()), 200)


if __name__ == "__main__":
    unittest.main()
