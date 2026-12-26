#!/usr/bin/env python3
"""Exercise CLI fixture and case spawning from a different working directory."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


RUNNER = Path(sys.argv.pop(1)).resolve()
ROOT = Path(__file__).resolve().parents[2]


class RunnerPaths(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=os.environ.get("ZPQ_TEST_PARQUET_DIR", ROOT / "zig-out"))
        self.addCleanup(self.tmp.cleanup)
        self.cwd = Path(self.tmp.name)
        (self.cwd / "bin").mkdir()
        fake = self.cwd / "bin/zpq"
        fake.write_text("#!/bin/sh\ncase $0 in /*) ;; *) exit 92 ;; esac\n"
                        "if [ \"$1\" = fixture ]; then printf fixture > \"$2\"; else echo answer; fi\n")
        fake.chmod(0o755)
        (self.cwd / "cases.json").write_text(json.dumps({
            "fixtures": [{"name": "main", "zpq": ["fixture", "{path}"]}],
            "cases": [{"id": "relative", "cli": ["query"], "axes": [{"jobs": 1}, {"jobs": 2}],
                       "same": "spawn path regression"}],
        }))

    def run_checker(self, binary="bin/zpq", env=None, files=("cases.json",), jobs=1):
        cases = [arg for file in files for arg in ("--cases", file)]
        return subprocess.run([str(RUNNER), *cases, "--zpq", binary, "--case-jobs", str(jobs),
                               "--work", "work", "--no-cache", "--duckdb", "missing-duckdb"],
                              cwd=self.cwd, env=env, text=True, capture_output=True, timeout=60)

    def test_relative_binary_from_other_cwd(self):
        result = self.run_checker()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("2/2 checks match", result.stderr)

    def test_missing_binary_names_path(self):
        result = self.run_checker("bin/missing")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(str(self.cwd / "bin/missing"), result.stderr)
        self.assertIn("FileNotFound", result.stderr)

    def test_relative_path_preserves_symlink_parent(self):
        (self.cwd / "real/nested").mkdir(parents=True)
        binary = self.cwd / "real/zpq"
        binary.write_bytes((self.cwd / "bin/zpq").read_bytes())
        binary.chmod(0o755)
        (self.cwd / "link").symlink_to("real/nested")
        result = self.run_checker("link/../zpq")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("2/2 checks match", result.stderr)

    @unittest.skipUnless(sys.platform in ("linux", "darwin"), "requires inherited POSIX work lock")
    def test_sharded_relative_paths_and_log_order(self):
        second = json.loads((self.cwd / "cases.json").read_text())
        second["cases"][0]["id"] = "second"
        (self.cwd / "other.json").write_text(json.dumps(second))
        files = ("other.json", "cases.json")
        serial = self.run_checker(files=files)
        sharded = self.run_checker(files=files, jobs=2)
        self.assertEqual(serial.returncode, 0, serial.stderr)
        self.assertEqual(sharded.returncode, 0, sharded.stderr)
        self.assertEqual(sharded.stderr, serial.stderr)
        self.assertIn("4/4 checks match", sharded.stderr)

    @unittest.skipUnless(sys.platform in ("linux", "darwin"), "requires inherited POSIX work lock")
    def test_sharded_rejects_duplicate_ids_across_files(self):
        (self.cwd / "other.json").write_bytes((self.cwd / "cases.json").read_bytes())
        sharded = self.run_checker(files=("cases.json", "other.json"), jobs=2)
        self.assertNotEqual(sharded.returncode, 0)
        self.assertIn("duplicate case id relative", sharded.stderr)
        self.assertNotIn("checks match", sharded.stderr)

    @unittest.skipUnless(sys.platform in ("linux", "darwin"), "requires inherited POSIX work lock")
    def test_sharded_case_failure_preserves_summary_and_exit_status(self):
        other = json.loads((self.cwd / "cases.json").read_text())
        case = other["cases"][0]
        case["id"] = "unexpected_answer"
        del case["same"]
        case["refuse"] = {"error": "TypeMismatch"}
        (self.cwd / "other.json").write_text(json.dumps(other))

        files = ("cases.json", "other.json")
        serial = self.run_checker(files=files)
        sharded = self.run_checker(files=files, jobs=2)
        self.assertEqual(serial.returncode, 1, serial.stderr)
        self.assertEqual(sharded.returncode, 1, sharded.stderr)
        self.assertEqual(sharded.stderr, serial.stderr)
        self.assertIn("BYTE-PARITY relative:", sharded.stderr)
        self.assertIn("FAIL unexpected_answer", sharded.stderr)
        self.assertIn("check: 2/4 checks match", sharded.stderr)


if __name__ == "__main__":
    unittest.main()
