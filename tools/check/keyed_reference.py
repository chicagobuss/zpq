#!/usr/bin/env python3
"""Reproducible, enforceable comparisons of a candidate zpq against the v0.6.3 release and the reviewed pin.

  keyed_reference.py build   NAME --worktree DIR --prefix DIR
  keyed_reference.py compare --binary CANDIDATE --release BIN --pin BIN --check ZPQ_CHECK --workdir DIR --evidence DIR

`keyed_reference.json` is the immutable record: for each reference its commit, the compiler and flags it builds with,
and the SHA-256 of the binary those produce. `build` makes a reference exactly as recorded, in a git worktree at that
commit, and says whether the binary is the recorded one. `compare` refuses any binary whose hash or self-reported commit
is not the recorded one, prepares its own fixtures, runs every comparison the K0 scripts make against the release and
the pin at -j 1, 2, 16 and 64, and keeps each script's log and a summary of hashes and cell counts in the evidence
directory. It exits non-zero unless every comparison passed and every expected cell ran. The ordered DOUBLE and FLOAT
answers, including the floating lanes of the ten-aggregate census query with its DECIMAL lane removed, are compared
byte for byte against the release; the DECIMAL lane against the pin, whose semantics it changed.

Run builds and comparisons the way every zpq job runs: under the host's build lock for `build`, in a memory-capped scope.
"""
import argparse
import hashlib
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
MANIFEST = HERE / "keyed_reference.json"
JOBS = (1, 2, 16, 64)


def sha256(path):
    with Path(path).open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def manifest():
    return json.loads(MANIFEST.read_text())


def version_of(binary):
    return subprocess.run([str(binary), "--version"], capture_output=True, text=True, check=True).stdout.strip()


def verify(name, binary):
    """The recorded reference, or an AssertionError naming how it differs."""
    record = manifest()["references"][name]
    binary = Path(binary)
    if not binary.is_file():
        raise AssertionError(f"{name}: no binary at {binary}; build it with `keyed_reference.py build {name}`")
    found = version_of(binary)
    if record["commit"][:12] not in found or "dirty" in found:
        raise AssertionError(f"{name}: binary reports {found!r}, recorded commit is {record['commit']}")
    if sha256(binary) != record["sha256"]:
        raise AssertionError(f"{name}: binary hash {sha256(binary)} is not the recorded {record['sha256']}")
    return {"sha256": record["sha256"], "version": found, "commit": record["commit"]}


def zig_path():
    return str(Path(manifest()["zig"]["path"]).expanduser())


def zig_flags(record, prefix):
    return ["build", record["step"], "-j10", "--maxrss", str(record["maxrss"]), *record["flags"], "--prefix", str(prefix)]


def build(args):
    """Build a reference as recorded. The worktree is made at the recorded commit if absent and must be clean there."""
    record = manifest()["references"][args.name]
    zig = manifest()["zig"]
    found = subprocess.run([zig_path(), "version"], capture_output=True, text=True, check=True).stdout.strip()
    if found != zig["version"]:
        raise AssertionError(f"compiler {zig_path()} is {found}, recorded {zig['version']}")
    tree = Path(args.worktree)
    if not tree.exists():
        subprocess.run(["git", "worktree", "add", "--detach", str(tree), record["commit"]], cwd=ROOT, check=True)
    head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=tree, capture_output=True, text=True, check=True)
    if head.stdout.strip() != record["commit"] or subprocess.run(
            ["git", "status", "--porcelain"], cwd=tree, capture_output=True, text=True, check=True).stdout:
        raise AssertionError(f"{tree} is not a clean checkout of {record['commit']}")
    subprocess.run([zig_path(), *zig_flags(record, args.prefix)], cwd=tree, check=True)
    built = sha256(Path(args.prefix) / "bin/zpq")
    print(json.dumps({"reference": args.name, "commit": record["commit"], "sha256": built,
                      "reproduces_record": built == record["sha256"]}), flush=True)
    if built != record["sha256"]:
        raise SystemExit(f"{args.name}: built binary differs from the recorded hash {record['sha256']}")


def count_cells(log, *, require_refs=False):
    """Cells a comparison script logged: its JSON lines that name a case and a worker count."""
    cells = 0
    keyed_fold_cells = 0
    for line in log.read_text().splitlines():
        if line.startswith("{"):
            row = json.loads(line)
            if "case" in row and "jobs" in row:
                cells += 1
                keyed_fold_cells += int(bool(row.get("keyed_fold_participated")))
                if require_refs:
                    if not row.get("keyed_fold_participated"):
                        raise AssertionError(f"{log.name}: cell missing keyed_fold participation: {row}")
                    if row.get("references") != ["pin", "release"]:
                        raise AssertionError(f"{log.name}: cell missing release/pin comparison: {row}")
                    if row.get("non_nan_diffs") != 0:
                        raise AssertionError(f"{log.name}: unexpected non-NaN diff: {row}")
    return cells, keyed_fold_cells


def run_logged(name, argv, evidence, expected, *, require_refs=False):
    """Run one comparison script, keep its JSON-lines log, and require every expected cell in it."""
    log = evidence / f"{name}.log"
    started = time.time()
    with log.open("wb") as out:
        process = subprocess.run([sys.executable, *argv], cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)
    if process.returncode != 0:
        raise AssertionError(f"{name} failed (exit {process.returncode}); see {log}")
    cells, keyed_fold_cells = count_cells(log, require_refs=require_refs) if expected is not None else (None, None)
    if cells != expected:
        raise AssertionError(f"{name}: {cells} cells ran, {expected} expected; see {log}")
    if expected is not None and keyed_fold_cells < 1:
        raise AssertionError(f"{name}: zero keyed_fold participating cells logged; see {log}")
    out = {"log": log.name, "log_sha256": sha256(log), "cells": cells, "seconds": round(time.time() - started, 1)}
    if keyed_fold_cells is not None:
        out["keyed_fold_cells"] = keyed_fold_cells
    return out


def expected_cells():
    float_cases = json.loads((HERE / "cases/float_blocks.json").read_text())["cases"]
    neighbour = [c for c in json.loads((HERE / "cases/neighbours.json").read_text())["cases"]
                 if c["id"].startswith(("neighbours:owner:", "neighbours:parts:"))]
    sys.path.insert(0, str(ROOT))
    from bench.suites import KEYED_CENSUS_QUERIES
    return {"matrix": len(float_cases) * len(JOBS), "neighbours": len(neighbour) * len(JOBS),
            "census": len(KEYED_CENSUS_QUERIES) * len(JOBS)}


def fixtures(workdir):
    """This script's own inputs, regenerated each run: nothing left from an earlier run can join a glob."""
    fx = workdir / "fixtures"
    if fx.exists():
        shutil.rmtree(fx)
    fx.mkdir(parents=True)
    py = sys.executable
    subprocess.run([py, str(HERE / "prepare_float_blocks.py"), *(str(fx / f"fblk-{i}.parquet") for i in range(3)),
                    str(fx / "fsmall.parquet")], check=True)
    subprocess.run([py, str(HERE / "prepare_neighbours.py"), "--control-keys", str(fx / "control-census.parquet")],
                   check=True)
    return fx


def compare(args):
    binaries = {"release": verify("release", args.release), "pin": verify("pin", args.pin)}
    candidate = Path(args.binary)
    binaries["candidate"] = {"sha256": sha256(candidate), "version": version_of(candidate)}
    if len({b["sha256"] for b in binaries.values()}) != 3:
        raise AssertionError("candidate, release and pin must be three different binaries")
    if "dirty" in binaries["candidate"]["version"]:
        raise AssertionError("candidate was built from a dirty tree")
    workdir, evidence = Path(args.workdir).resolve(), Path(args.evidence).resolve()
    evidence.mkdir(parents=True, exist_ok=True)
    expected = expected_cells()
    fx = fixtures(workdir)
    c, r, p = str(candidate.resolve()), str(Path(args.release).resolve()), str(Path(args.pin).resolve())
    results = {
        "matrix": run_logged("matrix", [str(HERE / "keyed_matrix.py"), "--binary", c, "--reference-binary", r,
                                        "--fixtures", str(fx), "--workdir", str(workdir / "matrix")],
                             evidence, expected["matrix"]),
        "neighbours": run_logged("neighbours", [str(HERE / "keyed_neighbours.py"), "--binary", c,
                                                "--reference-binary", r, "--check", str(Path(args.check).resolve()),
                                                "--fixture", str(fx / "control-census.parquet"),
                                                "--workdir", str(workdir / "neighbours")],
                                 evidence, expected["neighbours"]),
        "census": run_logged("census", [str(HERE / "keyed_census.py"), "--binary", c, "--reference-binary", r,
                                        "--pin-binary", p, "--fixture", str(fx / "control-census.parquet"),
                                        "--workdir", str(workdir / "census")],
                             evidence, expected["census"]),
        "k0": run_logged("k0", [str(HERE / "keyed_k0.py"), "--binary", c, "--reference-binary", r,
                                "--pin-binary", p, "--workdir", str(workdir / "k0")],
                         evidence, 16, require_refs=True),
    }
    summary = {"manifest_sha256": sha256(MANIFEST), "zig": manifest()["zig"], "binaries": binaries,
               "expected_cells": expected, "results": results}
    (evidence / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps({"summary_sha256": sha256(evidence / "summary.json"), "results": {
        name: {k: v for k, v in result.items() if k != "seconds"} for name, result in results.items()}}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    b = sub.add_parser("build")
    b.add_argument("name", choices=("release", "pin"))
    b.add_argument("--worktree", type=Path, required=True)
    b.add_argument("--prefix", type=Path, required=True)
    b.set_defaults(run=build)
    c = sub.add_parser("compare")
    for flag in ("binary", "release", "pin", "check", "workdir", "evidence"):
        c.add_argument(f"--{flag}", type=Path, required=True)
    c.set_defaults(run=compare)
    args = parser.parse_args()
    args.run(args)


if __name__ == "__main__":
    main()
