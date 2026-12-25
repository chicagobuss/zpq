"""One-hour batch per fuzzer in parallel (three independent batches make the three-hour night). Keep the first failing draw for each cause.

A draw counts only if it left a report (draw_report.py) with the expected commit, its own seed and at least one
judged query. A suite that can't show one fails the job by name, so a suite that never ran can't pass.
NIGHTLY_SECONDS (default 3600) and NIGHTLY_QUERIES shrink the time and each draw, to try the same command in a minute or two.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import subprocess
import time

OUT = Path("zig-out/nightly")
SUITES = ("mixed_files", "typed_values", "numbered_groups", "fuzz_r")


def command(name, seed, draw):
    cmd = [".venv/bin/python", f"tools/check/{name}.py", "--seed", str(seed), "--zpq", "zig-out/bin/zpq"]
    if name != "fuzz_r":
        cmd += ["--long", "--duckdb", "/opt/duckdb/duckdb", "--check", "zig-out/bin/zpq-check", "--workdir", str(draw)]
    else:
        cmd += ["--workers", "4", "--oracle", "duckdb", "--engine", "spine", "--out", str(draw)]
    if queries := os.environ.get("NIGHTLY_QUERIES"):
        cmd += ["--queries", queries]
    return cmd


def read_report(path, seed, sha):
    """The draw's report, or ValueError with why it doesn't show that this commit was judged."""
    try:
        report = json.loads(path.read_text())
        commit, judged, causes = report["commit"], report["judged"], report["causes"]
    except FileNotFoundError:
        raise ValueError("no report") from None
    except (ValueError, KeyError) as e:
        raise ValueError(f"unreadable report: {e!r}") from None
    # The binary prints 12 digits or all 40, and "-dirty" or "unknown" when it can't name a commit.
    if not re.fullmatch("[0-9a-f]{12,40}", commit) or not sha.startswith(commit):
        raise ValueError(f"the binary is {commit}, not {sha[:12]}")
    if report["seed"] != seed:
        raise ValueError(f"the report is for seed {report['seed']}")
    if judged <= 0:
        raise ValueError("no query was judged")
    return commit, judged, set(causes)


def fuzz(name, deadline, sha):
    out = OUT / name
    out.mkdir(parents=True, exist_ok=True)
    seen = set()
    slowest = draws = total = 0
    commit = broken = None
    # A draw has until five minutes past the deadline. Start none that would be cut off
    # there, because a draw that times out is a finding.
    while not broken and time.monotonic() + max(0, slowest - 300) < deadline:
        start = time.monotonic()
        seed = secrets.randbits(63)
        draw = out / str(seed)
        # Whatever report is there afterwards, this draw wrote it.
        (draw / "report.json").unlink(missing_ok=True)
        cmd = command(name, seed, draw)
        replay = shlex.join(cmd)
        print(f"{name} seed {seed}", flush=True)
        with (out / "commands.txt").open("a") as seeds:
            print(replay, file=seeds)
        limit = max(1, int(deadline - time.monotonic()) + 300)
        log = out / "current.log"
        with log.open("w") as f:
            rc = subprocess.run(["timeout", "-k", "20", str(limit), *cmd],
                                stdout=f, stderr=subprocess.STDOUT).returncode
        slowest = max(slowest, time.monotonic() - start)
        issues = set()
        try:
            commit, judged, issues = read_report(draw / "report.json", seed, sha)
            draws += 1
            total += judged
            if rc not in (0, 1) or bool(rc) != bool(issues):
                broken = f"harness exit {rc} with {len(issues)} causes reported"
        except ValueError as e:
            last = (log.read_text(errors="replace").strip().splitlines() or ["no output"])[-1]
            broken = f"{e} (harness exit {rc}: {last[:200]})"
        if broken:
            issues.add(broken)
        if issues - seen:
            draw.mkdir(exist_ok=True)
            (draw / "replay.txt").write_text(replay + "\n")
            log.rename(draw / "run.log")
            # Mixed files and typed values keep their files, cases and run.log, which
            # prints each failure's SQL. R writes findings.jsonl with the SQL and stores
            # the generated Parquet under fixtures/.
            with (out / "causes.txt").open("a") as summary:
                for cause in sorted(issues - seen):
                    line = f"{name} {cause} seed {seed}"
                    print(line, file=summary)
                    print("FINDING", line, flush=True)
            seen.update(issues)
        elif draw.exists():
            shutil.rmtree(draw)
    if not draws and not broken:
        broken = "no draw was started"
    verdict = f"FAILED: {broken}" if broken else f"{len(seen)} causes found" if seen else "ok"
    line = f"{name}: {draws} draws, {total} queries judged, zpq {commit}, {verdict}"
    with (OUT / "suites.txt").open("a") as f:
        print(line, file=f)
    print(line, flush=True)
    return not broken and not seen


def main(suites=SUITES):
    sha = os.environ.get("EXPECT_SHA") or subprocess.run(
        ["git", "rev-parse", "HEAD"], stdout=subprocess.PIPE, text=True, check=True).stdout.strip()
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "suites.txt").unlink(missing_ok=True)
    deadline = time.monotonic() + float(os.environ.get("NIGHTLY_SECONDS") or 3600)
    with ThreadPoolExecutor(max_workers=len(suites)) as pool:
        good = list(pool.map(lambda name: fuzz(name, deadline, sha), suites))
    return 0 if all(good) else 1


if __name__ == "__main__":
    raise SystemExit(main())
