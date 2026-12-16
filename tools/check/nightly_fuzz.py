"""Three hours per fuzzer in parallel. Keep the first failing draw for each cause."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import secrets
import shlex
import shutil
import subprocess
import time

OUT = Path("zig-out/nightly")
BUDGET = 3 * 3600


def causes(name, draw):
    if name != "fuzz_r":
        return set(json.loads((draw / "report.json").read_text())["causes"])
    found = set()
    for line in (draw / "findings.jsonl").read_text().splitlines():
        case = json.loads(line)
        if case["thread_mismatch"]:
            found.add(case["rule"] + "/threads")
        for cell in case["cells"]:
            if cell["sev"] in ("P0", "P1", "P2"):
                found.add("/".join((case["rule"], cell["sev"], cell["cls"])))
    return found


def fuzz(name, deadline):
    out = OUT / name
    out.mkdir(parents=True, exist_ok=True)
    seen = set()
    slowest = 0
    # A draw has until five minutes past the deadline. Start none that would be cut off
    # there, because a draw that times out is a finding.
    while time.monotonic() + max(0, slowest - 300) < deadline:
        start = time.monotonic()
        seed = secrets.randbits(63)
        draw = out / str(seed)
        cmd = [".venv/bin/python", f"tools/check/{name}.py", "--seed", str(seed),
               "--zpq", "zig-out/bin/zpq"]
        if name != "fuzz_r":
            cmd += ["--long", "--duckdb", "/opt/duckdb/duckdb", "--check", "zig-out/bin/zpq-check", "--workdir", str(draw)]
        else:
            cmd += ["--queries", "5000", "--workers", "4", "--oracle", "diff", "--out", str(draw)]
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
        if rc:
            try:
                issues = causes(name, draw)
            except (OSError, ValueError, KeyError):
                pass
            if not issues or rc != 1:
                issues.add(f"harness exit {rc}")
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
        if f"harness exit {rc}" in issues:
            break
    return len(seen)


if __name__ == "__main__":
    if not Path("zig-out/bin/zpq").is_file():
        raise SystemExit("fuzz binary missing")
    end = time.monotonic() + BUDGET
    with ThreadPoolExecutor(max_workers=3) as pool:
        jobs = [pool.submit(fuzz, name, end) for name in ("mixed_files", "typed_values", "fuzz_r")]
        raise SystemExit(int(sum(job.result() for job in jobs) != 0))
