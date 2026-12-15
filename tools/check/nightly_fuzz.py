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
    if name == "mixed_files":
        report = json.loads((draw / "report.json").read_text())
        return set(report["causes"]) | {"missing route " + route for route in report.get("missing", [])}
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
    while time.monotonic() < deadline:
        seed = secrets.randbits(63)
        draw = out / str(seed)
        cmd = [".venv/bin/python", f"tools/check/{name}.py", "--seed", str(seed),
               "--zpq", "zig-out/bin/zpq"]
        if name == "mixed_files":
            cmd += ["--long", "--duckdb", "/opt/duckdb/duckdb", "--workdir", str(draw)]
        else:
            cmd += ["--queries", "5000", "--workers", "4", "--oracle", "duckdb", "--out", str(draw)]
        replay = shlex.join(cmd)
        print(f"{name} seed {seed}", flush=True)
        with (out / "commands.txt").open("a") as seeds:
            print(replay, file=seeds)
        # Let the last draw finish, with a five-minute upper bound on overrun.
        limit = max(1, int(deadline - time.monotonic()) + 300)
        log = out / "current.log"
        with log.open("w") as f:
            rc = subprocess.run(["timeout", "-k", "20", str(limit), *cmd],
                                stdout=f, stderr=subprocess.STDOUT).returncode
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
            # Mixed files writes repros containing SQL. R writes findings.jsonl
            # with the SQL and stores the generated Parquet under fixtures/.
            with (out / "causes.txt").open("a") as summary:
                for cause in sorted(issues - seen):
                    line = f"{name} {cause} seed {seed}"
                    print(line, file=summary)
                    print("FINDING", line, flush=True)
            seen.update(issues)
        elif draw.exists():
            shutil.rmtree(draw)
        if rc not in (0, 1) or (rc and not issues - {f"harness exit {rc}"}):
            break
    return len(seen)


if __name__ == "__main__":
    if not Path("zig-out/bin/zpq").is_file():
        raise SystemExit("fuzz binary missing")
    end = time.monotonic() + BUDGET
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(fuzz, name, end) for name in ("mixed_files", "fuzz_r")]
        raise SystemExit(int(sum(job.result() for job in jobs) != 0))
