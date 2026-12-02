"""Find an actual ordered-parts budget refusal and verify its one-table replay."""
import argparse
import json
import subprocess
from collections import Counter
from pathlib import Path

from keyed_k0 import summary_of


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    args = parser.parse_args()
    args.workdir.mkdir(parents=True, exist_ok=True)
    sql = f"SELECT k, sum(u) AS su, avg(u) AS au, count(*) AS n FROM '{args.fixture.resolve()}' GROUP BY k"
    base = [str(args.binary.resolve()), "query", "--query", sql, "-j", "16", "--summary=json"]
    reference = subprocess.run(base + ["--max-memory", "512M"], capture_output=True, check=True)
    if not reference.stdout or "ordered_parts" not in summary_of(reference.stderr)["paths"]:
        raise AssertionError("generous control did not take ordered parts")
    for mb in (64, 72, 80, 88, 96, 104, 112, 120, 128, 144, 160, 192, 224, 256):
        trace = args.workdir / "retry.json"
        result = subprocess.run(base + ["--max-memory", f"{mb}M", "--profile", str(trace)], capture_output=True)
        if result.returncode:
            if result.stdout:
                raise AssertionError("refusal emitted a partial answer")
            errors = [json.loads(line) for line in result.stderr.splitlines() if line.startswith(b"{")]
            errors = [error for error in errors if error.get("type") == "error"]
            if len(errors) != 1 or errors[0].get("code") != "ExceededMemoryBudget":
                raise AssertionError(f"budget {mb}M produced an unexpected error: {errors}")
            print(json.dumps({"budget_mib": mb, "exit": result.returncode, "error": errors[0]["code"]}), flush=True)
            continue
        if result.stdout != reference.stdout:
            raise AssertionError(f"budget {mb}M changed or duplicated the answer")
        paths = summary_of(result.stderr)["paths"]
        profile = json.loads(trace.read_text())
        if profile["zpq"]["dropped_events"] or profile["zpq"]["omitted_events"]:
            raise AssertionError("retry trace dropped events")
        seen = Counter((event["args"]["file"], event["args"]["rg"]) for event in profile["traceEvents"]
                       if event.get("name") == "row_group")
        repeated = sum(count - 1 for count in seen.values() if count > 1)
        print(json.dumps({"budget_mib": mb, "paths": paths, "repeated_row_groups": repeated}), flush=True)
        if repeated and "ordered_parts" not in paths:
            print(json.dumps({"one_part_replay": True, "budget_mib": mb, "repeated_row_groups": repeated}))
            return
    raise AssertionError("no successful observed one-part replay at the tested budgets")


if __name__ == "__main__":
    main()
