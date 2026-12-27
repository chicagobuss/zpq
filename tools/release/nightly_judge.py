#!/usr/bin/env python3
"""Judge a split nightly Forgejo run from view.json and per-job step logs.

Every expected full-tier group and fuzz batch must exist once, finish with
status "success", and show every required step succeeded. Missing, skipped,
cancelled, or failed jobs fail the run and name the group or batch.
"""
import json
from pathlib import Path
import sys


def expected_jobs(mode, shards_doc):
    nightly = shards_doc["nightly"]
    groups = nightly["groups"]
    batches = nightly["fuzz_batches"]
    if mode == "full":
        return (
            [(f"x86 ({g})", ("Prepare", "Full x86", "Evidence"), "full") for g in groups]
            + [(f"arm ({g})", ("Prepare", "Full ARM", "Evidence"), "full") for g in groups]
            + [(f"fuzz ({b})", ("Prepare", "Fuzz binary", "Long fuzzers", "Evidence"), "fuzz") for b in batches]
        )
    if mode == "fuzz":
        return [(f"fuzz ({b})", ("Prepare", "Fuzz binary", "Long fuzzers", "Evidence"), "fuzz") for b in batches]
    if mode == "smoke":
        return (
            [(f"x86 ({g})", ("Prepare", "Evidence"), "smoke") for g in groups]
            + [(f"arm ({g})", ("Prepare", "Evidence"), "smoke") for g in groups]
            + [(f"fuzz ({b})", ("Prepare", "Evidence"), "smoke") for b in batches]
        )
    raise ValueError(f"unknown mode: {mode}")


def judge(mode, sha, shards_doc, view_doc, job_docs):
    run = view_doc["state"]["run"]
    commit_link = run.get("commit", {}).get("link", "")
    if not commit_link.endswith(sha):
        return {"ok": False, "full_ok": False, "failures": [f"commit mismatch ({commit_link})"], "jobs": []}

    jobs = run.get("jobs", [])
    by_name = {}
    for idx, job in enumerate(jobs):
        by_name.setdefault(job["name"], []).append((idx, job))

    expected = expected_jobs(mode, shards_doc)
    expected_names = {name for name, _, _ in expected}
    failures = []
    timings = []
    full_ok = mode == "full"

    for name, req_steps, role in expected:
        matches = by_name.get(name, [])
        job_fail = None
        if not matches:
            job_fail = f"{name}: missing"
            timings.append({"name": name, "status": "missing", "duration": "-"})
        elif len(matches) > 1:
            job_fail = f"{name}: duplicate ({len(matches)})"
            timings.append({"name": name, "status": "duplicate", "duration": "-"})
        else:
            idx, job = matches[0]
            status = job.get("status", "unknown")
            duration = job.get("duration") or "-"
            timings.append({"name": name, "status": status, "duration": duration})
            doc = job_docs.get(idx)
            steps = doc.get("steps", []) if doc else []
            if status != "success":
                bad_steps = [s["summary"] for s in steps if s.get("status") not in ("success", "skipped")]
                detail = f" ({', '.join(bad_steps)})" if bad_steps else ""
                job_fail = f"{name}: {status}{detail}"
            elif doc is None:
                job_fail = f"{name}: missing step log"
            else:
                step_problems = []
                for req in req_steps:
                    found = [s for s in steps if s.get("summary") == req]
                    if not found:
                        step_problems.append(f"{req} missing")
                    else:
                        bad = [s.get("status", "unknown") for s in found if s.get("status") != "success"]
                        if bad:
                            step_problems.append(f"{req} {bad[0]}")
                if step_problems:
                    job_fail = f"{name}: {', '.join(step_problems)}"
        if job_fail:
            failures.append(job_fail)
            if role == "full":
                full_ok = False

    for job in jobs:
        name = job["name"]
        status = job.get("status", "unknown")
        if name not in expected_names and status not in ("success", "skipped"):
            failures.append(f"{name}: {status}")
            timings.append({"name": name, "status": status, "duration": job.get("duration") or "-"})

    if not failures:
        if not run.get("done"):
            failures.append("run not done")
        elif run.get("status") != "success":
            failures.append(f"run status {run.get('status')}")

    ok = not failures
    if not run.get("done"):
        full_ok = False
    return {"ok": ok, "full_ok": full_ok, "failures": failures, "jobs": timings}


def format_timings(timings):
    if not timings:
        return ""
    width = max(len(row["name"]) for row in timings)
    return "\n".join(f"{row['name']:<{width}}  {row['status']:<9}  {row['duration']:>8}" for row in timings)


def main(argv):
    mode, sha, shards_path, record_dir, sweep, kind, last_full_path = argv
    shards_doc = json.loads(Path(shards_path).read_text())
    record = Path(record_dir)
    view_doc = json.loads((record / "view.json").read_text())
    job_docs = {}
    for path in sorted(record.glob("job-*.json")):
        doc = json.loads(path.read_text())
        job_docs[int(doc["index"])] = doc

    result = judge(mode, sha, shards_doc, view_doc, job_docs)
    table = format_timings(result["jobs"])
    if table:
        (record / "timings").write_text(table + "\n")
        print(table)

    if mode == "full" and kind == "night" and result["full_ok"] and sweep != "failed":
        Path(last_full_path).write_text(sha + "\n")

    failures = list(result["failures"])
    arm_unavailable = mode == "fuzz" and sweep != "skipped"
    if arm_unavailable:
        failures.insert(0, "ARM unavailable")

    status = f"fleet {sweep}, {mode}"
    if failures:
        status += f" failed: {'; '.join(failures)}"
    (record / "status").write_text(status + "\n")

    passed = result["ok"] and sweep != "failed" and not arm_unavailable
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
