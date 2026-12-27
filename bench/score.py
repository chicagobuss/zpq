"""A lane's score: per case and engine the median of its checked reps, the ship bar, the control, the verdict.

Ship bar (the 0.5.0 release rule): zpq beats DuckDB 2.0 and Polars 2.0 each on a majority of cases, at most 20% of cases
behind the best rival, and none more than 1.5x behind. The denominator is every planned case:

- a zpq failure (error, timeout, incorrect answer) is behind and over 1.5x: a failed cell, never a skipped one;
- a rival's execution failure or timeout counts as zpq beating that rival when zpq succeeded;
- a rival that fails the answer judge is not comparable (excluded from wins, losses, comparable-pair denominators,
  and geomeans, and listed separately as `rival answer incorrect: not timed`);
- missing, incomplete, or unjudged rival arms are never counted as wins;
- a quarantined case is neither a win nor behind, and stays in the denominator.

Verdict: COMPLETE; INCOMPLETE when a planned cell has no final result or more than 2% of cases are quarantined;
UNCERTIFIED when the host gave no PSI, so a stall could not be told from the engine, or for a smoke run. The
control (`zpq_prev`) is reported beside the bar and never changes it.
"""

import json
import math
import statistics
from collections import defaultdict

from bench import stalls, suites

RIVALS = ("duckdb20", "polars")
QUARANTINE_LIMIT = 0.02
RIVAL_WRONG_LABEL = "rival answer incorrect: not timed"
RENDER_REASON_LIMIT = 160


def _bound_cell_failure(entry):
    if "failed" not in entry:
        return entry
    status, sep, reason = entry["failed"].partition(": ")
    bounded = f"{status}{sep}{reason[:RENDER_REASON_LIMIT]}" if sep else entry["failed"][:RENDER_REASON_LIMIT]
    return {**entry, "failed": bounded}


def geomean(xs):
    return math.exp(sum(map(math.log, xs)) / len(xs)) if xs else None


def is_rival_wrong(entry):
    failed = entry.get("failed", "")
    return failed == "wrong" or failed.startswith("wrong:")


def is_rival_runtime_failure(entry):
    return "failed" in entry and not is_rival_wrong(entry)


def failure_reason(entry):
    failed = entry.get("failed", "")
    if failed.startswith("wrong: "):
        return failed[len("wrong: "):]
    if failed.startswith("wrong:"):
        return failed[len("wrong:"):]
    return ""


def cells(records, reps, max_round=2):
    """({case: {engine: {"median_ns"|"failed"}}}, quarantined {case: evidence}, pending [case])."""
    last = stalls.latest_round(records)
    quarantined = stalls.quarantine(records, max_round)
    pending = sorted(c for c in stalls.disturbed_last(records, last) if c not in quarantined)
    by = defaultdict(lambda: defaultdict(list))
    for r in records:
        if r["round"] == last[r["case"]] and r["rep"] >= 1:
            by[r["case"]][r["engine"]].append(r)
    out = {}
    for case, engines in by.items():
        out[case] = {}
        for engine, reps_ in engines.items():
            bad = [r for r in reps_ if r["status"] in ("failed", "wrong", "timeout")
                   or r.get("validation") == "wrong"]
            ok = [r["elapsed_ns"] for r in reps_
                  if r["status"] == "ok" and r.get("validation") in (None, "ok")]
            unchecked = [r for r in reps_
                         if r["status"] == "ok" and r.get("validation") not in (None, "ok", "wrong")]
            if bad:
                wrong = [r for r in bad if r["status"] == "wrong" or r.get("validation") == "wrong"]
                rep0 = wrong[0] if wrong else bad[0]
                status = "wrong" if wrong else rep0["status"]
                why = rep0.get("reason") or rep0.get("check") or ""
                out[case][engine] = {"failed": f"{status}: {why}"}
            elif len(ok) == reps:
                out[case][engine] = {"median_ns": statistics.median(ok), "min_ns": min(ok), "max_ns": max(ok)}
            elif unchecked:
                out[case][engine] = {"unjudged": f"{len(unchecked)}/{reps} reps unjudged"}
            else:
                out[case][engine] = {"incomplete": f"{len(ok)}/{reps} reps checked"}
    return out, quarantined, pending


def ship_bar(table, planned, quarantined, zpq="zpq", rivals=RIVALS):
    n = len(planned)
    beats = {r: 0 for r in rivals}
    comparable = {r: n for r in rivals}
    behind_cases = n
    behind, over, ratios, failed = 0, 0, [], []
    rival_incorrect, rival_unjudged = [], []
    for case in planned:
        if case in quarantined:
            continue
        row = table.get(case, {})
        for r in rivals:
            entry = row.get(r, {})
            if is_rival_wrong(entry):
                comparable[r] -= 1
                rival_incorrect.append({"case": case, "engine": r, "label": RIVAL_WRONG_LABEL,
                                        "reason": failure_reason(entry)})
        z = row.get(zpq, {})
        if "median_ns" not in z:
            failed.append(case)
            behind, over = behind + 1, over + 1
            continue
        times = {}
        for r in rivals:
            entry = row.get(r, {})
            if "median_ns" in entry:
                times[r] = entry["median_ns"]
                beats[r] += z["median_ns"] < entry["median_ns"]
            elif is_rival_runtime_failure(entry):
                beats[r] += 1
            elif not is_rival_wrong(entry):
                status = ("incomplete" if "incomplete" in entry
                          else "unjudged" if "unjudged" in entry else "missing")
                rival_unjudged.append({"case": case, "engine": r, "status": status})
        if times:
            ratio = z["median_ns"] / min(times.values())
            ratios.append((ratio, case))
            behind += ratio > 1.0
            over += ratio > 1.5
        elif all(is_rival_wrong(row.get(r, {})) for r in rivals):
            behind_cases -= 1
    met = (all(beats[r] > comparable[r] / 2 for r in rivals)
           and behind <= 0.2 * behind_cases and over == 0)
    return {"cases": n, "quarantined": len(quarantined), "beats": beats, "comparable": comparable,
            "behind_cases": behind_cases, "behind": behind, "over_1_5x": over, "zpq_failed": failed,
            "rival_incorrect": rival_incorrect, "rival_unjudged": rival_unjudged,
            "geomean": geomean([x for x, _ in ratios]), "met": met, "worst": sorted(ratios, reverse=True)[:25]}


def control(table, zpq="zpq", prev="zpq_prev"):
    xs = [row[zpq]["median_ns"] / row[prev]["median_ns"] for row in table.values()
          if "median_ns" in row.get(zpq, {}) and "median_ns" in row.get(prev, {})]
    return {"engine": prev, "cases": len(xs), "geomean": geomean(xs)} if xs else None


def bounds(table, spec=None):
    """Neighbour benchmark bound: each neighbour's zpq median must stay within the stated factor of its group's
    headline (the check file's `bench` block). A known-red neighbour (`known_red`) is listed by its owner and does not
    fail the bound; one that meets it is listed too, so its entry can go. Null when the run has no neighbours cells."""
    if not any(case.startswith("neighbours/") for case in table):
        return None
    spec = spec or json.loads(suites.NEIGHBOURS.read_text())
    bench, known = spec["bench"], spec.get("known_red", {})
    out = {"factor": bench["factor"], "met": True, "red": [], "known_red": [], "known_red_within": [], "missing": []}
    for c in spec["cases"]:
        _, group, role = c["id"].split(":")
        if role == "headline":
            continue
        factor = bench.get("factors", {}).get(group, bench["factor"])
        head = table.get(f"neighbours/{group}/headline", {}).get("zpq", {})
        cell = table.get(f"neighbours/{group}/{role}", {}).get("zpq", {})
        owner = known.get(c["id"])
        if "median_ns" not in head or "median_ns" not in cell:
            out["missing"].append(c["id"])
            out["met"] = False
            continue
        row = {"case": c["id"], "ratio": cell["median_ns"] / head["median_ns"], "factor": factor}
        within = row["ratio"] <= factor
        if owner:
            out["known_red_within" if within else "known_red"].append({**row, "owner": owner})
        elif not within:
            out["red"].append(row)
            out["met"] = False
    return out


def confirmations(scored):
    """Cases over the rival threshold or with a disjoint loss against the control."""
    flagged = []
    for case, row in scored["cells"].items():
        candidate, prev = row.get("zpq", {}), row.get("zpq_prev", {})
        if "median_ns" not in candidate:
            continue
        rivals = [row[r]["median_ns"] for r in RIVALS if "median_ns" in row.get(r, {})]
        if ((rivals and candidate["median_ns"] > 1.2 * min(rivals)) or
                ("median_ns" in prev and candidate["median_ns"] > 1.05 * prev["median_ns"] and
                 candidate["min_ns"] > prev["max_ns"])):
            flagged.append(case)
    return sorted(flagged)


def score(header, records, planned, max_round=2):
    table, quarantined, pending = cells(records, header["reps"], max_round)
    missing = sorted(c for c in planned if c not in table)
    share = len(quarantined) / max(1, len(planned))
    if missing or pending or share > QUARANTINE_LIMIT:
        verdict = "INCOMPLETE"
    elif not header.get("psi") or header.get("smoke"):
        verdict = "UNCERTIFIED"
    else:
        verdict = "COMPLETE"
    return {"lane": header["lane"], "host": header["host"], "sha": header["sha"], "verdict": verdict,
            "quarantine_share": share, "quarantined": quarantined, "pending_rerun": pending, "missing": missing,
            "psi": header.get("psi"), "ship_bar": ship_bar(table, planned, quarantined), "control": control(table),
            "bounds": bounds(table), "cells": table}


def render(s):
    bar = s["ship_bar"]
    n = bar["cases"]
    lines = [f"{s['host']} {s['lane']} lane at {s['sha'][:12]}: {s['verdict']}"
             + ("" if s["psi"] else " (no PSI: stalls cannot be told from the engine)"),
             f"  cases {n}; quarantined {len(s['quarantined'])} ({100 * s['quarantine_share']:.1f}%, limit "
             f"{100 * QUARANTINE_LIMIT:.0f}%); pending re-run {len(s['pending_rerun'])}; missing {len(s['missing'])}"]
    comparable = bar.get("comparable", {})
    behind_n = bar.get("behind_cases", n)
    for r, k in bar["beats"].items():
        lines.append(f"  zpq beats {r}: {k}/{comparable.get(r, n)}")
    lines.append(f"  behind the best rival {bar['behind']}/{behind_n}; over 1.5x {bar['over_1_5x']}; zpq failed "
                 f"{len(bar['zpq_failed'])}; rival incorrect {len(bar.get('rival_incorrect', ()))}; "
                 f"geomean {bar['geomean'] or float('nan'):.3f}")
    lines.append("  SHIP BAR (majority vs each, <=20% behind, none >1.5x, no zpq failure): "
                 + ("MET" if bar["met"] else "NOT MET"))
    c = s["control"]
    lines.append(f"  control {c['engine']}: {c['cases']} cases, geomean {c['geomean']:.3f}x (not in the bar)" if c
                 else "  control: none")
    b = s.get("bounds")
    if b:
        lines.append(f"  NEIGHBOUR BOUNDS (G3, each within {b['factor']}x of its headline): "
                     + ("MET" if b["met"] else "NOT MET") + f"; known red {len(b['known_red'])}")
        for r in b["red"]:
            lines.append(f"  red {r['case']}: {r['ratio']:.2f}x of its headline, bound {r['factor']}x")
        for r in b["known_red_within"]:
            lines.append(f"  known red {r['case']} ({r['owner']}) is within its bound now: {r['ratio']:.2f}x")
        for case in b["missing"]:
            lines.append(f"  bound unmeasured {case}")
    for case in bar["zpq_failed"]:
        entry = _bound_cell_failure(s["cells"].get(case, {}).get("zpq", {"failed": "no result"}))
        lines.append(f"  zpq failed {case}: {entry}")
    for item in bar.get("rival_incorrect", ()):
        reason = (item.get("reason") or "")[:RENDER_REASON_LIMIT]
        why = f" ({reason})" if reason else ""
        lines.append(f"  {item['case']} {item['engine']}: {item['label']}{why}")
    for item in bar.get("rival_unjudged", ()):
        lines.append(f"  {item['case']} {item['engine']}: {item['status']} (not timed)")
    for case, why in sorted(s["quarantined"].items()):
        lines.append(f"  quarantined {case}: " + "; ".join(f"{e} rep {rep}: {w}" for e, rep, w in why[:4]))
    lines.append("  worst ratios: " + ", ".join(f"{case} {x:.2f}x" for x, case in bar["worst"][:10]))
    return "\n".join(lines) + "\n"
