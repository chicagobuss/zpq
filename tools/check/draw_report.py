"""The report each long fuzzer leaves for one draw. nightly_fuzz.py accepts no draw without it."""
import json
import os
import re
import subprocess


def write(work, zpq, seed, judged, causes):
    """`judged` counts the queries whose answer was compared. The commit is what the binary says of itself,
    because a checkout can hold a binary built from an older one."""
    version = subprocess.run([zpq, "--version"], stdout=subprocess.PIPE, text=True, check=True, timeout=60).stdout
    commit = re.search(r"\((\S+)\)", version)
    with open(os.path.join(work, "report.json"), "w") as f:
        json.dump({"commit": commit.group(1) if commit else version.strip(), "seed": seed, "judged": judged,
                   "causes": sorted(causes)}, f)
