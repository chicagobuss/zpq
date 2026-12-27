"""Append one line under a Tracker lease. Retry any unsent lines on the next night."""
import json
from pathlib import Path
import sys
from urllib.request import Request, urlopen


def append(url, actor, line):
    def request(method, path="", data=None, **headers):
        req = Request(url + "/docs/zpq/NIGHTLY.md" + path, data, {"X-Actor": actor, **headers}, method=method)
        with urlopen(req, timeout=15) as response:
            return response.read().decode()

    lease = json.loads(request("POST", "/lock", b'{"reason":"Nightly result"}',
                               **{"Content-Type": "application/json"}))["lock"]
    headers = {"X-Lease-Token": lease["lease_token"]}
    try:
        version = json.loads(request("GET"))["document"]["version"]
        page = request("GET", "/raw")
        if line not in page.splitlines():
            request("PUT", data=(page.rstrip() + "\n" + line + "\n").encode(),
                    **headers, **{"If-Match": str(version), "Content-Type": "text/markdown"})
    finally:
        request("DELETE", "/lock", **headers)


def read(directory, name):
    path = directory / name
    return path.read_text().strip() if path.exists() else ""


if __name__ == "__main__":
    directory, rc, url, actor = sys.argv[1:]
    d = Path(directory)
    result = "PASS" if rc == "0" else "FAIL"
    details = read(d, "status")
    if details.startswith("did not run"):
        result = "SKIP"
    line = " ".join(["-", d.name[:10], result, read(d, "sha")[:12], read(d, "run"), details])
    (d / "pending").write_text(line)
    for path in sorted(d.parent.glob("*/pending")):
        append(url, actor, path.read_text())
        path.rename(path.with_name("posted"))
