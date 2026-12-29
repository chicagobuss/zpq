#!/usr/bin/env python3
"""Build and stage immutable, deterministic CLI release archives; never upload or publish."""
import argparse
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import tarfile
import tempfile
import time
import zlib
import zipfile

ROOT = Path(__file__).resolve().parents[1]
TARGETS = ("x86_64-linux-musl", "aarch64-linux-musl", "aarch64-macos", "x86_64-macos", "x86_64-windows-gnu")
# Everything but the binary, by archive path. The guides are the ones help and the man page name.
SHARED_FILES = {"LICENSE": ROOT / "LICENSE",
                "THIRD_PARTY_NOTICES.md": ROOT / "THIRD_PARTY_NOTICES.md",
                "share/man/man1/zpq.1": ROOT / "packaging/man/zpq.1",
                "share/bash-completion/completions/zpq": ROOT / "packaging/completions/zpq.bash",
                "share/zsh/site-functions/_zpq": ROOT / "packaging/completions/_zpq",
                "share/fish/vendor_completions.d/zpq.fish": ROOT / "packaging/completions/zpq.fish",
                "share/zpq/tiny.parquet": ROOT / "packaging/fixtures/tiny.parquet",
                **{"share/doc/zpq/" + n: ROOT / "docs" / n
                   for n in ("getting-started.md", "capabilities.md", "cli-output-contract.md",
                             "statistics-trust.md", "local_io.md", "output-format.md", "csv.md",
                             "binary-output.md", "writer-statistics.md", "decode-errors.md",
                             "hardware-execution.md", "execution_knobs.md")}}
WINDOWS_FILES = {"share/doc/zpq/windows.md": ROOT / "docs/windows.md"}
# Each target's archives as (name suffix, -Dcpu). Linux and Windows x86_64 ship x86-64-v3 (AVX2), which the binary
# checks at startup, and a baseline "-compat" archive for older CPUs; .deb and .rpm come from the unsuffixed archive.
VARIANTS = {
    "x86_64-linux-musl": (("", "x86_64_v3"), ("-compat", "baseline")),
    "x86_64-windows-gnu": (("", "x86_64_v3"), ("-compat", "baseline")),
}
PACKAGE_ARCHES = {"x86_64-linux-musl": ("amd64", "x86_64"), "aarch64-linux-musl": ("arm64", "aarch64")}
# The oldest macOS each Mac archive runs on; without one Zig 0.17 targets its default, macOS 15.0. Its libc builds
# for 11.0 on Apple Silicon and 10.7 on Intel (lib/std/zig/target.zig, available_libcs), but std.Io.Threaded binds
# preadv and pwritev, which macOS has had only since 11.0: an Intel binary marked older would not load there.
MACOS_MINIMUM = {"aarch64-macos": "11.0", "x86_64-macos": "11.0"}


def zig_target(target):
    """The -Dtarget a release target builds with: a Mac one carries its minimum macOS."""
    return target + "." + MACOS_MINIMUM[target] if target in MACOS_MINIMUM else target


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def macho_weak_flags(path):
    """The weak-symbol flags set in a 64-bit Mach-O's header (mach_header_64.flags). Either one has dyld bind weak
    definitions across every loaded image on each launch; zpq exports none (vendor/boring_tls/build.zig)."""
    with path.open("rb") as f:
        magic, *_, flags = struct.unpack("<7I", f.read(28))
    if magic != 0xFEEDFACF:
        raise SystemExit(f"{path} is not a 64-bit Mach-O")
    return [name for bit, name in ((0x8000, "WEAK_DEFINES"), (0x10000, "BINDS_TO_WEAK")) if flags & bit]


def dangling_references(files):
    """References in the shipped man page and guides to docs the package lacks: `docs/x.md` (help's spelling, which
    the archive keeps under share/doc/zpq/), non-web Markdown links (anything other than http/https/mailto or a
    same-page anchor), and the README, which is not shipped."""
    shipped = {Path(n).name for n in files if n.startswith("share/doc/zpq/")}
    missing = []
    for name, path in sorted(files.items()):
        if not name.endswith((".md", ".1")):
            continue
        text = path.read_text().replace("\\-", "-")
        doc_refs = re.findall(r"docs/([\w.-]+)", text)
        md_refs = [target.split("#", 1)[0]
                   for target in re.findall(r"\]\(([^)\s]+)\)", text)
                   if not target.startswith(("http://", "https://", "mailto:", "#"))]
        for ref in doc_refs + md_refs:
            if ref.rstrip(".") not in shipped:
                missing.append(f"{name}: {ref}")
        if re.search(r"\]\([^)]*README", text):
            missing.append(f"{name}: README")
    return missing


def nfpm_docs(config_path):
    """Return {'deb': set, 'rpm': set} of doc filenames installed from share/doc/zpq/ by packaging/nfpm.yaml."""
    by_pkg = {"deb": set(), "rpm": set()}
    entries = []
    current = None
    in_contents = False
    for raw in config_path.read_text().splitlines():
        line = raw.split("#", 1)[0].rstrip()
        if not line.strip():
            continue
        if not line.startswith(" "):
            in_contents = line.strip() == "contents:"
            continue
        if not in_contents:
            continue
        stripped = line.lstrip()
        if stripped.startswith("- "):
            current = {}
            entries.append(current)
            stripped = stripped[2:].lstrip()
        if current is not None and ":" in stripped:
            k, v = stripped.split(":", 1)
            current[k.strip()] = v.strip().strip("'\"")
    for entry in entries:
        src = entry.get("src", "")
        if not src.startswith("share/doc/zpq/"):
            continue
        name = src.removeprefix("share/doc/zpq/")
        pkg = entry.get("packager")
        if pkg in by_pkg:
            by_pkg[pkg].add(name)
        elif not pkg:
            by_pkg["deb"].add(name)
            by_pkg["rpm"].add(name)
    return by_pkg


def check_package_docs(files, nfpm_path=ROOT / "packaging/nfpm.yaml"):
    """Verify every archive/package doc exists, deb/rpm match the archive doc set, and no installed link is dead."""
    windows_files = {**files, **WINDOWS_FILES}
    missing_files = [f"{name} -> {path}" for name, path in sorted(windows_files.items()) if not path.is_file()]
    if missing_files:
        raise SystemExit("shipped files missing from tree:\n  " + "\n  ".join(missing_files))
    if missing := dangling_references(files) + [m for m in dangling_references(windows_files) if m.startswith("share/doc/zpq/windows.md:")]:
        raise SystemExit("shipped docs reference files the archive lacks:\n  " + "\n  ".join(missing))
    if not re.search(r"^## .*\bunreleased\b", (ROOT / "CHANGELOG.md").read_text(), re.M):
        doc_pages = {**windows_files, "README.md": ROOT / "README.md", "docs/building.md": ROOT / "docs/building.md", "CHANGELOG.md": ROOT / "CHANGELOG.md"}
        if tbd := [n for n, p in sorted(doc_pages.items()) if n.endswith((".md", ".1")) and re.search(r"\bTBD\b", p.read_text())]:
            raise SystemExit("docs still contain TBD:\n  " + "\n  ".join(tbd))
    archive_docs = {n.removeprefix("share/doc/zpq/") for n in files if n.startswith("share/doc/zpq/")}
    by_pkg = nfpm_docs(nfpm_path)
    errors = []
    for pkg, pkg_docs in sorted(by_pkg.items()):
        for name in sorted(archive_docs - pkg_docs):
            errors.append(f"{pkg} ({nfpm_path.name}): missing {name}")
        for name in sorted(pkg_docs - archive_docs):
            errors.append(f"{pkg} ({nfpm_path.name}): installs {name}, which is not in SHARED_FILES")
        pkg_files = {k: v for k, v in files.items()
                     if not k.startswith("share/doc/zpq/") or k.removeprefix("share/doc/zpq/") in pkg_docs}
        for ref in dangling_references(pkg_files):
            errors.append(f"{pkg}: {ref}")
    if errors:
        raise SystemExit("package docs check failed:\n  " + "\n  ".join(errors))


def release_notes(tag):
    """The release's body: the CHANGELOG section for the tag's version (v0.5.0-rc3 uses the 0.5.0 section)."""
    version = tag.removeprefix("v").split("-")[0]
    m = re.search(r"^## " + re.escape(version) + r"\b.*?\n(.*?)(?=^## )", (ROOT / "CHANGELOG.md").read_text(), re.S | re.M)
    if not m or not m[1].strip():
        raise SystemExit(f"CHANGELOG.md has no section for {version}, or it is empty")
    if re.search(r"\bTBD\b", m[1]):
        raise SystemExit(f"CHANGELOG.md section for {version} still contains TBD")
    return m[1].strip() + "\n"


def man_gzip(page):
    """gzip -9n of the man page. Deflate output differs between zlib builds (zlib-ng does), so pin the bytes."""
    deflate = zlib.compressobj(9, zlib.DEFLATED, -zlib.MAX_WBITS, zlib.DEF_MEM_LEVEL, 0)
    body = b"\x1f\x8b\x08\x00" + bytes(4) + b"\x02\xff" + deflate.compress(page) + deflate.flush()
    body += struct.pack("<II", zlib.crc32(page), len(page) & 0xFFFFFFFF)
    lines = [f"{hashlib.sha256(page).hexdigest()}  zpq.1", f"{hashlib.sha256(body).hexdigest()}  zpq.1.gz"]
    pinned = (ROOT / "packaging/man/zpq.1.gz.sha256").read_text().splitlines()
    if lines[0] != pinned[0]:
        raise SystemExit("packaging/man/zpq.1 changed; with a stock-zlib python3, pin its gzip in "
                         "packaging/man/zpq.1.gz.sha256:\n" + "\n".join(lines))
    if lines[1] != pinned[1]:
        raise SystemExit(f"zlib {zlib.ZLIB_RUNTIME_VERSION} gzips the man page differently from "
                         "packaging/man/zpq.1.gz.sha256; run with a python3 linked against stock zlib")
    return body


def write_packages(out, target, content, version, epoch):
    """Write the .deb and .rpm for one Linux target from the tarball's own bytes, with packaging/nfpm.yaml."""
    deb_arch, rpm_arch = PACKAGE_ARCHES[target]
    package_version = version.replace("-", "~", 1)
    names = {"deb": f"zpq_{package_version}_{deb_arch}.deb", "rpm": f"zpq-{package_version}-1.{rpm_arch}.rpm"}
    with tempfile.TemporaryDirectory() as stage:
        stage = Path(stage)
        for filename, body in content.items():
            (stage / filename).parent.mkdir(parents=True, exist_ok=True)
            (stage / filename).write_bytes(body)
        (stage / "share/man/man1/zpq.1.gz").write_bytes(man_gzip(content["share/man/man1/zpq.1"]))
        env = {**os.environ, "ZPQ_VERSION": version, "ZPQ_ARCH": deb_arch, "SOURCE_DATE_EPOCH": str(epoch)}
        for packager, name in names.items():
            subprocess.run(["nfpm", "pkg", "--config", str(ROOT / "packaging/nfpm.yaml"), "--packager", packager,
                            "--target", str(out / name)], cwd=stage, env=env, check=True, timeout=120)
            (out / (name + ".sha256")).write_text(sha(out / name) + "  " + name + "\n")
            print(target, name, sha(out / name), flush=True)


def positive_seconds(value):
    try:
        seconds = int(value)
        if seconds <= 0:
            raise ValueError
        return seconds
    except ValueError:
        raise argparse.ArgumentTypeError("timeout must be a positive number of seconds")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default="zig-out/release")
    parser.add_argument("--targets", default=",".join(TARGETS[:3]))
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--build-timeout", type=positive_seconds, default=os.environ.get("ZPQ_RELEASE_BUILD_TIMEOUT", "3600"),
                        help="seconds per build (default: 3600; or ZPQ_RELEASE_BUILD_TIMEOUT)")
    parser.add_argument("--check-docs", action="store_true",
                        help="only check what a release needs of the tree: the archive's doc references, and the "
                        "CHANGELOG section for build.zig.zon's version")
    parser.add_argument("--release-notes", metavar="TAG", help="only print the release body for TAG (its CHANGELOG section)")
    parser.add_argument("--tag", help="release tag, v<version> or v<version>-<prerelease>; a prerelease suffix is "
                        "built into the binary's and the manifest's version (e.g. v0.5.0-rc2)")
    parser.add_argument("--packages", action="store_true", help="also write .deb and .rpm for Linux targets (nfpm)")
    parser.add_argument("--zig-target", metavar="TARGET", help="only print the -Dtarget TARGET builds with")
    args = parser.parse_args()
    if args.zig_target:
        if args.zig_target not in TARGETS:
            raise SystemExit("unsupported release target: " + args.zig_target)
        print(zig_target(args.zig_target))
        return
    if args.release_notes:
        print(release_notes(args.release_notes), end="")
        return
    check_package_docs(SHARED_FILES)
    if args.check_docs:
        release_notes("v" + re.search(r'\.version = "([^"]+)"', (ROOT / "build.zig.zon").read_text())[1])
        return
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    subprocess.run(["python3", "tools/verify_tls.py"], cwd=ROOT, check=True, timeout=30)
    subprocess.run(["python3", "tools/generate_cli_docs.py", "--check"], cwd=ROOT, check=True, timeout=30)
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True, timeout=10).strip()
    status = subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT, timeout=10)
    dirty = bool(status)
    if dirty:
        raise SystemExit("release staging requires a clean tracked tree; commit first")
    epoch = int(subprocess.check_output(["git", "show", "-s", "--format=%ct", "HEAD"], cwd=ROOT, timeout=10))
    base_version = re.search(r'\.version = "([^"]+)"', (ROOT / "build.zig.zon").read_text())[1]
    version, prerelease = base_version, None
    if args.tag:
        tag = re.fullmatch("v" + re.escape(base_version) + r"(?:-([0-9A-Za-z.-]+))?", args.tag)
        if not tag:
            raise SystemExit(f"tag {args.tag} does not name build.zig.zon's version {base_version}")
        version, prerelease = args.tag[1:], tag[1]
    manifest = {"version": version, "revision": revision, "zig": subprocess.check_output(
        ["zig", "version"], text=True, timeout=300).strip(),
        "tls_manifest_sha256": sha(ROOT / "vendor/boring_tls/prebuilt.sha256"),
        "artifacts": {}}
    builds = []
    for target in args.targets.split(","):
        if target not in TARGETS:
            raise SystemExit("unsupported release target: " + target)
        builds += [(target, suffix, cpu) for suffix, cpu in VARIANTS.get(target, (("", "baseline"),))]
    for target, suffix, cpu in builds:
        prefix = out / (target + suffix)
        if not args.skip_build:
            started = time.monotonic()
            try:
                subprocess.run(["zig", "build", "cli", "-j8", "-Doptimize=ReleaseFast", "-Dtarget=" + zig_target(target),
                                "-Dcpu=" + cpu, "-Dstrip=true", "-Drevision=" + revision, "--prefix", str(prefix)]
                               + (["-Dprerelease=" + prerelease] if prerelease else []),
                               cwd=ROOT, check=True, timeout=args.build_timeout)
            finally:
                print(f"{target + suffix} build elapsed: {time.monotonic() - started:.1f}s", flush=True)
        windows = target == "x86_64-windows-gnu"
        binary = prefix / ("bin/zpq.exe" if windows else "bin/zpq")
        content = binary.read_bytes()
        if revision.encode() not in content:
            raise SystemExit("binary lacks its manifest revision; refusing to package stale output")
        # What `zpq fanout` compares with a Lambda function that its user built from the same commit.
        if f"{version}+{revision[:12]}".encode() not in content or f"{version}+{revision}".encode() in content:
            raise SystemExit("binary would refuse a Lambda function built from its own commit (tools/build_revision.zig)")
        if target == "x86_64-linux-musl":
            version_output = subprocess.check_output([str(binary), "--version"], text=True, timeout=10)
            if version_output != f"zpq {version} ({revision})\n":
                raise SystemExit(f"binary --version {version_output.strip()!r} differs from manifest {version}")
        if target in MACOS_MINIMUM and (weak := macho_weak_flags(binary)):
            raise SystemExit(f"{target} binary's Mach-O header has {' and '.join(weak)}")
        files = {("bin/zpq.exe" if windows else "bin/zpq"): binary, **SHARED_FILES}
        if windows:
            files.update(WINDOWS_FILES)
        # No version or revision in the name, so .../releases/latest/download/<name> works for every release; both
        # are in MANIFEST.json, release.json and `zpq --version`.
        name = f"zpq-{target}{suffix}.{'zip' if windows else 'tar.gz'}"
        artifact = out / name
        metadata = {**{k: v for k, v in manifest.items() if k != "artifacts"}, "target": target, "cpu": cpu,
                    "binary_sha256": sha(binary), "files": {name: sha(p) for name, p in files.items()}}
        content = {name: p.read_bytes() for name, p in files.items()}
        content["MANIFEST.json"] = (json.dumps(metadata, sort_keys=True, indent=2) + "\n").encode()
        if windows:
            date = time.gmtime(max(epoch, 315532800))[:6]
            with zipfile.ZipFile(artifact, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
                for filename, body in sorted(content.items()):
                    entry = zipfile.ZipInfo(filename, date_time=date)
                    entry.compress_type = zipfile.ZIP_DEFLATED
                    entry.external_attr = (0o755 if filename == "bin/zpq.exe" else 0o644) << 16
                    archive.writestr(entry, body, compresslevel=9)
        else:
            with artifact.open("wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz:
                with tarfile.open(fileobj=gz, mode="w") as tar:
                    for filename, body in sorted(content.items()):
                        entry = tarfile.TarInfo(filename)
                        entry.size, entry.mtime = len(body), epoch
                        entry.mode = 0o755 if filename == "bin/zpq" else 0o644
                        tar.addfile(entry, io.BytesIO(body))
        manifest["artifacts"][target + suffix] = {"file": name, "sha256": sha(artifact), "binary_sha256": sha(binary),
                                                  "cpu": cpu}
        (out / (name + ".sha256")).write_text(sha(artifact) + "  " + name + "\n")
        (out / "release.json").write_text(json.dumps(manifest, indent=2) + "\n")
        print(target + suffix, name, manifest["artifacts"][target + suffix]["sha256"], flush=True)
        if args.packages and target in PACKAGE_ARCHES and not suffix:
            write_packages(out, target, content, version, epoch)


if __name__ == "__main__":
    main()
