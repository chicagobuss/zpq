#!/usr/bin/env python3
"""Stack lints: the C parser's call cycles, thread-stack TLS usage, and function text alignment.

C: every function liteparser defines, with what it calls, as clang's own call graph has them (the recursion sits in
macros, so only the compiler's view is exact); a cycle outside the unparser's is a failure unless it is one of the
walks listed below, which are still to become loops. A listed walk that no longer recurses fails too, so the list
only shrinks.

TLS: glibc carves a thread's static TLS out of its stack, so a large PT_TLS segment shrinks every thread's stack. Each
ELF binary named must hold at most the limit given (its signal stack, when std keeps one in TLS, plus 32 KiB). Other
formats keep TLS apart from thread stacks and are not checked.

Text alignment: optimized Linux CLI and libzpq builds align every Zig function to 64 bytes (src/align.ld). Checks that
at least the requested percentage of functions start at 0 mod 64, preferring .eh_frame_hdr (present on stripped binaries)
and falling back to .symtab. Non-ELF binaries are skipped.
"""
import argparse
import os
import struct
import subprocess
import sys
import tempfile

SOURCES = ["arena.c", "liteparser.c", "lp_tokenize.c", "lp_unparse.c", "parse.c"]
# The unparser recurses on nesting the parser bounds (its 1000-entry stack).
ALLOWED_FILE = "lp_unparse.c"
# Walks that still recurse on a chain, link by link, until they become loops: each cycle as its sorted functions.
PENDING = set()


def call_graph(zig, src_dir, scratch):
    """The merged call graph, and for each function the files that define it (that it calls something in: a function
    that calls nothing is in no cycle). Clang runs on every file: a fresh Zig cache each run, since a cached `zig cc`
    replays its output file and prints nothing."""
    graph = {}
    defined = {}
    os.makedirs(scratch, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="stack-lint-", dir=scratch) as cache:
        env = dict(os.environ, ZIG_LOCAL_CACHE_DIR=os.path.join(cache, "local"),
                   ZIG_GLOBAL_CACHE_DIR=os.path.join(cache, "global"))
        for name in SOURCES:
            out = subprocess.run(
                [zig, "cc", "--analyze", "-Xclang", "-analyzer-checker=debug.DumpCallGraph", "-DNDEBUG",
                 "-I", src_dir, os.path.join(src_dir, name), "-o", os.devnull],
                capture_output=True, text=True, env=env)
            if out.returncode != 0:
                sys.exit(f"stack-lint: clang could not read {name}:\n{out.stderr}")
            found = 0
            for line in (out.stdout + out.stderr).splitlines():
                line = line.strip()
                if not line.startswith("Function: ") or " calls:" not in line:
                    continue
                head, _, calls = line[len("Function: "):].partition(" calls:")
                fn = head.strip()
                if fn == "< root >":
                    continue
                callees = calls.split()
                graph.setdefault(fn, set()).update(callees)
                if callees:
                    defined.setdefault(fn, set()).add(name)
                    found += 1
            if found == 0:
                sys.exit(f"stack-lint: clang reported no functions in {name}; the call graph would be empty")
    return graph, defined


def cycles(graph):
    """Strongly connected components with a cycle in them (Tarjan, iterative)."""
    index, low, on, stack, out = {}, {}, set(), [], []
    counter = 0
    for root in graph:
        if root in index:
            continue
        work = [(root, iter(sorted(graph.get(root, ()))))]
        index[root] = low[root] = counter
        counter += 1
        stack.append(root)
        on.add(root)
        while work:
            node, it = work[-1]
            advanced = False
            for nxt in it:
                if nxt not in index:
                    index[nxt] = low[nxt] = counter
                    counter += 1
                    stack.append(nxt)
                    on.add(nxt)
                    work.append((nxt, iter(sorted(graph.get(nxt, ())))))
                    advanced = True
                    break
                if nxt in on:
                    low[node] = min(low[node], index[nxt])
            if advanced:
                continue
            work.pop()
            if work:
                low[work[-1][0]] = min(low[work[-1][0]], low[node])
            if low[node] == index[node]:
                comp = []
                while True:
                    w = stack.pop()
                    on.discard(w)
                    comp.append(w)
                    if w == node:
                        break
                if len(comp) > 1 or node in graph.get(node, ()):
                    out.append(tuple(sorted(comp)))
    return out


def lint_c(zig, src_dir, scratch):
    graph, defined = call_graph(zig, src_dir, scratch)
    found = cycles(graph)
    failures = []
    seen = set()
    for comp in found:
        # A name defined in another file too (a static of the same name) is not the unparser's alone.
        if all(defined.get(fn) == {ALLOWED_FILE} for fn in comp):
            continue
        seen.add(comp)
        if comp not in PENDING:
            failures.append(f"a call cycle outside the unparser: {' -> '.join(comp)}")
    for comp in PENDING:
        if comp not in seen:
            failures.append(f"a listed walk no longer recurses; delete it from PENDING: {' -> '.join(comp)}")
    print(f"stack-lint: {len(graph)} C functions, {len(found)} call cycles, {len(seen)} outside the unparser")
    return failures


def pt_tls(path):
    with open(path, "rb") as f:
        ident = f.read(16)
        if ident[:4] != b"\x7fELF":
            return None
        is64 = ident[4] == 2
        end = "<" if ident[5] == 1 else ">"
        f.seek(0)
        hdr = f.read(64 if is64 else 52)
        if is64:
            phoff, = struct.unpack_from(end + "Q", hdr, 32)
            phentsize, phnum = struct.unpack_from(end + "HH", hdr, 54)
        else:
            phoff, = struct.unpack_from(end + "I", hdr, 28)
            phentsize, phnum = struct.unpack_from(end + "HH", hdr, 42)
        size = 0
        for i in range(phnum):
            f.seek(phoff + i * phentsize)
            ph = f.read(phentsize)
            ptype, = struct.unpack_from(end + "I", ph, 0)
            if ptype != 7:  # PT_TLS
                continue
            memsz, = struct.unpack_from(end + ("Q" if is64 else "I"), ph, 40 if is64 else 20)
            size = max(size, memsz)
        return size


def lint_tls(pairs):
    failures = []
    for path, limit in pairs:
        size = pt_tls(path)
        name = os.path.basename(path)
        if size is None:
            print(f"stack-lint: {name}: not ELF, TLS is not taken from thread stacks")
            continue
        print(f"stack-lint: {name}: PT_TLS {size} bytes (limit {limit})")
        if size > limit:
            failures.append(f"{name}: PT_TLS is {size} bytes, over its {limit}")
    return failures


def text_align(path):
    """Count functions starting on a 64-byte boundary in a 64-bit ELF binary, or None for non-ELF."""
    with open(path, "rb") as f:
        ident = f.read(16)
        if ident[:4] != b"\x7fELF":
            return None
        if ident[4] != 2:
            return (0, 0, "non-64bit")
        end = "<" if ident[5] == 1 else ">"
        f.seek(0)
        data = f.read()
    shoff, = struct.unpack_from(end + "Q", data, 40)
    shentsize, shnum, shstrndx = struct.unpack_from(end + "HHH", data, 58)
    if shoff == 0 or shnum == 0 or shstrndx >= shnum:
        return (0, 0, "none")
    str_sh_off = shoff + shstrndx * shentsize
    str_off, = struct.unpack_from(end + "Q", data, str_sh_off + 24)
    sections = []
    eh_hdr = None
    symtab = None
    for i in range(shnum):
        off = shoff + i * shentsize
        sh_name, sh_type, sh_flags, sh_addr, sh_offset, sh_size, sh_link = struct.unpack_from(end + "IIQQQQI", data, off)
        name_end = data.find(b"\x00", str_off + sh_name)
        name = data[str_off + sh_name : name_end].decode("ascii", "replace") if name_end != -1 else ""
        sections.append((name, sh_type, sh_flags, sh_addr, sh_offset, sh_size, sh_link))
        if name == ".eh_frame_hdr":
            eh_hdr = (sh_addr, sh_offset, sh_size)
        elif sh_type == 2:  # SHT_SYMTAB
            symtab = (sh_offset, sh_size)
    if eh_hdr is not None:
        sh_addr, sh_offset, sh_size = eh_hdr
        if sh_size >= 12:
            ver, eh_enc, cnt_enc, tbl_enc = struct.unpack_from("BBBB", data, sh_offset)
            if (ver, eh_enc, cnt_enc, tbl_enc) == (1, 0x1b, 0x03, 0x3b):
                fde_count, = struct.unpack_from(end + "I", data, sh_offset + 8)
                if sh_size >= 12 + fde_count * 8:
                    aligned = 0
                    for j in range(fde_count):
                        init_rel, = struct.unpack_from(end + "i", data, sh_offset + 12 + j * 8)
                        if (sh_addr + init_rel) % 64 == 0:
                            aligned += 1
                    return (aligned, fde_count, ".eh_frame_hdr")
    if symtab is not None:
        sh_offset, sh_size = symtab
        entsize = 24
        aligned = 0
        total = 0
        for off in range(sh_offset, sh_offset + sh_size - entsize + 1, entsize):
            st_info, _, st_shndx, st_value = struct.unpack_from(end + "BBHQ", data, off + 4)
            if (st_info & 0xf) != 2 or st_shndx == 0 or st_shndx >= shnum or st_value == 0:
                continue
            if (sections[st_shndx][2] & 0x4) == 0:  # SHF_EXECINSTR
                continue
            total += 1
            if st_value % 64 == 0:
                aligned += 1
        return (aligned, total, ".symtab")
    return (0, 0, "none")


def lint_align(pairs):
    failures = []
    for path, min_pct in pairs:
        res = text_align(path)
        name = os.path.basename(path)
        if res is None:
            print(f"stack-lint: {name}: not ELF, text alignment script is Linux-only")
            continue
        aligned, total, src = res
        if total < 100:
            failures.append(f"{name}: text alignment check found only {total} functions ({src})")
            continue
        pct = 100.0 * aligned / total
        print(f"stack-lint: {name}: text align {aligned}/{total} ({pct:.1f}%, {src}, min {min_pct:g}%)")
        if pct < min_pct:
            failures.append(
                f"{name}: only {pct:.1f}% of functions ({aligned}/{total}) start at 0 mod 64, below {min_pct:g}%"
            )
    return failures


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--zig", required=True)
    p.add_argument("--src", default="vendor/liteparser")
    p.add_argument("--scratch", default="zig-out", help="where each run's fresh Zig cache goes (removed after)")
    p.add_argument("--tls", nargs=2, action="append", default=[], metavar=("BINARY", "LIMIT"))
    p.add_argument("--align", nargs=2, action="append", default=[], metavar=("BINARY", "MIN_PCT"))
    p.add_argument("--list", action="store_true", help="print every C call cycle found")
    a = p.parse_args()
    if a.list:
        graph, defined = call_graph(a.zig, a.src, a.scratch)
        for comp in cycles(graph):
            print(sorted(set().union(*(defined.get(fn, {"?"}) for fn in comp))), comp)
        return 0
    failures = (
        lint_c(a.zig, a.src, a.scratch)
        + lint_tls([(b, int(l)) for b, l in a.tls])
        + lint_align([(b, float(m)) for b, m in a.align])
    )
    for f in failures:
        print(f"stack-lint: FAIL: {f}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
