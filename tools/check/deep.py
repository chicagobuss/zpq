#!/usr/bin/env python3
"""Past DuckDB's default expression depth: two engines and exact arithmetic (STACK-SAFETY-070 section 3.3).

DuckDB's default `max_expression_depth` refuses a chain of 994 operators, so past it no oracle answers with its
settings untouched. Each case here is a chain generated with its exact value, computed with Python's integers and
`decimal`, and every engine that can answer it is held to that value:

- zpq, with `--max-expression-depth` (the CLI, up to what an argument holds) or libzpq's `max_expression_depth` option
  (every size): the chain is compared with a column that holds the value and its neighbours, so `x < chain`, `x = chain`
  and `x > chain` each count one row exactly when the chain's value is the one expected;
- DuckDB 2.0 itself, with its depth limit and its process stack raised (`ulimit -s`): the engine zpq promises to match,
  so its integer widths, overflow refusals and decimal rules judge the types and the refusals (2,000 and 20,000 terms);
- PostgreSQL 16, on a server this script starts in its own scratch directory and stops again: the one other engine that
  answers every chain, in seconds, so it judges the value at every size, 100,000 included. It types integers past
  BIGINT and decimals past 38 digits differently, so it is asked for values and for the refusals both of INTEGER.

If two engines disagree, the exact value decides, and the disagreement is a finding, printed as such. A leg that is not
there is reported as absent and never as a pass.

An engine's answer is cached under a key that holds the engine binary's hash, every setting that changes its answer (the
depth limit, the stack) and the SQL verbatim, so it is asked once per host. `--no-cache` asks every time (the full tier).
"""
import argparse
import hashlib
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from decimal import Decimal, getcontext
from pathlib import Path

getcontext().prec = 400
ROOT = Path(__file__).resolve().parents[2]

# What an argument of the CLI may hold: Linux caps one at 128 KiB, a Windows command line at 32,767 characters, and macOS
# the 1 MiB of arguments and environment together. Longer queries go through libzpq, which Windows does not have.
CLI_ARGUMENTS = {"win32": 30_000, "darwin": 500_000}
CLI_ARGUMENT = CLI_ARGUMENTS.get(sys.platform, 120 * 1024)
# The stack each engine is given where `ulimit -s` can raise it, and what that stack holds (the survey's figures,
# STACK-SAFETY-070 section 3.3): DuckDB needs between 16 and 32 MiB for 20,000 terms (8 MiB crashes it); PostgreSQL's
# `max_stack_depth` is 7 MB for 2,000 terms, 16 MB for 20,000 and 60 MB for 100,000, and must sit below the server's own
# stack limit.
WANT_STACK_KIB = 256 * 1024
DUCKDB_STACK_FOR = ((32 * 1024, 20_000), (8 * 1024, 2_000))
PG_DEPTH_FOR = ((60 * 1024, 100_000), (16 * 1024, 20_000), (7 * 1024, 2_000))
# What the server keeps back of its stack limit, in kB: PostgreSQL itself refuses a `max_stack_depth` within 512 kB of it.
PG_STACK_MARGIN_KB = 1024


def hard_stack_kib(platform=None):
    """The most `ulimit -s` can give a child here, in KiB: None where nothing caps it, and also where there is no such
    limit to raise (Windows). macOS's hard limit is 64 MiB; a Linux host's is usually unlimited."""
    if (platform or sys.platform) == "win32":
        return None
    try:
        import resource
    except ImportError:
        return None
    hard = resource.getrlimit(resource.RLIMIT_STACK)[1]
    return None if hard == resource.RLIM_INFINITY else hard // 1024


class Plan:
    """What this host can ask of each engine, and why not where it cannot: a leg that is not there is reported absent."""

    def __init__(self, platform=None, hard_kib=-1):
        platform = platform or sys.platform
        hard = hard_stack_kib(platform) if hard_kib == -1 else hard_kib
        self.platform = platform
        self.hard_kib = hard
        self.absent = {}  # leg -> why
        self.cli_argument = CLI_ARGUMENTS.get(platform, 120 * 1024)
        self.duckdb_kib = self.pg_kib = self.pg_depth_kb = None
        self.duckdb_max = self.pg_max = 0
        if platform == "win32":
            # There is no `ulimit` to raise a process's stack with, and the DuckDB CLI's is fixed in its executable.
            self.absent["duckdb"] = "Windows: no ulimit, and the CLI's stack is fixed in its executable"
            self.absent["postgres"] = "Windows: no ulimit to raise the server's stack with"
            self.absent["libzpq"] = "Windows: no libzpq build, so a query past a command line's 32,767 characters has no entry"
            return
        stack = WANT_STACK_KIB if hard is None else min(WANT_STACK_KIB, hard)
        self.duckdb_kib = stack
        self.duckdb_max = next((n for need, n in DUCKDB_STACK_FOR if stack >= need), 0)
        if not self.duckdb_max:
            self.absent["duckdb"] = f"a stack of {stack} KiB holds no chain DuckDB is asked"
        self.pg_kib = stack
        self.pg_depth_kb = min(100 * 1024, stack - PG_STACK_MARGIN_KB)
        self.pg_max = next((n for need, n in PG_DEPTH_FOR if self.pg_depth_kb >= need), 0)
        if not self.pg_max:
            self.absent["postgres"] = f"a stack of {stack} KiB gives max_stack_depth {self.pg_depth_kb} kB, below what 2,000 terms need"

    def describe(self):
        return (f"{self.platform}, hard stack limit {'unlimited' if self.hard_kib is None else f'{self.hard_kib} KiB'}: "
                f"duckdb stack {self.duckdb_kib} KiB up to {self.duckdb_max} terms; "
                f"postgres stack {self.pg_kib} KiB, max_stack_depth {self.pg_depth_kb} kB up to {self.pg_max} terms; "
                f"cli argument {self.cli_argument}; absent {sorted(self.absent)}")


class Absent(Exception):
    """A leg this host cannot run, named so it is reported and never counted as a pass."""


# The levels the depth limit counts around a chain in a WHERE comparison: the comparison, the chain's leaf, and the six
# DuckDB's binder adds (core/limits.zig `expression_depth_offset`). A chain of k operators in `x < chain` is k + 8.
WHERE_LEVELS = 8

I32 = (-(2**31), 2**31 - 1)
I64 = (-(2**63), 2**63 - 1)
I128 = (-(2**127), 2**127 - 1)
WIDTHS = (("INTEGER", I32), ("BIGINT", I64), ("HUGEINT", I128))


def width_of(v):
    for name, (lo, hi) in WIDTHS:
        if lo <= v <= hi:
            return name
    return None


def wider(a, b):
    order = [n for n, _ in WIDTHS]
    return a if order.index(a) >= order.index(b) else b


# ---------------------------------------------------------------------------------------------------------------------
# Chains with their exact values.


class Chain:
    """`t0 op1 p1 op2 p2 ...` with each `p` a product `f1 * f2 ...` (`*` binds tighter than `+` and `-`), evaluated as the
    engines do, left to right, with the value DuckDB's rules give it, or the link that overflows."""

    def __init__(self, kind, first, links):
        self.kind = kind  # "int" | "dec"
        self.first = first  # (text, value)
        self.links = links  # [(op, [(text, value), ...])]
        self.value, self.type, self.overflow_at = self._evaluate()

    @property
    def operators(self):
        return sum(len(factors) for _, factors in self.links)

    def height(self):
        """The levels of nodes on the longest path: the additive spine, a product's factors hanging off its right."""
        k = len(self.links)
        deepest = k + 1  # the spine and its first leaf
        for i, (_, factors) in enumerate(self.links):
            deepest = max(deepest, (k - i) + len(factors))  # link i has k - i operators above it, counting its own
        return deepest

    def sql(self, upto=None):
        links = self.links if upto is None else self.links[:upto]
        return " ".join([self.first[0]] + [f"{op} " + " * ".join(t for t, _ in factors) for op, factors in links])

    def _evaluate(self):
        text, acc = self.first
        if self.kind == "int":
            width = width_of(acc)
            for i, (op, factors) in enumerate(self.links, 1):
                p, pw = factors[0][1], width_of(factors[0][1])
                for _, f in factors[1:]:
                    pw = wider(pw, width_of(f))
                    p *= f
                    if not dict(WIDTHS)[pw][0] <= p <= dict(WIDTHS)[pw][1]:
                        return None, pw, i
                width = wider(width, pw)
                acc = acc + p if op == "+" else acc - p
                lo, hi = dict(WIDTHS)[width]
                if not lo <= acc <= hi:
                    return None, width, i
            return acc, width, None
        scale = max([_scale(self.first[0])] + [_scale(t) for _, fs in self.links for t, _ in fs])
        for i, (op, factors) in enumerate(self.links, 1):
            v = factors[0][1]
            acc = acc + v if op == "+" else acc - v
            # DECIMAL holds 38 digits whatever the scale: the value scaled to an integer must fit.
            if abs(acc) * 10**scale >= 10**38:
                return None, f"DECIMAL(38,{scale})", i
        return acc, f"DECIMAL(?,{scale})", None

    def prefix(self, links):
        """The same chain cut after `links` additive links."""
        return Chain(self.kind, self.first, self.links[:links])


def _scale(text):
    return len(text.split(".")[1]) if "." in text else 0


def chain_sum1(n):
    return Chain("int", ("1", 1), [("+", [("1", 1)])] * n)


def chain_mixed(n, seed):
    """Random additive links, some of them products, that cross INTEGER into BIGINT and HUGEINT and stay inside HUGEINT."""
    rnd = random.Random(seed)
    first = rnd.randint(1, 9)
    links = []
    acc, width = first, "INTEGER"
    jumps = {n // 4: 3_000_000_000, n // 2: 9_223_372_036_854_775_808, (3 * n) // 4: -4_611_686_018_427_387_904}
    for i in range(n):
        if i in jumps:
            op, factors = "+", [jumps[i]]
        else:
            op = rnd.choice("+-+-")
            factors = [rnd.randint(1, 9)]
            if rnd.random() < 0.2:
                factors.append(rnd.randint(2, 99))  # a product, one level off the chain
        w = width
        for f in factors:
            w = wider(w, width_of(f))
        p = 1
        for f in factors:
            p *= f
        trial = acc + p if op == "+" else acc - p
        lo, hi = dict(WIDTHS)[w]
        # Where a link would leave its width, a small step back toward zero instead: the chain answers to its end.
        if not lo <= trial <= hi:
            op, factors = ("-" if acc > 0 else "+"), [rnd.randint(1, 9)]
            p = factors[0]
            trial = acc + p if op == "+" else acc - p
            w = wider(width, width_of(p))
        width, acc = w, trial
        links.append((op, [(str(f), f) for f in factors]))
    return Chain("int", (str(first), first), links)


def chain_mixed_small(n, seed=3):
    """Like `chain_mixed`, but the widths are left and entered again with equal and opposite steps, so the value stays under
    a thousand and a column of ids tells it apart from its neighbours."""
    rnd = random.Random(seed)
    first = 500
    steps = [(n // 8, 3_000_000_000), (2 * n // 8, -3_000_000_000), (3 * n // 8, 9_223_372_036_854_775_808), (5 * n // 8, -9_223_372_036_854_775_808)]
    jumps = dict(steps)
    links, acc = [], first
    for i in range(n):
        if i in jumps:
            op, v = "+", jumps[i]
        else:
            op, v = ("-" if acc > 900 else "+" if acc < 100 else rnd.choice("+-")), rnd.randint(1, 9)
        acc = acc + v if op == "+" else acc - v
        links.append((op, [(str(v), v)]))
    return Chain("int", (str(first), first), links)


def chain_dec(n):
    return Chain("dec", ("0.1", Decimal("0.1")), [("+", [("0.1", Decimal("0.1"))])] * n)


def chain_overflow_int(n):
    """A chain of `n` operators whose last one overflows INTEGER: the first `n - 1` end exactly at its maximum."""
    base = I32[1] - (n - 1)
    return Chain("int", (str(base), base), [("+", [("1", 1)])] * n)


def chain_overflow_dec(n):
    """A DECIMAL(38,1) chain whose last operator needs a 39th digit: the first `n - 1` end at the largest value."""
    limit = Decimal(10) ** 37
    base = limit - Decimal("0.1") * n
    return Chain("dec", (f"{base:.1f}", base), [("+", [("0.1", Decimal("0.1"))])] * n)


def cases(sizes):
    out = []
    for n in sizes:
        out.append(("sum1", n, chain_sum1(n), {"duckdb": True, "pg": True}))
        out.append(("mixed", n, chain_mixed(n, 5), {"duckdb": True, "pg": True}))
        out.append(("dec01", n, chain_dec(n), {"duckdb": True, "pg": True}))
        # INTEGER overflows in DuckDB and PostgreSQL alike; the DECIMAL digit limit is DuckDB's and zpq's alone.
        out.append(("overflow-int", n, chain_overflow_int(n), {"duckdb": True, "pg": True}))
        out.append(("overflow-dec", n, chain_overflow_dec(n), {"duckdb": True, "pg": "prefix"}))
    return out


# ---------------------------------------------------------------------------------------------------------------------
# Engines.


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


class Cache:
    def __init__(self, directory):
        self.dir = Path(directory) if directory else None
        self.hits = self.misses = 0

    def get(self, key):
        if not self.dir:
            return None
        path = self.dir / (hashlib.sha256(key.encode()).hexdigest() + ".json")
        try:
            entry = json.loads(path.read_text())
        except (OSError, ValueError):
            return None
        # Used only when the stored key matches in full and the answer's digest does.
        if entry.get("key") != key or entry.get("digest") != hashlib.sha256(json.dumps(entry["answer"]).encode()).hexdigest():
            return None
        self.hits += 1
        return entry["answer"]

    def put(self, key, answer):
        self.misses += 1
        if not self.dir:
            return
        self.dir.mkdir(parents=True, exist_ok=True)
        path = self.dir / (hashlib.sha256(key.encode()).hexdigest() + ".json")
        tmp = path.with_suffix(f".{os.getpid()}.tmp")
        tmp.write_text(json.dumps({"key": key, "digest": hashlib.sha256(json.dumps(answer).encode()).hexdigest(), "answer": answer}))
        tmp.replace(path)


def posix(path):
    """A path as SQL names it: forward slashes, which every engine and every OS reads (a Windows path's backslashes are not
    an escape to DuckDB's reader or to zpq's, but are a hazard in a string)."""
    return str(path).replace("\\", "/")


def run(argv, timeout, stdin=None, env=None, demote=None):
    p = subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout, input=stdin, env=env, preexec_fn=demote)
    return {"rc": p.returncode, "out": p.stdout, "err": p.stderr[-2000:]}


def server_account():
    """The account PostgreSQL runs as when this process is root, or None. initdb refuses uid 0."""
    if os.geteuid() != 0:
        return None
    import pwd
    try:
        return pwd.getpwnam("nobody")
    except KeyError:
        raise RuntimeError("initdb cannot run as root, and this host has no unprivileged account named nobody")


def traversable(path):
    path = Path(path)
    mode = path.stat().st_mode
    if not mode & 0o001:
        os.chmod(path, mode | 0o001)


def share_server_bins(bindir):
    """The unprivileged server has to exec these binaries and read the libraries beside them."""
    tree = Path(bindir).parent
    for dirpath, _dirs, filenames in os.walk(tree):
        os.chmod(dirpath, os.stat(dirpath).st_mode | 0o755)
        for name in filenames:
            path = Path(dirpath) / name
            mode = path.stat().st_mode
            os.chmod(path, mode | (0o755 if mode & 0o111 else 0o644))
    current = tree
    while current != Path("/"):
        traversable(current)
        current = current.parent


class DuckDB:
    """The DuckDB 2.0 CLI, as the oracle runs it (`-no-agent -no-init`, UTC, C locale), its stack and depth raised."""

    def __init__(self, binary, cache, stack_kib=None):
        self.binary = str(binary)
        self.sha = sha256_file(binary)
        self.cache = cache
        self.stack_kib = stack_kib
        self.env = {"TZ": "UTC", "LC_ALL": "C", "PATH": os.environ.get("PATH", "")}

    def ask(self, sql, depth, stack_kib=None, timeout=900, cache=True):
        stack_kib = stack_kib or self.stack_kib
        if not stack_kib:
            raise Absent("duckdb: no stack to raise on this host")
        setup = f"SET max_expression_depth = {depth}; " if depth else ""
        key = json.dumps(["duckdb", self.sha, {"max_expression_depth": depth, "ulimit_s_kib": stack_kib}, sql])
        if cache and (hit := self.cache.get(key)):
            return hit
        # The statements go in on stdin: a query of 50,000 terms is more than an argument holds.
        argv = ["sh", "-c", 'ulimit -s "$1" && shift && exec "$@"', "sh", str(stack_kib), self.binary, "-no-agent", "-no-init", "-json"]
        answer = run(argv, timeout, stdin=setup + sql + ";\n", env=self.env)
        if cache:
            self.cache.put(key, answer)
        return answer

    def exec(self, sql):
        a = run([self.binary, "-no-agent", "-no-init", "-c", sql], 120, env=self.env)
        if a["rc"] != 0:
            raise RuntimeError(f"duckdb: {a['err']}")


class Postgres:
    """A PostgreSQL server of this script's own, in its scratch directory: initdb, pg_ctl start under a raised stack."""

    def __init__(self, bindir, scratch, cache, stack_kib, depth_kb):
        self.stack_kib, self.depth = stack_kib, f"{depth_kb}kB"
        self.bin = Path(bindir)
        self.cache = cache
        self.sha = sha256_file(self.bin / "postgres")
        self.dir = Path(tempfile.mkdtemp(prefix="deep-pg-", dir=scratch))
        account = server_account()
        self.demote = None
        log = self.dir / "log"
        if account:
            # The scratch stays root's, so this process can write the SQL. data/ and run/ are the server's,
            # and the scratch is readable and traversable by that user. Nothing here runs when the uid is not 0.
            for name in ("data", "run"):
                owned = self.dir / name
                owned.mkdir()
                os.chown(owned, account.pw_uid, account.pw_gid)
                os.chmod(owned, 0o700)
            os.chmod(self.dir, 0o755)
            traversable(scratch)
            share_server_bins(self.bin)
            log = self.dir / "run" / "log"

            def demote(uid=account.pw_uid, gid=account.pw_gid, name=account.pw_name):
                os.initgroups(name, gid)
                os.setgid(gid)
                os.setuid(uid)

            self.demote = demote
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        env = {"PATH": os.environ.get("PATH", ""), "LC_ALL": "C", "TZ": "UTC"}
        if account:
            env["HOME"] = str(self.dir)
        self.env = env
        a = run([str(self.bin / "initdb"), "-D", str(self.dir / "data"), "-U", "zpq", "--auth=trust", "-E", "UTF8", "--no-locale"], 300, env=env, demote=self.demote)
        if a["rc"] != 0:
            raise RuntimeError(f"initdb: {a['err']}")
        # Disable LLVM JIT: PG 16 built with --with-llvm trips jit_optimize_above_cost on flat:or's
        # 50,000-branch OR CFG and stalls past 900s in LLVM optimization; -c jit=off is accepted on
        # non-LLVM builds too and answers in ~41s with identical semantics.
        opts = f"-c max_stack_depth={self.depth} -c port={self.port} -c listen_addresses=127.0.0.1 -c unix_socket_directories= -c fsync=off -c shared_buffers=16MB -c jit=off"
        a = run(["sh", "-c", 'ulimit -s "$1" && shift && exec "$@"', "sh", str(self.stack_kib), str(self.bin / "pg_ctl"), "-D", str(self.dir / "data"), "-l", str(log), "-w", "-o", opts, "start"], 300, env=env, demote=self.demote)
        if a["rc"] != 0:
            self.stop()
            raise RuntimeError(f"pg_ctl start: {a['err']} {a['out']}")
        self.started = True

    def ask(self, sql, cache=True, timeout=900):
        key = json.dumps(["postgres", self.sha, {"max_stack_depth": self.depth, "ulimit_s_kib": self.stack_kib}, sql])
        if cache and (hit := self.cache.get(key)):
            return hit
        path = self.dir / f"q{os.getpid()}.sql"
        path.write_text(sql + ";\n")
        answer = run([str(self.bin / "psql"), "-qAtX", "-h", "127.0.0.1", "-p", str(self.port), "-U", "zpq", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-f", str(path)], timeout, env=self.env)
        path.unlink(missing_ok=True)
        if cache:
            self.cache.put(key, answer)
        return answer

    def stop(self):
        if getattr(self, "started", False):
            run([str(self.bin / "pg_ctl"), "-D", str(self.dir / "data"), "-m", "immediate", "-w", "stop"], 120, env=self.env, demote=self.demote)
            self.started = False
        shutil.rmtree(self.dir, ignore_errors=True)


class Zpq:
    """zpq, through the CLI where a query fits an argument and through libzpq's public entry point otherwise."""

    def __init__(self, cli, lib, cli_argument=CLI_ARGUMENT):
        self.cli = str(cli)
        self.lib = lib
        self.cli_argument = cli_argument
        self.opened = {}

    def run(self, sql, depth, memory=None, entry=None):
        """(ok, text, rc, entry): the answer's rows as the CLI prints them, or the refusal's message. A named refusal is rc 2
        on both entries (the CLI's exit status; libzpq's `"error":"engine"`)."""
        if entry == "cli" or (entry is None and len(sql) < self.cli_argument):
            if len(sql) >= self.cli_argument:
                raise Absent(f"cli: a query of {len(sql)} characters is more than an argument holds ({self.cli_argument})")
            argv = [self.cli, "query", "--query", sql, "--max-expression-depth", str(depth)]
            if memory:
                argv += ["--max-memory", memory]
            a = run(argv, 900)
            return a["rc"] == 0, (a["out"].strip() if a["rc"] == 0 else a["err"].strip()), a["rc"], "cli"
        if not self.lib:
            raise Absent("libzpq: none on this host" if entry == "lib" else
                         f"libzpq: a query of {len(sql)} characters is more than an argument holds ({self.cli_argument}) and none on this host")
        z = self.opened.get(depth)
        if z is None:
            sys.path.insert(0, str(ROOT / "python"))
            import zpq

            z = self.opened[depth] = zpq.Zpq(library=self.lib, max_expression_depth=depth)
        req = {"sql": sql}
        if memory:
            req["max_memory"] = memory
        resp = z.run(req, check=False, decimal=False)
        if "error" in resp:
            return False, resp.get("message", json.dumps(resp)), 2 if resp.get("error") == "engine" else 1, "lib"
        return True, resp.get("ndjson", json.dumps(resp)).strip(), 0, "lib"

    def close(self):
        for z in self.opened.values():
            z.close()


# ---------------------------------------------------------------------------------------------------------------------
# The cases' fixtures and their verdicts.


def fixture(duck, directory, name, chain):
    """A Parquet file whose column holds the chain's exact value and its neighbours, and the counts `x < v`, `x = v` and
    `x > v` give over it (a value at the top of its type has no neighbour above)."""
    v = chain.value
    if chain.kind == "int":
        typ = "BIGINT" if I64[0] < v < I64[1] else "DECIMAL(38,0)"
        step, lit = 1, str
    else:
        scale = _scale(chain.first[0])
        step, typ = Decimal(1).scaleb(-scale), f"DECIMAL(38,{scale})"
        lit = lambda x: f"{x:.{scale}f}"
    rows = [v - step, v, v + step]
    if chain.kind == "dec" and abs(v + step) * 10**scale >= 10**38:
        rows = rows[:2]
    counts = {"<": 1, "=": 1, ">": len(rows) - 2}
    path = directory / f"{name}.parquet"
    values = ", ".join(f"(CAST({lit(x)} AS {typ}))" for x in rows)
    duck.exec(f"COPY (SELECT x FROM (VALUES {values}) t(x)) TO '{posix(path)}' (FORMAT PARQUET)")
    return path, counts


class Verdicts:
    def __init__(self):
        self.failed = []
        self.legs = {}
        self.findings = []
        self.absent = {}

    def ok(self, leg):
        self.legs[leg] = self.legs.get(leg, 0) + 1

    def miss(self, case, why):
        """A leg this host cannot run for this case: reported, never counted as passed."""
        self.absent.setdefault(why, []).append(case)
        print(f"  absent {case}: {why}", flush=True)

    def finding(self, case, message):
        """An engine and the exact value disagree. The exact value decides, so zpq is not what failed, but the disagreement is
        the oracle's or the model's and has to be looked at: it is reported and the run does not pass."""
        self.findings.append(f"{case}: {message}")
        print(f"  FINDING {case}: {message}", flush=True)

    def fail(self, case, message):
        self.failed.append(f"{case}: {message}")
        print(f"  FAIL {case}: {message}", flush=True)


def check_zpq(v, name, chain, path, counts, zpq):
    sql_head = f"SELECT count(*) AS c FROM '{posix(path)}' WHERE x "
    levels = chain.height() + WHERE_LEVELS - 1  # the comparison and DuckDB's six, over the chain's own height
    if chain.overflow_at:
        ok, text, rc, via = zpq.run(sql_head + f"< {chain.sql()}", levels)
        # The fold's own refusal (`BadValue`, "invalid value in filter", exit 2): QueryTooDeep is exit 2 too, and an off-by-one in
        # the depth would refuse the chain before the fold ever read it.
        if ok or rc != 2 or "invalid value in filter" not in text or "levels deep" in text:
            v.fail(name, f"zpq should refuse the overflowing chain as BadValue (exit 2): ok={ok} rc={rc} {text[:160]}")
        else:
            v.ok(f"zpq-{via}")
            print(f"  zpq ({via}) refuses it: {text.splitlines()[0][:100]}", flush=True)
        return
    for cmp_ in "<=>":
        ok, text, rc, via = zpq.run(sql_head + f"{cmp_} {chain.sql()}", levels)
        if not ok or json.loads(text) != {"c": counts[cmp_]}:
            v.fail(name, f"zpq: x {cmp_} chain should count {counts[cmp_]} row(s): ok={ok} {text[:200]}")
            return
    v.ok(f"zpq-{via}")


def check_duckdb(v, name, chain, duck, levels):
    depth = levels + 8
    if chain.overflow_at:
        a = duck.ask(f"SELECT {chain.sql()} AS v", depth)
        if a["rc"] == 0 or "Out of Range" not in a["err"]:
            v.finding(name, f"duckdb should refuse the overflowing chain as Out of Range: rc={a['rc']} {a['err'][:200]}")
        else:
            v.ok("duckdb")
        return
    a = duck.ask(f"SELECT typeof(v) AS t, v::VARCHAR AS v FROM (SELECT {chain.sql()} AS v)", depth + 8)
    if a["rc"] != 0:
        v.finding(name, f"duckdb cannot answer a chain the exact value says is valid: {a['err'][:200]}")
        return
    row = json.loads(a["out"])[0]
    got = Decimal(row["v"])
    if got != Decimal(chain.value):
        v.finding(name, f"duckdb says {row['v']}, the exact value is {chain.value}")
    elif chain.kind == "int" and row["t"] != chain.type:
        v.finding(name, f"duckdb types the chain {row['t']}, the model says {chain.type}")
    else:
        v.ok("duckdb")


def check_pg(v, name, chain, pg):
    if chain.overflow_at:
        a = pg.ask(f"SELECT {chain.sql()}")
        if a["rc"] == 0 or "out of range" not in a["err"]:
            v.finding(name, f"postgres should refuse the overflowing INTEGER chain: rc={a['rc']} {a['err'][:200]}")
        else:
            v.ok("postgres")
        return
    a = pg.ask(f"SELECT {chain.sql()}")
    if a["rc"] != 0:
        v.finding(name, f"postgres cannot answer a chain the exact value says is valid: {a['err'][:200]}")
    elif Decimal(a["out"].strip()) != Decimal(chain.value):
        v.finding(name, f"postgres says {a['out'].strip()}, the exact value is {chain.value}")
    else:
        v.ok("postgres")


def check_admission(v, zpq, workdir, duck):
    """Test 4: for N in 1000, 2000 and 50000 a chain at the limit answers and one past it is refused, naming the flag."""
    f = workdir / "adm.parquet"
    duck.exec(f"COPY (SELECT 1 AS x) TO '{posix(f)}' (FORMAT PARQUET)")
    for n in (1000, 2000, 50000):
        ops = n - WHERE_LEVELS  # `x < chain`: the chain's operators plus the 8 levels around it, so N is the limit.
        at = f"SELECT count(*) AS c FROM '{posix(f)}' WHERE x < {chain_sum1(ops).sql()}"
        past = f"SELECT count(*) AS c FROM '{posix(f)}' WHERE x < {chain_sum1(ops + 1).sql()}"
        try:
            ok, text, rc, via = zpq.run(at, n)
        except Absent as why:
            v.miss(f"admission:{n}", str(why))
            continue
        if not ok or json.loads(text).get("c") != 1:
            v.fail(f"admission:{n}", f"a chain at the limit should answer: {text[:160]}")
            continue
        ok, text, rc, _ = zpq.run(past, n)
        want_flag = "--max-expression-depth raises it" if via == "cli" else "max_expression_depth option of zpq_open raises it"
        want_depth = f"expressions are {n + 1} levels deep and the limit is {n}"
        if ok or rc != 2 or want_flag not in text or want_depth not in text:
            v.fail(f"admission:{n}", f"a chain one past the limit should be refused (exit 2) naming its depth and the flag: ok={ok} rc={rc} {text[:220]}")
            continue
        v.ok(f"admission-{via}")
        print(f"  ok   admission:{n} ({via}): {n} answers, {n + 1} refused", flush=True)


def check_memory(v, zpq, workdir, duck):
    """Test 7: a chain whose tree exceeds a small `max_memory` is refused by the memory diagnostic, parsed or not."""
    f = workdir / "mem.parquet"
    duck.exec(f"COPY (SELECT 1 AS x) TO '{posix(f)}' (FORMAT PARQUET)")
    # 20,000 terms where an argument holds them or libzpq is there to; a Windows command line holds 5,000, whose tree is also
    # more than the 1 MB below.
    terms = 20_000 if zpq.lib or zpq.cli_argument > 100_000 else 5_000
    chain = chain_sum1(terms)
    sql = f"SELECT count(*) AS c FROM '{posix(f)}' WHERE x < {chain.sql()}"
    for entry in ("cli", "lib"):
        try:
            ok, text, rc, via = zpq.run(sql, terms + 108, memory="1MB", entry=entry)
        except Absent as why:
            v.miss(f"memory:{entry}", str(why))
            continue
        if ok or "needs more memory than" not in text:
            v.fail("memory", f"a {terms}-term chain should be refused by the memory diagnostic under 1MB ({entry}): ok={ok} {text[:200]}")
        else:
            v.ok(f"memory-{via}")
            print(f"  ok   memory ({via}): refused under 1MB: {text[:80]}", flush=True)


def check_flat(v, zpq, workdir, duck, pg, plan):
    """What the limit does not count: a run of one OR and an IN list are flat, so 50,000 terms answer at the default limit, in
    zpq (through libzpq, past what an argument holds) and in DuckDB and PostgreSQL, whose answers they must match."""
    n = 50_000
    f = workdir / "flat.parquet"
    duck.exec(f"COPY (SELECT i::BIGINT AS id FROM range({2 * n}) t(i)) TO '{posix(f)}' (FORMAT PARQUET)")
    terms = {"or": " OR ".join(f"id = {2 * i}" for i in range(n)), "in": "id IN (" + ", ".join(str(2 * i) for i in range(n)) + ")"}
    for name, cond in terms.items():
        sql = f"SELECT count(*) AS c FROM '{posix(f)}' WHERE {cond}"
        try:
            ok, text, rc, via = zpq.run(sql, 1000, entry="lib")
        except Absent as why:
            v.miss(f"flat:{name}", str(why))
            continue
        if not ok or json.loads(text) != {"c": n}:
            v.fail(f"flat:{name}", f"zpq should answer {n} terms at the default limit: ok={ok} {text[:160]}")
            continue
        v.ok(f"flat-{via}")
        if plan.duckdb_kib:
            a = duck.ask(sql, None)
            if a["rc"] != 0 or json.loads(a["out"])[0]["c"] != n:
                v.fail(f"flat:{name}", f"duckdb: rc={a['rc']} {a['out'][:80]} {a['err'][:160]}")
            else:
                v.ok("duckdb")
        if pg is not None:
            b = pg.ask(f"SELECT count(*) FROM generate_series(0, {2 * n - 1}) AS id WHERE {cond}")
            if b["rc"] != 0 or int(b["out"].strip()) != n:
                v.fail(f"flat:{name}", f"postgres: rc={b['rc']} {b['out'][:80]} {b['err'][:160]}")
            else:
                v.ok("postgres")
        print(f"  ok   flat:{name}: {n} terms answer at the default limit", flush=True)


# ---------------------------------------------------------------------------------------------------------------------


# Where a clause puts a constant chain, for the boundary cases: the `{c}` is the chain. `answers` clauses are the ones
# zpq answers a chain of constants in; the others are refused (the 32-level cap of computed expressions until the
# expression core lifts it, or HAVING's rule that a comparison is with a literal), so only the refusal one past DuckDB's
# boundary is common to both.
CLAUSES = [
    ("where", "SELECT count(*) AS n FROM '{path}' WHERE id < {c}", True),
    ("on", "SELECT count(*) AS n FROM '{path}' a JOIN '{path}' b ON a.id = b.id AND b.id < {c}", True),
    ("having", "SELECT n % 3 AS g, count(*) AS c FROM '{path}' GROUP BY n % 3 HAVING count(*) > {c}", False),
    ("in-subquery", "SELECT count(*) AS n FROM '{path}' WHERE id IN (SELECT id FROM '{path}' WHERE id < {c})", True),
    ("select", "SELECT {c} AS x FROM '{path}' LIMIT 1", False),
    ("group-by", "SELECT count(*) AS n FROM '{path}' GROUP BY id + {c}", False),
    ("order-by", "SELECT id FROM '{path}' ORDER BY id + {c} LIMIT 3", False),
    ("qualify", "SELECT id, rank() OVER (ORDER BY id) AS r FROM '{path}' QUALIFY r <= {c}", False),
    # The outer query of a CTE or a derived table, and a set operation's trailing clauses, are the user's own text that
    # reaches the engine by way of generated stages: the limit governs each as it does a plain query.
    ("cte-inline", "WITH c AS (SELECT * FROM '{path}') SELECT count(*) AS n FROM c WHERE id < {c}", True),
    ("cte-staged-body", "WITH c AS (SELECT id FROM '{path}') SELECT count(*) AS n FROM c WHERE id < {c}", True),
    ("cte-staged", "WITH c(a, b) AS (SELECT id, n FROM '{path}') SELECT count(*) AS n FROM c WHERE a < {c}", True),
    ("derived", "SELECT count(*) AS n FROM (SELECT id FROM '{path}') d WHERE id < {c}", True),
    ("union-tail", "SELECT id FROM '{path}' UNION ALL SELECT id FROM '{path}' ORDER BY 1 LIMIT {c}", False),
]
FIXTURE = "COPY (SELECT i::BIGINT AS id, (i * 7)::BIGINT AS n FROM range(1500) t(i)) TO '{path}' (FORMAT PARQUET)"
# The values the chains that stop at a width's or a DECIMAL's last value are held to: the value, and a neighbour beside it.
EDGE_FIXTURE = ("COPY (SELECT i, d FROM (VALUES (2147483646::BIGINT, 9999999999999999999999999999999999999.8::DECIMAL(38,1)), "
                "(2147483647, 9999999999999999999999999999999999999.9), (2147483648, NULL)) t(i, d)) TO '{path}' (FORMAT PARQUET)")
FLAG = "--max-expression-depth raises it"
# A chain whose tree costs more than this much of the query's memory, and a chain far inside it.
MEMORY_CHAIN, MEMORY_BUDGET = 5000, "1MB"


def write_cases(duck, out, scratch):
    """tools/check/cases/expr_depth.json: the boundary of DuckDB's default depth, found by asking DuckDB, in each clause,
    and the rules the fold applies, on chains of up to 900 terms that default DuckDB answers. The tier checks them
    against DuckDB as every commit-tier case is; the engines' settings past 1000 are this file's `deep.py` run."""
    Path(scratch).mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="deep-cases-", dir=scratch))
    try:
        probe = work / "p.parquet"
        duck.exec(FIXTURE.replace("{path}", posix(probe)))

        def duck_answers(template, k):
            sql = template.replace("{path}", posix(probe)).replace("{c}", chain_sum1(k).sql())
            return duck.ask(sql, 1000, stack_kib=65536, cache=False)["rc"] == 0

        def case(id, sql, **expect):
            return {"id": f"expr_depth:{id}", "fixture": "dp", "cli": ["query", "--query", sql, "--summary=json"], **expect}

        limited = "refused as QueryTooDeep at the default limit, which a raised one removes"
        cases = []
        for name, template, answers in CLAUSES:
            lo, hi = 1, 1100
            while hi - lo > 1:
                mid = (lo + hi) // 2
                lo, hi = (mid, hi) if duck_answers(template, mid) else (lo, mid)
            sql_at, sql_past = (template.replace("{c}", chain_sum1(k).sql()) for k in (lo, lo + 1))
            if answers:
                cases.append(case(f"{name}:{lo}", sql_at, oracle={"compare": "ordered", "sql": sql_at}))
            cases.append(case(f"{name}:{lo + 1}", sql_past, depth_limited=limited,
                              refuse={"error": "QueryTooDeep", "diag": FLAG, "also": "and the limit is 1000, as DuckDB's is", "exit": 2, "no_output": True, "binder_sql": sql_past}))
        # The flag, lowered to a depth DuckDB's default admits: a chain at the limit answers (and DuckDB agrees), one
        # past it is refused and names the flag and its own depth. These carry their own flag, so a raised limit does not
        # touch them.
        for limit in (100, 500):
            k = limit - WHERE_LEVELS
            head = "SELECT count(*) AS n FROM '{path}' WHERE id < "
            at, past = head + chain_sum1(k).sql(), head + chain_sum1(k + 1).sql()
            cases.append({"id": f"expr_depth:flag:{limit}:at", "fixture": "dp", "cli": ["query", "--max-expression-depth", str(limit), "--query", at, "--summary=json"],
                          "oracle": {"compare": "ordered", "sql": at}})
            cases.append({"id": f"expr_depth:flag:{limit}:past", "fixture": "dp", "cli": ["query", "--max-expression-depth", str(limit), "--query", past, "--summary=json"],
                          "refuse": {"error": "QueryTooDeep", "diag": f"expressions are {limit + 1} levels deep and the limit is {limit}; {FLAG}", "exit": 2, "no_output": True}})
        # The parse's memory through the same paths: a chain whose tree costs more than the budget is refused with the
        # memory diagnostic, and one of ten terms under that budget answers, so the refusal is the chain's.
        for name, template, answers in CLAUSES:
            if not name.startswith(("cte-", "derived")):
                continue
            big, small = (template.replace("{c}", chain_sum1(k).sql()) for k in (MEMORY_CHAIN, 10))
            raised = ["--max-expression-depth", "100000", "--max-memory", MEMORY_BUDGET]
            cases.append({"id": f"expr_depth:memory:{name}:control", "fixture": "dp", "cli": ["query", *raised, "--query", small, "--summary=json"],
                          "oracle": {"compare": "ordered", "sql": small}})
            cases.append({"id": f"expr_depth:memory:{name}", "fixture": "dp", "cli": ["query", *raised, "--query", big, "--summary=json"],
                          "refuse": {"error": "ExceededMemoryBudget", "diag": "needs more memory than --max-memory allows", "exit": 1, "no_output": True}})
        # The fold's rules, on chains DuckDB's own default answers. Each counts the ids below the chain's value, so a
        # value that is off by one shows; the overflows are refused by both.
        head = "SELECT count(*) AS n FROM '{path}' WHERE id < "
        for name, c in [("sum1", chain_sum1(900)), ("mixed", chain_mixed_small(900)), ("decimal", chain_dec(900))]:
            assert c.overflow_at is None and 0 < c.value < 1400, (name, c.value)
            sql = head + c.sql()
            cases.append(case(f"fold:{name}", sql, oracle={"compare": "ordered", "sql": sql}))
        # The last link before an overflow answers, with its exact value: a column holds the value and a neighbour, so the
        # comparison tells a value one off from the right one.
        edge = "SELECT count(*) AS n FROM '{path}' WHERE "
        for name, column, op, c in [("overflow-int:prefix:eq", "i", "=", chain_overflow_int(900).prefix(899)),
                                    ("overflow-int:prefix:gt", "i", ">", chain_overflow_int(900).prefix(899)),
                                    ("overflow-dec:prefix:eq", "d", "=", chain_overflow_dec(900).prefix(899)),
                                    ("overflow-dec:prefix:lt", "d", "<", chain_overflow_dec(900).prefix(899))]:
            assert c.overflow_at is None
            sql = f"{edge}{column} {op} {c.sql()}"
            cases.append({"id": f"expr_depth:fold:{name}", "fixture": "ov", "cli": ["query", "--query", sql, "--summary=json"], "oracle": {"compare": "ordered", "sql": sql}})
        for name, c, err in [("overflow-int", chain_overflow_int(900), "Out of Range Error:"), ("overflow-dec", chain_overflow_dec(900), "Out of Range Error:")]:
            sql = head + c.sql()
            cases.append(case(f"fold:{name}", sql, refuse={"error": "BadValue", "diag": "invalid value in filter", "exit": 2, "no_output": True, "binder_sql": sql, "duck_error": err}))
        # DATE - DATE at the head of a chain. (zpq refuses the CAST of an integer constant in a comparison, `id < CAST(1
        # AS BIGINT)`, where DuckDB answers: nothing here pins it.)
        for name, first in [("date-difference", "(DATE '2020-01-11' - DATE '2020-01-01')")]:
            sql = head + first + " + 1" * 800
            cases.append(case(f"fold:{name}", sql, oracle={"compare": "ordered", "sql": sql}))
        doc = {"fixtures": [{"name": "dp", "copy": FIXTURE}, {"name": "ov", "copy": EDGE_FIXTURE}], "cases": cases}
        Path(out).write_text(json.dumps(doc, indent=1) + "\n")
        print(f"wrote {len(cases)} cases to {out}", flush=True)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def _pg_bindir(path):
    return path if all((path / exe).is_file() for exe in ("postgres", "initdb", "pg_ctl", "psql")) else None


def _system_pg_bindir():
    candidates = ([Path(p).parent] if (p := shutil.which("postgres")) else []) + [
        *sorted(Path("/usr/lib/postgresql").glob("*/bin"), reverse=True),
        *sorted(Path("/usr").glob("pgsql-*/bin"), reverse=True),
    ]
    return next((d for d in candidates if _pg_bindir(d)), None)


def find_pg(arg):
    if arg:
        return Path(arg)
    if os.environ.get("ZPQ_PG_BINDIR"):
        return Path(os.environ["ZPQ_PG_BINDIR"])
    home = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "zpq-check" / "pg-16.2"
    if cached := _pg_bindir(home / "pgserver/pginstall/bin"):
        return cached
    # About 33 MB, fetched once with no sudo: the PostgreSQL 16.2 binaries the `pgserver` cp312 wheel carries.
    home.mkdir(parents=True, exist_ok=True)
    base = ["uv", "pip"] if shutil.which("uv") else [sys.executable, "-m", "pip"]
    argv = [*base, "install", "-q", "--target", str(home), "--no-deps", "--python-version", "3.12", "--only-binary", ":all:", "pgserver==0.1.4"]
    a = run(argv, 600)
    if a["rc"] == 0 and (fetched := _pg_bindir(home / "pgserver/pginstall/bin")):
        return fetched
    if sys_pg := _system_pg_bindir():
        return sys_pg
    raise RuntimeError(
        f"could not fetch pgserver==0.1.4 (py3.12 wheel via {' '.join(argv[:3])}: {a['err'].strip()}) "
        "and no system PostgreSQL found; pass --pg-bindir or set ZPQ_PG_BINDIR"
    )


def self_test():
    """The generator's model against Python's own arithmetic, and each host's plan against the limits the design names."""
    import re

    def eval_text(text, kind):
        if kind == "dec":
            text = re.sub(r"\d+\.\d+", lambda m: f"Decimal('{m.group(0)}')", text)
        return eval(text, {"__builtins__": {}, "Decimal": Decimal})  # our own generated text: digits, + - * and spaces

    for chain in (chain_sum1(50), chain_mixed(300, 5), chain_mixed_small(300), chain_dec(50), chain_overflow_int(40).prefix(39), chain_overflow_dec(40).prefix(39)):
        assert chain.overflow_at is None
        assert eval_text(chain.sql(), chain.kind) == chain.value, (chain.sql()[:60], chain.value)
    for chain in (chain_overflow_int(40), chain_overflow_dec(40)):
        assert chain.overflow_at == 40, chain.overflow_at
    # An INTEGER chain's last link leaves the type; a chain in the type's range does not.
    assert width_of(2**31 - 1) == "INTEGER" and width_of(2**31) == "BIGINT" and width_of(2**63) == "HUGEINT"
    mac = Plan("darwin", 64 * 1024)
    assert (mac.duckdb_kib, mac.duckdb_max, mac.pg_depth_kb, mac.pg_max) == (65536, 20_000, 64512, 100_000), mac.describe()
    mac_seen = Plan("darwin", 65520)  # what `ulimit -Hs` prints on a Mac: 16 KiB short of 64 MiB
    assert (mac_seen.duckdb_kib, mac_seen.pg_max) == (65520, 100_000), mac_seen.describe()
    assert not mac.absent and mac.cli_argument == 500_000
    linux = Plan("linux", None)
    assert (linux.duckdb_kib, linux.duckdb_max, linux.pg_max) == (262144, 20_000, 100_000) and not linux.absent
    small = Plan("linux", 16 * 1024)  # 16 MiB does not hold 20,000 terms in DuckDB
    assert small.duckdb_max == 2_000 and small.pg_max == 2_000, small.describe()
    tiny = Plan("linux", 4 * 1024)
    assert set(tiny.absent) == {"duckdb", "postgres"}, tiny.describe()
    win = Plan("win32", None)
    assert set(win.absent) == {"duckdb", "postgres", "libzpq"} and win.cli_argument == 30_000 and not win.duckdb_kib, win.describe()
    print("deep: self-test ok", flush=True)


def verify(path):
    """A host's receipt, read by the fleet: it must exist, have passed, and have run at least the zpq leg against exact values."""
    try:
        r = json.loads(Path(path).read_text())
    except (OSError, ValueError) as err:
        print(f"deep: no receipt at {path}: {err}")
        return 1
    print(f"deep: {r.get('plan')}; legs {r.get('legs')}; absent legs {r.get('legs_absent')}; absent cases {r.get('cases_absent')}")
    zpq_legs = sum(n for leg, n in r.get("legs", {}).items() if leg.startswith("zpq"))
    return 0 if r.get("passed") and zpq_legs else 1


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--zpq", default=os.environ.get("ZPQ_CLI", "zig-out/bin/zpq"))
    ap.add_argument("--lib", default=os.environ.get("ZPQ_LIB"), help="libzpq, for queries too long for an argument")
    ap.add_argument("--duckdb", default=os.environ.get("ZPQ_DUCKDB") or str(Path.home() / ".cache/zpq-duckdb2/bin-2.0.1/duckdb"))
    ap.add_argument("--pg-bindir", help="PostgreSQL 16's bin directory (else $ZPQ_PG_BINDIR, else fetched once)")
    ap.add_argument("--no-pg", action="store_true", help="leave the PostgreSQL leg out (reported as absent)")
    ap.add_argument("--platform", help="plan as this host (linux, darwin, win32), to exercise a plan elsewhere; the legs it names absent are absent")
    ap.add_argument("--show-plan", action="store_true", help="print this host's plan and stop")
    ap.add_argument("--verify", metavar="RECEIPT", help="exit 0 only if this receipt (a host's `--out`) passed, and print its legs and what was absent")
    ap.add_argument("--scratch", default=os.environ.get("ZPQ_TEST_PARQUET_DIR") or "zig-out", help="where fixtures and the PostgreSQL server live")
    ap.add_argument("--cache", default=str(Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "zpq-check" / "deep"))
    ap.add_argument("--no-cache", action="store_true")
    ap.add_argument("--sizes", help="chain lengths (default 2000,20000,100000; 2000,4000 where an argument holds 30,000 characters)")
    ap.add_argument("--only", help="a case id (sum1:2000) or a prefix of one, or one of the checks: admission, memory, flat")
    ap.add_argument("--out", help="write the receipt (JSON) here")
    ap.add_argument("--write-cases", metavar="FILE", help="write the commit-tier case file (tools/check/cases/expr_depth.json) and stop")
    args = ap.parse_args(argv)
    if args.verify:
        return verify(args.verify)
    plan = Plan(args.platform)
    if args.show_plan:
        print(plan.describe())
        return 0
    if args.write_cases:
        write_cases(DuckDB(args.duckdb, Cache(None), 65536), args.write_cases, args.scratch)
        return 0
    self_test()

    started = time.time()
    sizes = [int(s) for s in (args.sizes or ("2000,4000" if plan.cli_argument < 100_000 else "2000,20000,100000")).split(",")]
    cache = Cache(None if args.no_cache else args.cache)
    duck = DuckDB(args.duckdb, cache, plan.duckdb_kib)
    zpq = Zpq(args.zpq, None if "libzpq" in plan.absent else args.lib, plan.cli_argument)
    v = Verdicts()
    Path(args.scratch).mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="deep-", dir=args.scratch))
    pg = None
    legs_absent = dict(plan.absent)
    try:
        if args.no_pg:
            legs_absent["postgres"] = "left out with --no-pg"
        elif "postgres" not in plan.absent:
            pg = Postgres(find_pg(args.pg_bindir), args.scratch, cache, plan.pg_kib, plan.pg_depth_kb)
        print(f"deep: {plan.describe()}", flush=True)
        print(f"deep: zpq {args.zpq} lib {zpq.lib}; duckdb {args.duckdb} sha {duck.sha[:12]}; "
              f"postgres {'absent' if pg is None else pg.sha[:12]}; sizes {sizes}", flush=True)
        for kind, n, chain, engines in cases(sizes):
            name = f"{kind}:{n}"
            if args.only and not name.startswith(args.only):
                continue
            print(f"case {name}: {chain.operators} operators, "
                  + (f"overflows at link {chain.overflow_at}" if chain.overflow_at else f"value {str(chain.value)[:60]} ({chain.type})"), flush=True)
            before = len(v.failed) + len(v.findings)
            t0 = time.time()
            # The case a failing chain is cut from: the last link before its overflow, which every engine must answer.
            subjects = [(name, chain)]
            if chain.overflow_at:
                subjects.append((f"{name}:prefix", chain.prefix(chain.overflow_at - 1)))
            for sname, c in subjects:
                if c.overflow_at is None:
                    path, counts = fixture(duck, work, sname.replace(":", "-"), c)
                else:
                    path, counts = work / "overflow.parquet", None
                    if not path.exists():
                        duck.exec(f"COPY (SELECT 1 AS x) TO '{posix(path)}' (FORMAT PARQUET)")
                try:
                    check_zpq(v, sname, c, path, counts, zpq)
                except Absent as why:
                    v.miss(sname, str(why))
                if engines["duckdb"] and plan.duckdb_kib and n <= plan.duckdb_max and n <= 20000:
                    check_duckdb(v, sname, c, duck, c.height() + 2)
                # PostgreSQL judges the value at every size its stack holds, however long.
                # PostgreSQL's numeric has no 38-digit limit: it answers the DECIMAL overflow chain's valid prefix, and refuses
                # nothing, so it is asked only for the value of one.
                asks_pg = engines["pg"] is True or (engines["pg"] == "prefix" and c.overflow_at is None)
                if pg is not None and asks_pg and n <= plan.pg_max:
                    check_pg(v, sname, c, pg)
                elif pg is not None and asks_pg:
                    v.miss(sname, f"postgres: a stack of {plan.pg_kib} KiB holds {plan.pg_max} terms")
            print(f"  {'ok  ' if len(v.failed) + len(v.findings) == before else 'FAIL'} {name} ({time.time() - t0:.1f}s)", flush=True)
        # The checks beside the cases, each also selectable by name with --only.
        for check, name in ((check_admission, "admission"), (check_memory, "memory")):
            if not args.only or args.only == name:
                check(v, zpq, work, duck)
        if not args.only or args.only == "flat":
            check_flat(v, zpq, work, duck, pg, plan)
    finally:
        zpq.close()
        if pg is not None:
            pg.stop()
        shutil.rmtree(work, ignore_errors=True)
    receipt = {
        "passed": not v.failed and not v.findings, "failed": v.failed, "findings": v.findings, "legs": v.legs, "legs_absent": legs_absent,
        "cases_absent": v.absent, "plan": plan.describe(),
        "sizes": sizes, "cache": {"hits": cache.hits, "misses": cache.misses}, "seconds": round(time.time() - started, 1),
        "duckdb": args.duckdb, "duckdb_sha256": duck.sha, "postgres_sha256": pg.sha if pg else None,
    }
    print(json.dumps(receipt, indent=1))
    if args.out:
        Path(args.out).write_text(json.dumps(receipt, indent=1))
    return 0 if not v.failed and not v.findings else 1


if __name__ == "__main__":
    sys.exit(main())
