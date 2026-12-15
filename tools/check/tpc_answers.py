#!/usr/bin/env python3
"""TPC-H and TPC-DS through zpq-check's answer mode.

Query text comes from DuckDB at run time. ORDER BY columns, and the query with
its outer LIMIT removed, come from DuckDB's parse tree. Table names become
parquet files the way the coverage probe rewrites them. Neither the queries
nor the data are committed.
"""

import argparse, json, os, re, shutil, subprocess, sys

DUCK = os.path.expanduser("~/.cache/zpq-duckdb2/bin-2.0.1/duckdb")
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATA = os.path.expanduser("~/zpq-test-work/070-answer-checks/tpc")
OUT = "/mnt/fast/zpq-out/070-answer-checks/tpc-run"
LEDGER = os.path.join(ROOT, "tools/check/tpc_ledger.json")
SCALE = "0.1"
MEMORY = "256MB"
CHECK = "/mnt/fast/zpq-out/070-answer-checks/safe/bin/zpq-check"
ZPQ = "/mnt/fast/zpq-out/070-answer-checks/fast/bin/zpq"
PY = os.path.expanduser("~/code/zpq/.venv/bin/python")

TABLES = {
    "h": ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"],
    "ds": [
        "call_center", "catalog_page", "catalog_returns", "catalog_sales", "customer",
        "customer_address", "customer_demographics", "date_dim", "household_demographics",
        "income_band", "inventory", "item", "promotion", "reason", "ship_mode", "store",
        "store_returns", "store_sales", "time_dim", "warehouse", "web_page", "web_returns",
        "web_sales", "web_site",
    ],
}
KW = {"where", "group", "order", "on", "join", "left", "right", "inner", "full", "cross",
      "union", "limit", "having", "intersect", "except", "natural", "using"}


def duck(sql, timeout=120):
    r = subprocess.run([DUCK, "-no-agent", "-csv", "-c", sql], capture_output=True, text=True, timeout=timeout)
    if r.returncode:
        raise RuntimeError(r.stderr.strip()[:500])
    return r.stdout


def generate():
    """Build the ledger's inputs with the same CLI that supplies the query text."""
    for suite, ext, fn in (("h", "tpch", "dbgen"), ("ds", "tpcds", "dsdgen")):
        directory = os.path.join(DATA, suite)
        os.makedirs(directory, exist_ok=True)
        sql = ["SET threads=2", "SET memory_limit='3GB'", f"INSTALL {ext}", f"LOAD {ext}", f"CALL {fn}(sf={SCALE})"]
        for table in TABLES[suite]:
            path = os.path.join(directory, table + ".parquet").replace("'", "''")
            sql.append(f"COPY {table} TO '{path}' (FORMAT PARQUET)")
        duck("; ".join(sql), timeout=300)


def rewrite(sql, tables, directory):
    """The coverage probe: a base table becomes its parquet file, and keeps its name as the alias."""
    ctes = set(m.lower() for m in re.findall(r"(?:with|,)\s*([a-z_0-9]+)\s*(?:\([^)]*\))?\s+as\s*\(", sql, re.I))
    for t in sorted(tables, key=len, reverse=True):
        if t in ctes:
            continue
        path = os.path.join(directory, t + ".parquet").replace("'", "''")

        def repl(m, t=t, path=path):
            rest = sql[m.end():]
            alias = re.match(r"\s+(as\s+)?([a-z_][a-z_0-9]*)", rest, re.I)
            keep = alias and alias.group(2).lower() not in KW
            return m.group(1) + f"'{path}'" + ("" if keep else f" {t}")

        sql = re.sub(r"((?:from|join|,)\s*\(*\s*)" + t + r"\b(?!\s*\.)(?=\s|,|\)|;|$)", repl, sql, flags=re.I)
    return sql.strip().rstrip(";")


def output_name(item):
    if item.get("alias"):
        return item["alias"]
    names = item.get("column_names") or []
    return names[-1] if item.get("type") == "COLUMN_REF" and names else None


def order_of(node):
    """Sort keys of the outer query. An ordinal is the output column it names."""
    names = [output_name(s) for s in node.get("select_list") or []]
    keys = []
    for mod in node.get("modifiers") or []:
        if mod.get("type") != "ORDER_MODIFIER":
            continue
        for o in mod.get("orders") or []:
            desc = o.get("type") == "DESCENDING"
            e = o["expression"]
            if e.get("type") == "COLUMN_REF":
                col = e["column_names"][-1]
                keys.append({"column": col, "desc": desc, "in_output": col in names, "expr": e})
            elif e.get("type") == "VALUE_CONSTANT" and (e.get("literal") or {}).get("kind") == "INTEGER":
                n = int(e["literal"]["text"]) - 1
                col = names[n] if 0 <= n < len(names) else None
                keys.append({"column": col or f"#{e['literal']['text']}", "desc": desc,
                             "in_output": col is not None, "expr": e})
            else:
                keys.append({"column": None, "desc": desc, "in_output": False, "expr": e})
    return keys


def drop_limit(node):
    node["modifiers"] = [m for m in (node.get("modifiers") or []) if m.get("type") != "LIMIT_MODIFIER"]
    return node


def has_limit(node):
    return any(m.get("type") == "LIMIT_MODIFIER" for m in node.get("modifiers") or [])


def colref(name):
    return {"class": "COLUMN_REF", "type": "COLUMN_REF", "alias": "", "column_names": [name]}


def deser(tree):
    path = os.path.join(OUT, "ast.json")
    os.makedirs(OUT, exist_ok=True)
    with open(path, "w") as f:
        json.dump(tree, f, separators=(",", ":"))
    r = subprocess.run(
        [DUCK, "-no-agent", "-json", "-c", f"SELECT json_deserialize_sql(content) AS q FROM read_text('{path}')"],
        capture_output=True, text=True, timeout=120,
    )
    if r.returncode:
        raise RuntimeError(r.stderr.strip()[:500])
    return json.loads(r.stdout)[0]["q"]


def with_keys(tree, missing):
    """Append sort expressions that are not in the output, and order by those names."""
    node = tree["statements"][0]["node"]
    orders = []
    for mod in node.get("modifiers") or []:
        if mod.get("type") == "ORDER_MODIFIER":
            orders.extend(mod.get("orders") or [])
    names = []
    by_id = {}
    for n, key in enumerate(missing):
        alias = f"ord{n}"
        item = json.loads(json.dumps(key["expr"]))
        item["alias"] = alias
        node["select_list"].append(item)
        by_id[id(key["expr"])] = alias
        names.append(alias)
    for o in orders:
        alias = by_id.get(id(o["expression"]))
        if alias:
            o["expression"] = colref(alias)
    return names


def queries(suite):
    fn = "tpch_queries()" if suite == "h" else "tpcds_queries()"
    raw = duck(
        "INSTALL tpch; LOAD tpch; INSTALL tpcds; LOAD tpcds; "
        f"COPY (SELECT query_nr, query, json_serialize_sql(query) AS j FROM {fn} ORDER BY query_nr) "
        f"TO '{OUT}/{suite}.json' (FORMAT JSON);"
    )
    rows = []
    with open(f"{OUT}/{suite}.json") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    directory = os.path.join(DATA, suite)
    planned = []
    for row in rows:
        tree = row["j"] if isinstance(row["j"], dict) else json.loads(row["j"])
        node = tree["statements"][0]["node"]
        keys = order_of(node)
        limited = has_limit(node)
        sql = rewrite(row["query"], TABLES[suite], directory)
        whole = None
        if limited:
            whole_tree = json.loads(json.dumps(tree))
            drop_limit(whole_tree["statements"][0]["node"])
            whole = rewrite(deser(whole_tree), TABLES[suite], directory)
        present = [{"column": k["column"], "desc": k["desc"]} for k in keys if k["in_output"]]
        missing = [k for k in keys if not k["in_output"]]
        added = None
        added_sql = None
        unchecked = []
        if missing:
            extra = json.loads(json.dumps(tree))
            try:
                # Rebuild keys against the copy so expression identity matches that tree.
                enode = extra["statements"][0]["node"]
                ekeys = order_of(enode)
                emissing = [k for k in ekeys if not k["in_output"]]
                names = with_keys(extra, emissing)
                added_sql = rewrite(deser(extra), TABLES[suite], directory)
                added = [{"column": n, "desc": k["desc"]} for n, k in zip(names, emissing)]
            except Exception as e:
                unchecked = [k["column"] or "expression" for k in missing]
                added_sql = None
                added = None
                sys.stderr.write(f"{suite} {row['query_nr']}: order not checked ({e})\n")
        planned.append({
            "suite": suite, "n": row["query_nr"], "sql": sql, "whole": whole,
            "order": present, "added_sql": added_sql, "added_order": added,
            "unchecked": unchecked,
        })
    return planned


def case(q, point, sql, order, accept):
    """One point. A refusal of this point is not mixed with another point's answer."""
    spec = {"compare": "answer", "sql": sql}
    if q["whole"] and point != "ord":
        spec["whole"] = q["whole"]
    if order:
        spec["order"] = order
    if accept:
        spec["accept"] = accept
    body = {
        "id": f"{q['suite']}{q['n']:02d}_{point}",
        "input": os.path.join(DATA, "h", "nation.parquet"),
        "timeout_s": 180,
        "cli": ["query", "--query", sql, "-o", "{out}"],
        "oracle": spec,
    }
    if point == "j1":
        body["jobs"] = 1
    elif point == "j16":
        body["jobs"] = 16
    elif point == "mem":
        body["jobs"] = 1
        body["max_memory"] = MEMORY
    return body


def write_cases(planned, accept_of, ord_of=None):
    os.makedirs(os.path.join(OUT, "cases"), exist_ok=True)
    files = []
    for q in planned:
        acc = accept_of.get((q["suite"], q["n"]), [])
        for point in ("j1", "j16", "mem"):
            path = os.path.join(OUT, "cases", f"{q['suite']}{q['n']:02d}_{point}.json")
            with open(path, "w") as f:
                json.dump({"cases": [case(q, point, q["sql"], q["order"], acc)]}, f)
            files.append(path)
        if q["added_sql"]:
            path = os.path.join(OUT, "cases", f"{q['suite']}{q['n']:02d}_ord.json")
            extra = list(acc)
            seen = {a["column"] for a in extra}
            for a in (ord_of or {}).get((q["suite"], q["n"]), []):
                if a["column"] not in seen:
                    extra.append(a)
            with open(path, "w") as f:
                json.dump({"cases": [case(q, "ord", q["added_sql"], q["added_order"], extra)]}, f)
            files.append(path)
    return files


def load_planned():
    planned = []
    for suite in ("h", "ds"):
        planned.extend(queries(suite))
    return planned


def explain_one(sql):
    duck("EXPLAIN " + sql, timeout=180)


def verify(planned):
    """Every rewritten query has to bind in DuckDB before zpq is asked to answer it."""
    bad = []
    for q in planned:
        for label, sql in (("sql", q["sql"]), ("whole", q["whole"]), ("added", q["added_sql"])):
            if not sql:
                continue
            try:
                explain_one(sql)
            except Exception as e:
                bad.append(f"{q['suite']} {q['n']} {label}: {e}")
                print(bad[-1], file=sys.stderr)
    return bad


def run_check(files, work):
    os.makedirs(work, exist_ok=True)
    cmd = [CHECK, "--zpq", ZPQ, "--duckdb", DUCK, "--python", PY, "--work", work, "--no-cache", "--case-jobs", "2"]
    for path in files:
        cmd.extend(["--cases", path])
    log_path = os.path.join(work, "check.log")
    with open(log_path, "w") as log:
        r = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, timeout=1800)
    text = open(log_path).read()
    return r.returncode, text


def fail_lines(text):
    """A refusal's diagnostic can contain a newline, so the following line stays with that FAIL."""
    out = {}
    ident = None
    for line in text.splitlines():
        if line.startswith("FAIL "):
            body = line[5:]
            ident, _, msg = body.partition("  ")
            out[ident] = msg
        elif ident and line and not line.startswith("check:"):
            out[ident] += "\n" + line
    return out


def reason_of(msg, sql, jobs=None, memory=None):
    # zpq-check clips stderr to 180 bytes before FAIL is printed. A long
    # output path can swallow even the reason after a CTE name. Recover
    # the original diagnostic for clipped paths, never guess its suffix.
    if len(msg.encode()) >= 180 and "/" in msg:
        result = refusal(sql, jobs, memory)
        if result.returncode <= 0 or not result.stderr.strip():
            raise RuntimeError("clipped refusal did not repeat: " + msg)
        msg = result.stderr.strip()
    # Preserve the original 180-byte SQL excerpt. Its first data root
    # occupied 48 bytes. Account for that width before collapsing spaces.
    # Generated CTE names include a pid and clock, so clip SQL at that
    # filename. For a join refusal keep the reason following the name.
    delta = 48 - len(DATA.encode())
    location = re.search(r"sql parse error: (\d+):(\d+):", msg)
    if location:
        line, column = map(int, location.groups())
        before = sql.splitlines()[line - 1].encode()[:column - 1]
        column += before.count(DATA.encode()) * delta
        msg = msg[:location.start(2)] + str(column) + msg[location.end(2):]
    if "HAVING " in msg:
        if ".zpq-cte-" in msg:
            msg = re.sub(r"/\S*\.zpq-cte-.*", "<path>", msg, count=1, flags=re.S)
        elif DATA in msg:
            budget = 180 - delta
            msg = msg.encode()[:budget].decode(errors="ignore")
    text = re.sub(r"/\S*\.zpq-cte-\S*", "<path>", msg)
    for root in (DATA, OUT):
        text = re.sub(re.escape(root) + r"/\S*", "<path>", text)
    text = " ".join(text.split())
    text = re.sub(r"'[^']*?/([A-Za-z0-9_]+)\.parquet'", r"\1", text)
    m = re.search(r"zpq query: ([A-Z][A-Za-z0-9]+)\s*$", text.strip())
    if m:
        return m.group(1)
    text = re.sub(r"^(zpq query: |sql: )", "", text)
    return text[:140]


def point_files(planned):
    files = []
    for q in planned:
        for point in ("j1", "j16", "mem"):
            files.append(os.path.join(OUT, "cases", f"{q['suite']}{q['n']:02d}_{point}.json"))
        if q["added_sql"]:
            files.append(os.path.join(OUT, "cases", f"{q['suite']}{q['n']:02d}_ord.json"))
    return files


def columns_of_query(sql):
    raw = duck("DESCRIBE " + sql, timeout=180)
    rows = list(__import__("csv").reader(raw.splitlines()))
    # column_name, column_type, null, key, default, extra
    return [(r[0], r[1]) for r in rows[1:] if r]


def columns_of_file(path):
    raw = duck(
        "SELECT name, duckdb_type, num_children FROM parquet_schema('{p}') ORDER BY column_id".format(
            p=path.replace("'", "''")
        )
    )
    rows = list(__import__("csv").reader(raw.splitlines()))[1:]
    if not rows:
        return []
    # The root's num_children is how many top-level columns follow.
    i = 1
    want = int(rows[0][2] or 0)
    cols = []
    while len(cols) < want and i < len(rows):
        name, ty, kids = rows[i][0], rows[i][1], int(rows[i][2] or 0)
        cols.append((name, ty))
        i += 1 + kids
        # Nested children are not a flat count; skip a subtree by walking.
        # num_children on a top-level field counts its immediate children only when the
        # schema is a leaf. For a leaf, kids is 0. Nested fields are not TPC outputs.
        if kids:
            # Re-walk properly below; this branch is unused for scalar TPC columns.
            pass
    return cols


def type_pairs(q, work, point, sql):
    """The two accepted pairs, by position. The accept key is the query's name."""
    ident = f"{q['suite']}{q['n']:02d}_{point}"
    path = os.path.join(work, ident + "-out.parquet")
    if not os.path.exists(path):
        return []
    written = columns_of_file(path)
    duck_cols = columns_of_query(sql)
    pairs = []
    for (_, wt), (dn, dt) in zip(written, duck_cols):
        if dt == "DOUBLE" and wt.startswith("DECIMAL"):
            pairs.append({"column": dn, "duck": "DOUBLE", "written": wt,
                          "why": "DuckDB averages a DECIMAL as DOUBLE; zpq writes that DECIMAL"})
        elif dt == "HUGEINT" and wt == "BIGINT":
            pairs.append({"column": dn, "duck": "HUGEINT", "written": "BIGINT",
                          "why": "DuckDB's integer sum is HUGEINT; zpq writes BIGINT"})
    return pairs


def refusal(sql, jobs, memory):
    target = os.path.join(OUT, "refuse.parquet")
    cmd = [ZPQ, "query", "--query", sql, "-o", target]
    if jobs:
        cmd += ["-j", str(jobs)]
    if memory:
        cmd += ["--max-memory", memory]
    return subprocess.run(cmd, capture_output=True, text=True, timeout=90)


def refusal_kind(sql, jobs, memory):
    try:
        r = refusal(sql, jobs, memory)
    except subprocess.TimeoutExpired:
        return "timeout"
    err = (r.stderr or "") + (r.stdout or "")
    m = re.search(r"\(([A-Z][A-Za-z0-9]+)\)", err)
    if r.returncode < 0 or r.returncode >= 128:
        return "signal"
    return m.group(1) if m else f"exit {r.returncode}"


def shown_reason(text):
    """The check's reason, without the point label a one-case file always prints."""
    line = next((ln for ln in text.splitlines() if ln.startswith("FAIL")), "no failure")
    parts = line.split(None, 2)
    reason = parts[2] if line.startswith("FAIL") and len(parts) == 3 else line
    return re.sub(r"^point \d+: ", "", reason)


def show_mutations(q, work):
    """Four copies of one answered file, each of which the check must reject."""
    src = os.path.join(work, f"{q['suite']}{q['n']:02d}_j1-out.parquet")
    if not os.path.exists(src):
        return []
    n = duck(f"SELECT count(*) FROM read_parquet('{src}')").strip().splitlines()[-1]
    if int(n) < 2:
        return []
    shown = []
    base = os.path.join(OUT, "mut")
    os.makedirs(base, exist_ok=True)
    cols = columns_of_file(src)
    name, ty = next((c for c in cols if c[1].split("(")[0] in ("INTEGER", "BIGINT", "DOUBLE", "DECIMAL", "HUGEINT")), cols[0])
    quoted = '"' + name.replace('"', '""') + '"'
    specs = []
    specs.append(("value",
                  f"SELECT * REPLACE (CASE WHEN row_number() OVER () = 1 THEN NULL ELSE {quoted} END AS {quoted}) FROM read_parquet('{src}')"))
    # One copy of a duplicated row, so a set comparison would still pass and the multiset does not.
    dup_src = src
    for cand in sorted(os.listdir(work)):
        if not cand.endswith("_j1-out.parquet"):
            continue
        path = os.path.join(work, cand)
        nd = int(duck(
            f"SELECT count(*) FROM (SELECT * FROM read_parquet('{path}') GROUP BY ALL HAVING count(*) > 1)"
        ).strip().splitlines()[-1])
        if nd:
            dup_src = path
            break
    parts = ", ".join('"' + c[0].replace('"', '""') + '"' for c in columns_of_file(dup_src))
    specs.append(("drop",
                  f"SELECT * FROM read_parquet('{dup_src}') "
                  f"QUALIFY row_number() OVER (PARTITION BY {parts}) = 1"))
    specs.append(("swap",
                  f"SELECT * FROM read_parquet('{src}') ORDER BY row_number() OVER () DESC"))
    specs.append(("type",
                  f"SELECT * REPLACE (CAST({quoted} AS VARCHAR) AS {quoted}) FROM read_parquet('{src}')"))
    if any(c[0] == "sum_qty" for c in cols):
        specs.append(("alias",
                      f"SELECT * RENAME (sum_qty AS sum_qty_wrong) FROM read_parquet('{src}')"))
    wrapper = os.path.join(base, "copyzpq")
    order = q["order"] or [{"column": name, "desc": False}]
    for label, select in specs:
        dest = os.path.join(base, label + ".parquet")
        duck(f"COPY ({select}) TO '{dest}' (FORMAT PARQUET)")
        with open(wrapper, "w") as f:
            f.write("#!/bin/sh\n")
            f.write("out=\n")
            f.write('while [ $# -gt 0 ]; do if [ "$1" = "-o" ]; then out="$2"; shift; fi; shift; done\n')
            f.write(f"cp '{dest}' \"$out\"\n")
        os.chmod(wrapper, 0o755)
        case_path = os.path.join(base, label + ".json")
        if label == "drop" and dup_src != src:
            stem = os.path.basename(dup_src)[: -len("-out.parquet")]
            body = json.load(open(os.path.join(OUT, "cases", stem + ".json")))["cases"][0]
        else:
            body = case(q, "j1", q["sql"], order, q.get("accept") or [])
        body["id"] = "mut_" + label
        with open(case_path, "w") as f:
            json.dump({"cases": [body]}, f)
        cmd = [CHECK, "--zpq", wrapper, "--duckdb", DUCK, "--python", PY,
               "--work", os.path.join(base, "work-" + label), "--no-cache", "--cases", case_path]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        reason = shown_reason(r.stdout + r.stderr)
        who = f"{q['suite']} {q['n']}"
        if label == "drop" and dup_src != src:
            stem = os.path.basename(dup_src)[: -len("-out.parquet")]
            m = re.match(r"([a-z]+)(\d+)", stem)
            if m:
                who = f"{m.group(1)} {int(m.group(2))}"
        shown.append({"change": label, "query": who, "result": reason})
        print(reason)
    return shown


def judge(planned, ledger_path=LEDGER):
    work = os.path.join(OUT, "work")
    accept = {}
    accept_ord = {}
    files = point_files(planned)
    write_cases(planned, accept, accept_ord)
    code, text = run_check(files, work)
    fails = fail_lines(text)
    # Discover DOUBLE/DECIMAL and HUGEINT/BIGINT columns and run those points again.
    for q in planned:
        for point, sql, dest in (("j1", q["sql"], accept), ("ord", q["added_sql"], accept_ord)):
            if not sql:
                continue
            msg = fails.get(f"{q['suite']}{q['n']:02d}_{point}", "")
            if "the query is" not in msg:
                continue
            pairs = type_pairs(q, work, point, sql)
            if pairs:
                dest[(q["suite"], q["n"])] = pairs
    if accept or accept_ord:
        write_cases(planned, accept, accept_ord)
        again = []
        for q in planned:
            key = (q["suite"], q["n"])
            if key not in accept and key not in accept_ord:
                continue
            if key in accept:
                for point in ("j1", "j16", "mem"):
                    again.append(os.path.join(OUT, "cases", f"{q['suite']}{q['n']:02d}_{point}.json"))
            if q["added_sql"] and (key in accept or key in accept_ord):
                again.append(os.path.join(OUT, "cases", f"{q['suite']}{q['n']:02d}_ord.json"))
        code2, text2 = run_check(again, work)
        fails.update(fail_lines(text2))
        # A point that now passes leaves its old failure behind.
        for path in again:
            ident = os.path.splitext(os.path.basename(path))[0]
            if ident not in fail_lines(text2):
                fails.pop(ident, None)
        del code2
    rows = []
    wrong = []
    crash = []
    for q in planned:
        listed = list(accept.get((q["suite"], q["n"]), []))
        have = {a["column"] for a in listed}
        for a in accept_ord.get((q["suite"], q["n"]), []):
            if a["column"] not in have:
                listed.append(a)
        entry = {"suite": q["suite"], "n": q["n"], "order_not_checked": q["unchecked"],
                 "accept": listed}
        for point, jobs, memory in (("j1", 1, None), ("j16", 16, None), ("mem", 1, MEMORY)):
            ident = f"{q['suite']}{q['n']:02d}_{point}"
            path = os.path.join(work, ident + "-out.parquet")
            msg = fails.get(ident)
            if msg and "point " in msg and "zpq signal" in msg:
                entry[point] = "signal"
                crash.append((q, msg))
            elif msg and msg.startswith("zpq signal"):
                entry[point] = "signal"
                crash.append((q, msg))
            elif msg and (msg.startswith("zpq timeout") or "zpq timeout" in msg):
                entry[point] = "timeout"
            elif msg and "point " in msg and "the query is" in msg:
                entry[point] = "type: " + " ".join(msg.split())
            elif msg and "point " in msg:
                entry[point] = "wrong: " + " ".join(msg.split())
                wrong.append((q, point, " ".join(msg.split())))
            elif msg:
                entry[point] = "refused:" + reason_of(msg, q["sql"], jobs, memory)
            elif os.path.exists(path):
                entry[point] = "answered"
                if point == "j1":
                    entry["rows"] = int(duck(f"SELECT count(*) FROM read_parquet('{path}')").strip().splitlines()[-1])
            else:
                entry[point] = "refused:" + refusal_kind(q["sql"], jobs, memory)
        if q["added_sql"]:
            ident = f"{q['suite']}{q['n']:02d}_ord"
            msg = fails.get(ident)
            if msg and "point " in msg:
                entry["order"] = "wrong: " + " ".join(msg.split())
            elif msg:
                entry["order"] = "refused:" + reason_of(msg, q["added_sql"])
            elif os.path.exists(os.path.join(work, ident + "-out.parquet")):
                entry["order"] = "answered"
            else:
                entry["order"] = "refused"
        rows.append(entry)
        print(f"{q['suite']} {q['n']:3} {entry.get('j1')} / {entry.get('j16')} / {entry.get('mem')} rows={entry.get('rows', '-')}")
    ledger = {"scale": SCALE, "memory": MEMORY, "duckdb": "2.0.1", "queries": rows}
    # The four copies are of an answer the check accepted, so the failure is the copy.
    shown_q = None
    for q, e in zip(planned, rows):
        if e.get("j1") == "answered" and e.get("rows", 0) >= 2 and not str(e.get("j1", "")).startswith("wrong"):
            q = dict(q)
            q["accept"] = e.get("accept") or []
            shown_q = q
            break
    if shown_q and not crash:
        shown = show_mutations(shown_q, work)
        for q, e in zip(planned, rows):
            if q["suite"] == "h" and q["n"] == 12 and e.get("j1") == "answered":
                q = dict(q)
                q["accept"] = e.get("accept") or []
                src = os.path.join(work, "h12_j1-out.parquet")
                base = os.path.join(OUT, "mut")
                select = (
                    "SELECT * REPLACE (high_line_count + 1 AS high_line_count) "
                    f"FROM read_parquet('{src}')"
                )
                dest = os.path.join(base, "sum.parquet")
                duck(f"COPY ({select}) TO '{dest}' (FORMAT PARQUET)")
                wrapper = os.path.join(base, "copyzpq")
                with open(wrapper, "w") as f:
                    f.write("#!/bin/sh\n")
                    f.write("out=\n")
                    f.write('while [ $# -gt 0 ]; do if [ "$1" = "-o" ]; then out="$2"; shift; fi; shift; done\n')
                    f.write(f"cp '{dest}' \"$out\"\n")
                os.chmod(wrapper, 0o755)
                body = case(q, "j1", q["sql"], q["order"], q["accept"])
                body["id"] = "mut_sum"
                case_path = os.path.join(base, "sum.json")
                with open(case_path, "w") as f:
                    json.dump({"cases": [body]}, f)
                cmd = [CHECK, "--zpq", wrapper, "--duckdb", DUCK, "--python", PY,
                       "--work", os.path.join(base, "work-sum"), "--no-cache", "--cases", case_path]
                r = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
                reason = shown_reason(r.stdout + r.stderr)
                shown.append({"change": "sum", "query": "h 12", "result": reason})
                print(reason)
                break
        ledger["shown"] = shown
    os.makedirs(os.path.dirname(ledger_path), exist_ok=True)
    with open(ledger_path, "w") as f:
        json.dump(ledger, f, indent=2)
        f.write("\n")
    print(f"ledger {ledger_path} wrong={len(wrong)} crash={len(crash)} check_exit={code}")
    return 1 if wrong or crash else 0


def query_result(entry):
    if entry is None:
        return "absent"
    return " ".join(f"{key}={entry[key]}" for key in ("j1", "j16", "mem", "order") if key in entry)


def report_ledger(old, new):
    """Print each query whose recorded result changed."""
    oldq = {(q["suite"], q["n"]): q for q in old.get("queries", [])}
    newq = {(q["suite"], q["n"]): q for q in new.get("queries", [])}
    for key in sorted(set(oldq) | set(newq), key=lambda item: (item[0], item[1])):
        before, after = oldq.get(key), newq.get(key)
        if before == after:
            continue
        print(f"{key[0]} {key[1]}")
        print(f"  old {query_result(before)}")
        print(f"  new {query_result(after)}")
    old_shown = old.get("shown") or []
    new_shown = new.get("shown") or []
    for index in range(max(len(old_shown), len(new_shown))):
        before = old_shown[index] if index < len(old_shown) else None
        after = new_shown[index] if index < len(new_shown) else None
        if before == after:
            continue
        sample = after or before
        print(f"{sample.get('query', '?')} shown {sample.get('change', '?')}")
        print(f"  old {before.get('result') if before else 'absent'}")
        print(f"  new {after.get('result') if after else 'absent'}")
    for key in ("scale", "memory", "duckdb"):
        if old.get(key) != new.get(key):
            print(key)
            print(f"  old {old.get(key)}")
            print(f"  new {new.get(key)}")


def main():
    global DATA, OUT, CHECK, ZPQ, DUCK, PY
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("command", nargs="?", choices=["plan", "verify", "run"])
    mode.add_argument("--check", action="store_true", help="rerun and compare the committed ledger")
    parser.add_argument("--generate", action="store_true", help="regenerate the scale 0.1 Parquet inputs")
    parser.add_argument("--out", default=OUT)
    parser.add_argument("--data", default=DATA, help="directory containing h/ and ds/")
    parser.add_argument("--checker", default=CHECK)
    parser.add_argument("--zpq", default=ZPQ)
    parser.add_argument("--duckdb", default=DUCK)
    parser.add_argument("--python", default=PY)
    args = parser.parse_args()
    OUT = os.path.abspath(args.out)
    DATA = os.path.abspath(args.data)
    CHECK, ZPQ, DUCK, PY = args.checker, args.zpq, args.duckdb, args.python
    os.makedirs(OUT, exist_ok=True)
    if args.generate:
        generate()
    cmd = "--check" if args.check else args.command or "plan"
    if cmd == "plan":
        for q in load_planned():
            mark = "limit" if q["whole"] else "full"
            print(f"{q['suite']} {q['n']:3} {mark:5} order={len(q['order'])} "
                  f"added={len(q['added_order'] or [])} unchecked={q['unchecked']}")
        return
    if cmd == "verify":
        bad = verify(load_planned())
        print(f"{len(bad)} queries do not bind")
        return 1 if bad else 0
    if cmd == "run":
        planned = load_planned()
        bad = verify(planned)
        if bad:
            print(f"{len(bad)} queries do not bind", file=sys.stderr)
            return 1
        return judge(planned)
    if cmd == "--check":
        before = open(LEDGER, "rb").read()
        rerun = os.path.join(OUT, "tpc_ledger.json")
        planned = load_planned()
        bad = verify(planned)
        if bad:
            print(f"{len(bad)} queries do not bind", file=sys.stderr)
            return 1
        try:
            code = judge(planned, rerun) or 0
            produced = open(rerun, "rb").read()
        finally:
            # A failed check must keep failing. Put the committed file back
            # even when judge wrote it or raised before returning.
            current = open(LEDGER, "rb").read() if os.path.exists(LEDGER) else b""
            if current != before:
                with open(LEDGER, "wb") as f:
                    f.write(before)
        if before != produced:
            report_ledger(json.loads(before), json.loads(produced))
            print(rerun)
        if code or before != produced:
            return 1
        print("ledger identical")
        return 0
    print("use: plan | verify | run | --check", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main() or 0)
