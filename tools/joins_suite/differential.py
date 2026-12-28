#!/usr/bin/env python3
"""Randomized join differential: zpq against DuckDB 2.0.0 on generated tables. Off-tier; no gate runs it.

Each seed builds its own tables with DuckDB (deterministic: one thread, setseed) and its own queries, runs each query
through DuckDB (the oracle) and zpq, and classifies zpq's outcome as in the suite: correct, refused by name, refused
without a name, wrong, crash. A refusal is never a failure here; a wrong answer or a crash is.

Shapes (pick with --shapes; default all):
  inner, star, snow, left, semi, semidup, anti  integer keys across core join shapes
  derived      HAVING on one derived column, ORDER BY another, LIMIT/OFFSET
  nullpay      build columns NULL at 0-90%: in SELECT, GROUP BY, WHERE, a residual against the probe, LEFT misses
  strkey       string keys: empty, multibyte, shared prefixes, trailing spaces, case; inner, LEFT, IN, NOT IN
  composite    2-3 key columns of mixed types (INTEGER, VARCHAR, DATE) with NULL parts on both sides
  self         a table joined to itself: parent lookups, LEFT misses, same-named columns compared
  rows         row output with duplicate rows under ORDER BY, LIMIT and OFFSET, and DISTINCT
  exists       [NOT] EXISTS with NULLs on both sides, beside the matching [NOT] IN, also over a join of two tables and
               with a condition beside the key
  globfk       multi-file probe grouped by the FK, with varied row groups and result ordering
  late         ORDER BY ... LIMIT over a joined table of more than 16,384 rows, whose texts can wait for the last rows,
               with a few keys that are there twice and a third table that keeps one row of such a pair
  types        files of one table with INTEGER, BIGINT and UBIGINT, where some values have no place in a BIGINT
  fails        a join whose right-hand key fails for some rows (a division, a cast), beside other joins, EXISTS and IN
               that leave few rows or none, and a condition that can fail on a table with keys of two columns. Also the
               queries of `held` with a filter or a key that fails on either side, with and without LIMIT
  ors          an OR above inner and LEFT joins, whose branches speak of one table, of two or of all three
  held         [NOT] EXISTS with more conditions than the key, one or two of them, and counts over a LEFT JOIN, with far
               more rows on the right. The left ones are none to somewhat too many to be held in place of the right ones.
  few          lines, orders and customers, all with the tenant they belong to (a text, a small or a wide number, or two
               keys), in files of several kinds, also as CTEs with DISTINCT, IN, GROUP BY and window functions: the
               customers have to be joined after the orders
  asks         three to five tables, most of them joined by the same key, some with a filter: a table can be asked which
               rows of another one are needed at all, whichever comes first
  several      four to seven tables, of which one or two have several rows for each key: the joins with the others can
               go ahead of theirs, and then all rows come in the same order

`late`, `types`, `fails` and `held` run at 1, 2, 4 and 16 workers, and `ors`, `asks` and `several` at 1 and 4. `fails`,
`ors`, `held` and `asks` run with --scan-all too, unless rows of `asks` come in no order. All have to say the same, in
the same order, be it an answer or an error, also where DuckDB refuses the query. And `held` has to have such a plan,
unless it has an EXISTS or a left table of more than 9000 rows. Every third query of any shape also runs with 16 and 32
MB, with --explain too. It may be refused there, and nothing else. The queries of `asks` with wide texts always run so
and may not be refused: there is no room for their rows unless the table with the filter is asked first. No attempt in
their plan may hold all of them either.

Usage:
  python3 tools/joins_suite/differential.py --zpq zig-out/bin/zpq [--duckdb PATH] [--seeds 1-12] [--queries 40]
        [--shapes nullpay,strkey] [--dir DIR] [--json OUT] [--keep] [-v]

Tables go under --dir, else $ZPQ_TEST_PARQUET_DIR/joins-differential, and are removed afterwards unless --keep.
Exit status 1 when any query is wrong or crashes.
"""
import argparse, json, os, random, re, shutil, sys
from collections import Counter, defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402

STRS = ['', 'a', 'A', 'ab', 'abc', 'abd', 'a ', ' a', 'key', 'key0', 'key00', 'key000', 'key1', 'kéy', 'kéy0',
        'ключ', 'ключи', '日本', '日本語', 'ß', 'ss', 'é', 'é', 'emoji😀', 'emoji😀😀']  # é and é: NFC vs NFD
SHAPES = ['inner', 'star', 'snow', 'left', 'semi', 'semidup', 'anti', 'derived', 'nullpay', 'strkey', 'composite',
          'self', 'rows', 'exists', 'globfk', 'late', 'types',
          'fails', 'ors', 'held', 'few', 'asks', 'several']
JOBS = {'late': [1, 2, 4, 16], 'types': [1, 2, 4, 16], 'fails': [1, 2, 4, 16], 'ors': [1, 4],
        'held': [1, 2, 4, 16], 'few': [1, 4], 'asks': [1, 4], 'several': [1, 4]}
# What --explain has to say.
PLANS = {'held': r'with what comes by', 'few': r'(?s)inner join on [^"]*\border_u?id = u?id\b.*inner join on [^"]*\bcustomer_u?id = u?id\b'}
MET = 40000  # rows on the right in `held`: up to half as many can be held


def lit(s):
    return "'" + s.replace("'", "''") + "'"


def params(seed):
    r = random.Random(seed)
    lo = r.choice([0, -50, 1, 2147483647 - 400, 1 << 40, -2147483648])
    int32 = -2147483648 <= lo and lo + 400 <= 2147483647 and r.random() < 0.6  # drawn here so seeds keep their tables
    p = {'lo': lo, 'kt': None,
         'n': r.randint(200, 9000), 'nd': r.randint(5, 400), 'rg': r.choice([63, 64, 65, 100, 777, 1000, 4096]),
         'drg': r.choice([17, 64, 128, 500]), 'pfk': r.choice([0, 0.05, 0.3, 0.9]), 'hole': r.choice([2, 3, 7, 1000]),
         'ppay': r.choice([0, 0.05, 0.3, 0.6, 0.9]), 'ppart': r.choice([0, 0.1, 0.4]),
         'strs': r.sample(STRS, r.randint(6, len(STRS)))}
    # Drawn after all others, for the same reason.
    p |= {'many': r.randint(16500, 24000), 'twice': r.randint(1, 6), 'fits': r.random() < 0.3}
    p |= {'held': r.choice([0, 1, 63, 64, 65, 1023, 1024, 1025, 2500, 9000, MET // 2 - 1, MET // 2, MET // 2 + 1, MET]),
          'nulls': r.choice([0, 1, 2, 9]), 'met': r.choice([0.002, 0.1, 1])}
    p |= {'tenants': r.choice([1, 2, 5, 10, 100]), 'name': r.choice(['t', 't', 'an organization with a long name ']),
          'odd': r.choice(['', '', '7 THEN NULL', "7 THEN repeat('L', 100000)"]), 'cut': r.choice([2048, 100000]),
          'few': 'FORMAT PARQUET, ' + r.choice(['PARQUET_VERSION V1', 'PARQUET_VERSION V2', 'CODEC ZSTD']), 'by_zpq': r.random() < 0.4,
          'uid': r.choice(["md5(({})::VARCHAR)", "'ID-' || lpad(({})::VARCHAR, 7, '0')"])}
    if p['by_zpq']:  # nobody counted the values of these files, so what can be known is less
        p |= {'tenants': min(10, p['tenants']), 'odd': '' if 'L' in p['odd'] else p['odd']}
    # INTEGER only when every generated key fits: an FK spans lo - 3 .. lo + nd + 3, every other key lies inside that.
    fits = -2147483648 <= lo - 3 and lo + p['nd'] + 3 <= 2147483647
    p['kt'] = 'INTEGER' if int32 and fits else 'BIGINT'
    return p


def gen_sql(seed, p, T):
    lo, kt, n, nd, rg, drg = p['lo'], p['kt'], p['n'], p['nd'], p['rg'], p['drg']
    pfk, ppay, ppart, hole, many = p['pfk'], p['ppay'], p['ppart'], p['hole'], p['many']
    dom = p['strs']
    present = dom[: max(1, len(dom) * 2 // 3)]   # string-dim keys; the rest are probe-only misses
    allstr = 'list_value(' + ', '.join(lit(s) for s in dom) + ')'
    pres = 'list_value(' + ', '.join(lit(s) for s in present) + ')'
    c2 = ['', 'x', 'xé', 'y']
    c2l = 'list_value(' + ', '.join(lit(s) for s in c2) + ')'
    pq = f"(FORMAT PARQUET, ROW_GROUP_SIZE {drg})"
    nul = lambda pr, e: f"CASE WHEN random() < {pr} THEN NULL ELSE {e} END"
    # What the rows of a customer have in common.
    of = lambda i, odd='': (f"({i}) % {p['tenants']} AS small, ({i}) % 4 AS status, CASE WHEN ({i}) = {odd or '0 THEN NULL'} ELSE {lit(p['name'])} || small END AS tenant, "
                            "'st-' || status AS state, (hash(small) >> 1)::BIGINT AS wide, (hash(status) >> 1)::BIGINT AS wider")
    return f"""SET memory_limit='4GB'; SET threads=1; SELECT setseed({(seed % 97) / 100});
COPY (SELECT i AS id,
  {nul(pfk, f'({lo} + (random() * {nd + 6})::BIGINT - 3)')}::{kt} AS fk,
  {nul(pfk, f'({lo} + (random() * {nd + 6})::BIGINT - 3)')}::{kt} AS fk2,
  (random() * 10)::BIGINT AS q, (random() * 1000)::BIGINT AS v,
  {nul(0.2, '(random() * 50)::INTEGER')} AS x,
  (i % 7)::BIGINT AS dup,
  {nul(pfk, f'list_extract({allstr}, 1 + (random() * {len(dom)})::INTEGER % {len(dom)})')} AS sk,
  {nul(ppart, '(random() * 5)::INTEGER')} AS c1,
  {nul(ppart, f'list_extract({c2l}, 1 + (random() * 4)::INTEGER % 4)')} AS c2,
  {nul(ppart, "DATE '2024-01-01' + (random() * 3)::INTEGER")} AS c3,
  {nul(0.1, f'({lo} + (random() * {nd})::BIGINT)')}::{kt} AS ek
 FROM range(0, {n}) t(i)) TO '{T}/f.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE {rg});
COPY (SELECT * FROM read_parquet('{T}/f.parquet') WHERE id < {n // 4}) TO '{T}/glob_a.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 8192);
COPY (SELECT * FROM read_parquet('{T}/f.parquet') WHERE id >= {n // 4}) TO '{T}/glob_b.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 2048);
COPY (SELECT ({lo} + k)::{kt} AS pk, 'p' || k || repeat('ß', (k % 5)::INTEGER) AS name, (k % 4)::BIGINT AS grp,
  (k % 30)::INTEGER AS w, {nul(ppay, f'({lo} + ((k * 7) % {nd}))')}::{kt} AS nk,
  {nul(ppay, '(k % 13)::INTEGER')} AS pn, {nul(ppay, "'s' || (k % 6)")} AS ps,
  {nul(ppay, '((k % 50) * 1.25 - 20)::DECIMAL(9,2)')} AS pdec
 FROM range(0, {nd}) t(k) WHERE k % {hole} <> 1) TO '{T}/d.parquet' {pq};
COPY (SELECT * FROM read_parquet('{T}/d.parquet') LIMIT 10) TO '{T}/gdim.parquet' {pq};
COPY (SELECT ({lo} + (k % {max(nd // 2, 1)}))::{kt} AS dpk, (k % 3)::BIGINT AS dg FROM range(0, {nd * 2}) t(k)) TO '{T}/dup.parquet' {pq};
COPY (SELECT ({lo} + k)::{kt} AS pk3, 'z' || (k * 31 % 997) AS nm3, (k % 5)::BIGINT AS g3, {nul(ppay, '(k % 9)::INTEGER')} AS pn3
 FROM range(0, {nd}) t(k) WHERE k % 5 <> 2) TO '{T}/s.parquet' {pq};
COPY (SELECT list_extract({pres}, (k + 1)::INTEGER) AS spk, (k % 3)::BIGINT AS sg, {nul(ppay, '(k * 5 % 11)::INTEGER')} AS spn,
  'sv' || k AS snm FROM range(0, {len(present)}) t(k)) TO '{T}/ds.parquet' {pq};
COPY (SELECT c1, c2, c3, (row_number() OVER ())::BIGINT AS ca, {nul(ppay, '(c1 * 3 + length(c2))::INTEGER')} AS cpn FROM (
  SELECT a.c1, b.c2, DATE '2024-01-01' + c.d::INTEGER AS c3 FROM range(0, 5) a(c1), (SELECT unnest({c2l}) AS c2) b, range(0, 3) c(d)
  WHERE hash(a.c1, b.c2, c.d) % 4 <> 0
  UNION ALL SELECT NULL, 'x', DATE '2024-01-01' UNION ALL SELECT 1, NULL, DATE '2024-01-02' UNION ALL SELECT 2, 'y', NULL)
 ) TO '{T}/dc.parquet' {pq};
COPY (SELECT ({lo} + k)::{kt} AS eid, {nul(0.15, f'({lo} + (k * 3 % {nd + 3}))')}::{kt} AS boss, 'e' || (k % 17) AS ename,
  (k % 4)::BIGINT AS egrp, {nul(ppay, '(k * 37 % 100)::INTEGER')} AS esal FROM range(0, {nd}) t(k)) TO '{T}/e.parquet' {pq};
COPY (SELECT i AS id, (CASE WHEN i % 2 = 0 THEN random() * 40 ELSE random() * {many} END)::BIGINT AS pk,
  (random() * 100)::BIGINT AS v, 1 + (i * 7) % 180000 AS tk, 'text ' || (i * 7919) % 60000 AS txt FROM range(0, 200000) t(i))
  TO '{T}/big.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 50000);
COPY (SELECT k, 'n' || k || '-' || copy AS name, (k + copy) % 9 AS place, (k * 11) % 1000 AS owes FROM (
  SELECT k, 0 AS copy FROM range(0, {many}) t(k) UNION ALL SELECT k * 3, 1 FROM range(0, {p['twice']}) t(k)))
  TO '{T}/many.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 6000);
COPY (SELECT k, 'w' || k % 2 AS name, k % 3 AS g FROM range(0, 9) t(k)) TO '{T}/places.parquet' (FORMAT PARQUET);
COPY (SELECT (1 + i)::INTEGER AS v, (1 + i % 5)::INTEGER AS k, (i % 100)::INTEGER AS n FROM range(0, 100000) t(i))
  TO '{T}/t_a.parquet' (FORMAT PARQUET);
COPY (SELECT 100001 + i AS v, 1 + i % 5 AS k, i % 100 AS n FROM range(0, 60000) t(i)) TO '{T}/t_b.parquet' (FORMAT PARQUET);
COPY (SELECT 160001 + i AS v, CASE WHEN i % 7 = 0 THEN 1 ELSE 500 END AS k,
  (CASE WHEN i % 7 = 0 OR {p['fits']} THEN i::HUGEINT ELSE 18446744073709551615 END)::UBIGINT AS n FROM range(0, 20000) t(i))
  TO '{T}/t_c.parquet' (FORMAT PARQUET);
COPY (SELECT unnest([1, 2, 3, 4, 5, 500, NULL])::BIGINT AS k, unnest([1, 1, 1, 1, 1, 2, 1]) AS g) TO '{T}/few.parquet' (FORMAT PARQUET);
COPY (SELECT i AS id, CASE WHEN i % 97 < {p['nulls']} THEN NULL ELSE (random() * 3000)::BIGINT END AS k,
  CASE WHEN i < {p['nulls']} THEN NULL ELSE (i * 7919) % 65537 END AS u, CASE WHEN i % 89 < {p['nulls']} THEN NULL ELSE 't' || (i % 500) END AS t,
  't' || i AS ut, {nul(0.2, '(random() * 3)::INTEGER')} AS s, i % 5 AS g FROM range(0, {max(p['held'], 1)}) t(i) WHERE {p['held']} > 0)
  TO '{T}/held.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 2048);
COPY (SELECT {nul(0.05, f"CASE WHEN random() < {p['met']} THEN (random() * 3000)::BIGINT ELSE 90000 + i END")} AS k,
  {nul(0.05, "'t' || (random() * 600 / {})::BIGINT".format(p['met']))} AS t, {nul(0.2, '(random() * 3)::INTEGER')} AS s,
  {nul(0.3, "'v' || i")} AS v, repeat('p', 260) || i AS pad, i AS n FROM range(0, {MET}) t(i)) TO '{T}/met.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 10000);
COPY (SELECT i AS id, i % 6000 AS order_id, {p['uid'].format('order_id')} AS order_uid, i % 100 AS amount, {of('(i % 6000) % 3000')} FROM range(0, 12000) t(i))
  TO '{T}/lines.parquet' ({p['few']}, ROW_GROUP_SIZE 5000);
COPY (SELECT i AS id, i % 3000 AS customer_id, {p['uid'].format('i')} AS uid, {p['uid'].format('customer_id')} AS customer_uid, {of('i % 3000')}
  FROM range(0, 6000) t(i)) TO '{T}/orders.parquet' ({p['few']}, ROW_GROUP_SIZE {p['cut']});
COPY (SELECT i AS id, {p['uid'].format('i')} AS uid, {of('i', p['odd'])}, {nul(0.1, 'i % 7')} AS kind FROM range(0, 3000) t(i))
  TO '{T}/customers.parquet' ({p['few']}, ROW_GROUP_SIZE {p['cut']});
"""


def queries(seed, p, T, count, shapes):
    r = random.Random(seed * 7919 + 1)
    F, D, DU, S, DS, DC, E, GD = (f"'{T}/{x}.parquet'" for x in ('f', 'd', 'dup', 's', 'ds', 'dc', 'e', 'gdim'))
    pf = ['', 'f.q > 4', 'f.x IS NOT NULL', 'f.v < 300', 'f.id % 64 = 63', 'f.q <> 3 AND f.v > 100']
    lim = lambda: r.choice([1, 3, 7, 50, 100000])
    out = []
    for i in range(count):
        shape = r.choice(shapes)
        w = [c for c in [r.choice(pf)] if c]
        wh = lambda: (' WHERE ' + ' AND '.join(w)) if w else ''
        if shape == 'globfk':
            keys = r.choice(['f.fk', 'd.pk', 'f.fk, d.grp'])
            order = ', '.join(k + ' NULLS FIRST' for k in keys.split(', '))
            having = r.choice(['', ' HAVING count(*) > 1'])
            sql = (f"SELECT {keys}, count(*) AS n, sum(f.v) AS sv FROM '{T}/glob_*.parquet' f "
                   f"JOIN '{T}/gdim.parquet' d ON f.fk = d.pk{wh()} GROUP BY {keys}{having} "
                   f"ORDER BY n DESC, {order} LIMIT {lim()} OFFSET {r.randint(0, 3)}")
        elif shape in ('inner', 'star', 'snow', 'left', 'semi', 'semidup', 'anti'):
            if shape == 'inner': frm = f'{F} f, {D} d'; w.append('f.fk = d.pk')
            elif shape == 'star': frm = f'{F} f, {D} d, {S} s'; w += ['f.fk = d.pk', 'f.fk2 = s.pk3']
            elif shape == 'snow': frm = f'{F} f, {D} d, {S} s'; w += ['f.fk = d.pk', 'd.nk = s.pk3']
            elif shape == 'left': frm = f'{F} f LEFT JOIN {D} d ON f.fk = d.pk'
            elif shape == 'semi': frm = f'{F} f'; w.append(f"f.fk IN (SELECT pk FROM {D} WHERE grp {r.choice(['<', '<>', '>='])} {r.randint(0, 3)})")
            elif shape == 'semidup': frm = f'{F} f'; w.append(f"f.fk2 IN (SELECT dpk FROM {DU}{r.choice(['', ' WHERE dg = 1'])})")
            else: frm = f'{F} f'; w.append(f'f.fk NOT IN (SELECT pk FROM {D} WHERE grp = 1)')
            if shape in ('inner', 'star', 'snow') and r.random() < 0.4:
                w.append(r.choice(['(d.grp = 1 OR f.q = 2)', 'd.w > f.x', 'd.w < 20']))
            if shape == 'snow' and r.random() < 0.6:
                sql = (f'SELECT d.nk, s.nm3, count(*) AS n, sum(f.v) AS sv FROM {frm}{wh()} GROUP BY d.nk, s.nm3 '
                       f'ORDER BY n DESC, d.nk NULLS FIRST, s.nm3 NULLS FIRST LIMIT {lim()}')
            elif shape in ('inner', 'star', 'left') and r.random() < 0.5:
                sql = f'SELECT d.grp, count(*) AS n, sum(f.v) AS sv FROM {frm}{wh()} GROUP BY d.grp ORDER BY d.grp NULLS FIRST'
            else:
                sql = f'SELECT count(*) AS n, sum(f.v) AS sv, min(f.id) AS lo, max(f.id) AS hi FROM {frm}{wh()}'
        elif shape == 'derived':
            frm, keys = r.choice([(f'{F} f, {D} d', ['f.fk', 'd.grp']), (f'{F} f, {D} d', ['d.grp']),
                                  (f'{F} f, {D} d, {S} s', ['d.nk', 's.g3']), (f'{F} f LEFT JOIN {D} d ON f.fk = d.pk', ['f.fk', 'd.w'])])
            if 'LEFT' not in frm:
                w += ['f.fk = d.pk'] + (['d.nk = s.pk3'] if 's.g3' in keys else [])
            k = ', '.join(keys); kn = ', '.join(x + ' NULLS FIRST' for x in keys)
            tail = r.choice([f'HAVING sum(f.v) - count(*) > {r.choice([100, 3000])} ORDER BY m DESC, {kn} LIMIT {lim()}',
                             f'HAVING sum(f.v) / count(*) < 500 ORDER BY kk DESC, {kn} LIMIT {lim()} OFFSET {r.randint(0, 3)}',
                             f'ORDER BY m DESC, {kn} LIMIT {lim()}',
                             f'HAVING count(*) > 2 ORDER BY {kn} LIMIT {lim()} OFFSET {r.randint(1, 4)}'])
            sql = f'SELECT {k}, sum(f.v) / count(*) AS m, sum(f.v) - count(*) AS kk, count(*) AS n FROM {frm}{wh()} GROUP BY {k} {tail}'
        elif shape == 'nullpay':
            left = r.random() < 0.35
            frm = f'{F} f LEFT JOIN {D} d ON f.fk = d.pk' if left else f'{F} f, {D} d'
            if not left: w.append('f.fk = d.pk')
            col = r.choice(['d.pn', 'd.ps', 'd.pdec'])
            form = r.choice(['group', 'agg', 'filter', 'residual', 'count', 'snow'])
            if form == 'group':
                sql = f'SELECT {col}, count(*) AS n, sum(f.v) AS sv FROM {frm}{wh()} GROUP BY {col} ORDER BY {col} NULLS FIRST'
            elif form == 'agg':
                agg = 'min(d.ps), max(d.ps)' if col == 'd.ps' else f'sum({col}), min({col}), max({col}), avg({col})'
                sql = f'SELECT count(*) AS n, {agg} FROM {frm}{wh()}'
            elif form == 'filter':
                cond = r.choice({'d.pn': ['d.pn > 5', 'd.pn IS NULL', 'd.pn IS NOT NULL', 'd.pn IN (1, 2, 3)', 'NOT (d.pn = 4)'],
                                 'd.ps': ["d.ps = 's2'", 'd.ps IS NULL', "d.ps <> 's1'", "d.ps LIKE 's%'"],
                                 'd.pdec': ['d.pdec > 0', 'd.pdec IS NULL', 'd.pdec BETWEEN -5 AND 5']}[col])
                w.append(cond)
                sql = f'SELECT d.grp, count(*) AS n, sum(f.v) AS sv FROM {frm}{wh()} GROUP BY d.grp ORDER BY d.grp NULLS FIRST'
            elif form == 'residual':
                w.append(r.choice(['f.x > d.pn', 'f.x = d.pn OR f.q = 1', 'f.q < d.pn', 'NOT (f.x < d.pn)']))
                sql = f'SELECT count(*) AS n, sum(f.v) AS sv FROM {frm}{wh()}'
            elif form == 'count':
                sql = f'SELECT count(*) AS n, count({col}) AS nn, count(d.pk) AS matched, count(d.name) AS named FROM {frm}{wh()}'
            else:
                frm = f'{F} f, {D} d, {S} s'
                w = [c for c in w if not c.startswith('f.fk = ')] + ['f.fk = d.pk', 'd.nk = s.pk3']
                sql = f'SELECT s.pn3, count(*) AS n, sum(f.v) AS sv FROM {frm}{wh()} GROUP BY s.pn3 ORDER BY s.pn3 NULLS FIRST'
        elif shape == 'strkey':
            form = r.choice(['inner', 'left', 'in', 'notin', 'group', 'like'])
            if form == 'inner':
                sql = f'SELECT ds.sg, count(*) AS n, sum(f.v) AS sv FROM {F} f JOIN {DS} ds ON f.sk = ds.spk{wh()} GROUP BY ds.sg ORDER BY ds.sg'
            elif form == 'left':
                sql = (f'SELECT count(*) AS n, count(ds.spk) AS matched, count(ds.spn) AS nn, sum(ds.spn) AS s '
                       f'FROM {F} f LEFT JOIN {DS} ds ON f.sk = ds.spk{wh()}')
            elif form == 'in':
                w.append(f"f.sk IN (SELECT spk FROM {DS} WHERE sg {r.choice(['=', '<>'])} {r.randint(0, 2)})")
                sql = f'SELECT count(*) AS n, sum(f.v) AS sv FROM {F} f{wh()}'
            elif form == 'notin':
                w.append(f'f.sk NOT IN (SELECT spk FROM {DS})')
                sql = f'SELECT count(*) AS n, sum(f.v) AS sv FROM {F} f{wh()}'
            elif form == 'group':
                sql = (f'SELECT ds.spk, ds.snm, count(*) AS n FROM {F} f JOIN {DS} ds ON f.sk = ds.spk{wh()} '
                       f'GROUP BY ds.spk, ds.snm ORDER BY ds.spk, ds.snm')
            else:
                w.append(r.choice(["ds.spk LIKE 'key%'", "ds.spk = ''", "length(ds.spk) > 2", "ds.spk > 'k'"]))
                sql = f'SELECT count(*) AS n, sum(f.v) AS sv FROM {F} f JOIN {DS} ds ON f.sk = ds.spk{wh()}'
        elif shape == 'composite':
            on = ['f.c1 = dc.c1', 'f.c2 = dc.c2'] + (['f.c3 = dc.c3'] if r.random() < 0.6 else [])
            r.shuffle(on)
            form = r.choice(['inner', 'inner-where', 'left', 'group', 'exists'])
            if form == 'inner':
                sql = f"SELECT count(*) AS n, sum(f.v) AS sv, sum(dc.ca) AS sa FROM {F} f JOIN {DC} dc ON {' AND '.join(on)}{wh()}"
            elif form == 'inner-where':
                frm = f'{F} f, {DC} dc'; w += on
                sql = f'SELECT dc.c1, count(*) AS n, sum(dc.cpn) AS sp FROM {frm}{wh()} GROUP BY dc.c1 ORDER BY dc.c1 NULLS FIRST'
            elif form == 'left':
                sql = (f"SELECT count(*) AS n, count(dc.ca) AS matched, count(dc.cpn) AS nn FROM {F} f LEFT JOIN {DC} dc "
                       f"ON {' AND '.join(on)}{wh()}")
            elif form == 'group':
                sql = (f"SELECT dc.c2, dc.c3, count(*) AS n FROM {F} f JOIN {DC} dc ON {' AND '.join(on)}{wh()} "
                       f"GROUP BY dc.c2, dc.c3 ORDER BY dc.c2 NULLS FIRST, dc.c3 NULLS FIRST")
            else:
                w.append(f"{r.choice(['', 'NOT '])}EXISTS (SELECT 1 FROM {DC} dc WHERE {' AND '.join(on)})")
                sql = f'SELECT count(*) AS n, sum(f.v) AS sv FROM {F} f{wh()}'
        elif shape == 'self':
            form = r.choice(['parent-group', 'parent-left', 'compare', 'rows', 'two-level', 'both-copies', 'role', 'role-rows', 'name-in-both'])
            if form == 'parent-group':
                sql = f'SELECT m.egrp, count(*) AS n FROM {E} e JOIN {E} m ON e.boss = m.eid GROUP BY m.egrp ORDER BY m.egrp'
            elif form == 'parent-left':
                sql = f'SELECT count(*) AS n, count(m.eid) AS with_boss, count(m.esal) AS boss_sal FROM {E} e LEFT JOIN {E} m ON e.boss = m.eid'
            elif form == 'compare':
                sql = (f"SELECT count(*) AS n FROM {E} e JOIN {E} m ON e.boss = m.eid "
                       f"WHERE {r.choice(['e.esal > m.esal', 'e.egrp = m.egrp', 'e.ename <> m.ename', 'e.esal IS NULL OR m.esal IS NULL'])}")
            elif form == 'rows':
                sql = (f'SELECT e.ename, m.ename AS boss_name FROM {E} e LEFT JOIN {E} m ON e.boss = m.eid '
                       f'ORDER BY e.ename, boss_name NULLS FIRST LIMIT {lim()}')
            elif form == 'both-copies':   # each copy's column beside the other's: a reference bound to the wrong copy shows
                sql = (f'SELECT e.egrp, m.egrp AS boss_grp, e.ename, m.ename AS boss_name, count(*) AS n FROM {E} e JOIN {E} m ON e.boss = m.eid '
                       f'GROUP BY e.egrp, m.egrp, e.ename, m.ename ORDER BY 1, 2, 3, 4 LIMIT {lim()}')
            elif form == 'role':   # one dimension in two roles
                cmp = r.choice(['a.w < b.w', 'a.grp = b.grp', 'a.name <> b.name', 'a.w + b.w > 20'])
                sql = (f'SELECT a.grp AS ag, b.grp AS bg, count(*) AS n, sum(a.w - b.w) AS dw FROM {F} f JOIN {D} a ON f.fk = a.pk '
                       f'JOIN {D} b ON f.fk2 = b.pk WHERE {cmp} GROUP BY a.grp, b.grp ORDER BY ag, bg')
            elif form == 'role-rows':
                sql = (f'SELECT a.grp, b.grp AS bg, b.name AS bn FROM {F} f JOIN {D} a ON f.fk = a.pk JOIN {D} b ON f.fk2 = b.pk{wh()} '
                       f'ORDER BY a.grp, b.grp, b.name, a.w LIMIT {lim()} OFFSET {r.choice([0, 3, 30])}')
            elif form == 'name-in-both':   # the probe's column and a build's of one name (the probe is the larger file)
                sql = (f'SELECT x.grp, count(*) AS n, sum(x.w) AS big, sum(y.w) AS small FROM {D} x JOIN {GD} y ON x.grp = y.pk '
                       f"WHERE {r.choice(['x.w <> y.w', 'x.name > y.name', 'x.grp = y.grp OR x.w > 3'])} GROUP BY x.grp ORDER BY x.grp")
            else:
                sql = (f'SELECT g.egrp, count(*) AS n FROM {E} e JOIN {E} m ON e.boss = m.eid JOIN {E} g ON m.boss = g.eid '
                       f'GROUP BY g.egrp ORDER BY g.egrp')
        elif shape == 'rows':
            form = r.choice(['probe-cols', 'build-cols', 'distinct', 'left', 'semi', 'group-offset',
                             'hidden-order', 'anti', 'expr', 'unordered', 'star', 'strings', 'alias'])
            frm = f'{F} f JOIN {D} d ON f.fk = d.pk'
            L, O = lim(), r.choice([0, 0, 1, 5, 40])
            if form == 'probe-cols':
                sql = f'SELECT f.dup, f.q FROM {frm}{wh()} ORDER BY f.dup, f.q LIMIT {L} OFFSET {O}'
            elif form == 'build-cols':
                sql = f'SELECT f.dup, d.grp, d.ps FROM {frm}{wh()} ORDER BY f.dup, d.grp, d.ps NULLS FIRST LIMIT {L} OFFSET {O}'
            elif form == 'distinct':
                sql = f'SELECT DISTINCT f.dup, d.grp FROM {frm}{wh()} ORDER BY f.dup, d.grp'
            elif form == 'left':
                sql = (f'SELECT f.dup, d.w FROM {F} f LEFT JOIN {D} d ON f.fk = d.pk{wh()} '
                       f'ORDER BY f.dup, d.w NULLS FIRST LIMIT {L} OFFSET {O}')
            elif form == 'semi':
                w.append(f'f.fk IN (SELECT pk FROM {D} WHERE grp = {r.randint(0, 3)})')
                sql = f'SELECT f.dup, f.q FROM {F} f{wh()} ORDER BY f.dup, f.q LIMIT {L} OFFSET {O}'
            elif form == 'hidden-order':   # ranked by a column the rows do not show
                sql = f'SELECT f.dup, d.grp FROM {frm}{wh()} ORDER BY f.q {r.choice(["", "DESC"])}, f.dup, d.grp LIMIT {L} OFFSET {O}'
            elif form == 'anti':
                w.append(r.choice([f'f.fk NOT IN (SELECT pk FROM {D} WHERE grp = {r.randint(0, 3)})',
                                   f'NOT EXISTS (SELECT 1 FROM {D} d WHERE d.pk = f.fk AND d.grp <> {r.randint(0, 3)})']))
                sql = f'SELECT f.dup, f.q FROM {F} f{wh()} ORDER BY f.dup, f.q LIMIT {L} OFFSET {O}'
            elif form == 'expr':
                sql = f'SELECT f.dup + 1 AS a, d.grp * 2 AS b, upper(d.name) AS nm FROM {frm}{wh()} ORDER BY a, b DESC, nm LIMIT {L} OFFSET {O}'
            elif form == 'unordered':   # no ORDER BY: the whole multiset
                sql = f'SELECT f.dup, d.grp, f.q FROM {frm}{wh()}'
            elif form == 'star':
                w += ['f.fk = d.pk', 'f.fk2 = s.pk3']
                sql = f'SELECT f.dup, d.grp, s.g3 FROM {F} f, {D} d, {S} s{wh()} ORDER BY 1, 2, 3 LIMIT {L} OFFSET {O}'
            elif form == 'alias':   # an alias named as a column of the probe, the build or the key: bare it is the item, qualified the column
                name = r.choice(['dup', 'grp', 'pk', 'fk'])
                item = r.choice(['f.q', 'f.id % 5'])
                alias = r.choice([name, f'"{name}"', f'"{name.capitalize()}"'])
                by = r.choice([name, f'"{name}"', name.upper(), ('f.' if name in ('dup', 'fk') else 'd.') + name])
                sql = (f"SELECT {item} AS {alias}, d.w FROM {frm}{wh()} ORDER BY {by} {r.choice(['', 'DESC'])}, f.id LIMIT {L} OFFSET {O}")
            elif form == 'strings':   # a build's strings under a LIMIT, which are fetched after the cut
                sql = f'SELECT f.dup, d.name FROM {frm}{wh()} ORDER BY f.dup, d.name LIMIT {L} OFFSET {O}'
            else:
                sql = f'SELECT d.grp, f.dup, count(*) AS n FROM {frm}{wh()} GROUP BY d.grp, f.dup ORDER BY n, d.grp, f.dup LIMIT {L} OFFSET {O}'
        elif shape == 'late':
            frm = f"'{T}/big.parquet' b JOIN '{T}/many.parquet' m ON b.pk = m.k JOIN '{T}/places.parquet' w ON m.place = w.k"
            only = r.choice(['', " WHERE w.name = 'w0'", ' WHERE w.g = 1', ' WHERE w.g < 2 AND b.v > 20', ' WHERE m.owes < 900 AND w.g <> 0'])
            more = r.choice(['', ', m.owes', ', w.name AS place_name'])
            tail = f'LIMIT {r.choice([1, 5, 10, 40])} OFFSET {r.choice([0, 0, 3])}'
            if r.random() < 0.6:
                sql = (f"SELECT m.k, m.place, m.name{more}, sum(b.v) AS total FROM {frm}{only} "
                       f"GROUP BY m.k, m.place, m.name{more.replace(' AS place_name', '')} "
                       f"ORDER BY {r.choice(['total DESC, m.k', 'm.k', 'm.k DESC'])}, m.place {tail}")
            else:
                sql = (f"SELECT b.id, m.k, m.name{more} FROM {frm}{only} "
                       f"ORDER BY {r.choice(['m.k, b.id', 'b.v DESC, b.id', 'b.id'])}, m.place {tail}")
        elif shape == 'types':
            O, C = f"'{T}/t_*.parquet'", f"'{T}/few.parquet'"
            g = r.choice(['c.g = 1', 'c.g = 2', 'c.g < 3', 'c.k < 4'])
            sql = 'SELECT count(*) AS n, sum(o.n) AS s FROM ' + r.choice([
                f"'{T}/big.parquet' l JOIN {O} o ON l.tk = o.v JOIN {C} c ON c.k = o.k WHERE {g}",
                f'{O} o JOIN {C} c ON c.k = o.k WHERE {g}',
                f'{O} o WHERE o.k IN (SELECT k FROM {C} c WHERE {g})',
                f"{O} o WHERE {r.choice(['', 'NOT '])}EXISTS (SELECT 1 FROM {C} c WHERE c.k = o.k AND {g})",
                f"'{T}/big.parquet' l LEFT JOIN {O} o ON l.tk = o.v AND o.k IN (SELECT k FROM {C} c WHERE {g})",
            ])
        elif shape == 'fails' and r.random() < 0.5:
            # What is held in place of the right side is read to its end, and a LIMIT may never come to the row that fails.
            H, M = f"'{T}/held.parquet'", f"'{T}/met.parquet'"
            def bad(c, rows):
                at = r.choice([0, rows // 2, rows - 1, 10 ** 6])   # the last one is no row
                return r.choice([f'1 // ({c} - {at}) < 9', f"CAST(CASE WHEN {c} = {at} THEN 'none' ELSE '1' END AS BIGINT) > 0"])
            where = r.choice(['left', 'left', 'right', 'rights', 'both', 'key'])
            lefts = [bad('h.id', max(p['held'], 1)) if where in ('left', 'both') else r.choice(['h.id >= 0', 'h.g < 3'])]
            ons = [bad('m.n', MET) if where in ('rights', 'both') or where == 'right' and n == 0 else 'm.n % 3 < 2' for n in range(2)]
            key = r.choice(['m.k + 0 // (m.n - 7) = h.{0}', 'm.k = h.{0} + 0 // (h.id - 7)']) if where == 'key' else 'm.k = h.{0}'
            if r.random() < 0.6:
                lefts += [f"{r.choice(['', 'NOT '])}EXISTS (SELECT 1 FROM {M} m WHERE {key.format('k')} AND m.s <> h.s AND {on})"
                          for on in ons[:1 if where == 'right' else r.choice([1, 2])]]
                sql = f"SELECT h.id, h.k FROM {H} h WHERE {' AND '.join(lefts)}{r.choice(['', ' ORDER BY h.id DESC'])}"
            else:
                sql = (f"SELECT h.u, count(m.v) AS n FROM {H} h LEFT JOIN {M} m ON {key.format('u')} AND {ons[0]} "
                       f"WHERE {lefts[0]} GROUP BY h.u ORDER BY h.u")
            sql += r.choice(['', ' LIMIT 1', ' LIMIT 20'])
        elif shape == 'fails':
            # The keys of the last table that is asked have a partner for few rows or none.
            few = r.choice(['g3 = 1', 'g3 < 3', 'pk3 < 0', f"pk3 > {p['lo'] + p['nd'] // 2}"])
            last = r.choice([
                f'JOIN (SELECT * FROM {S} WHERE {few}) s ON f.fk2 = s.pk3 AND f.q = s.g3',
                f'JOIN (SELECT * FROM {S} WHERE {few}) s ON f.q = s.pk3 AND f.dup = s.g3',   # hardly ever has a partner
                f'JOIN (SELECT * FROM {S} WHERE {few}) s ON f.q = s.pk3',
                f'WHERE EXISTS (SELECT 1 FROM {S} s WHERE f.q = s.pk3 AND f.dup = s.g3)',
                f'WHERE f.q IN (SELECT pk3 FROM {S})',
                f'JOIN (SELECT * FROM {S} WHERE {few}) s ON f.fk2 = s.pk3',
                f'WHERE EXISTS (SELECT 1 FROM {S} s WHERE f.fk2 = s.pk3 AND f.q = s.g3 AND {few})',
                f'WHERE f.fk2 IN (SELECT pk3 FROM {S} WHERE {few})',
            ])
            zero = r.choice([0, 6, 99])   # some row has 0, most tables have 6, none has 99
            key = r.choice([f'd.pk + 0 // (d.w - {zero})', f"CAST(CASE WHEN d.w = {zero} THEN 'none' ELSE d.pk::VARCHAR END AS BIGINT)"])
            join = r.choice(['JOIN', 'LEFT JOIN'])
            sql = f'SELECT count(*) AS n, sum(f.v) AS sv FROM {F} f ' + r.choice([
                f'{join} {D} d ON f.fk = {key} {last}',
                f'{join} {D} d ON f.fk = {key} {last}',
                f'JOIN (SELECT * FROM {D} WHERE grp > {r.randint(0, 3)}) e ON f.fk = e.pk AND f.q = e.grp '
                f'JOIN {D} d ON e.pk = {key} WHERE 1 // (e.w - {r.choice([6, 99])}) < 9',
            ])
        elif shape == 'ors':
            about = {'f': ['f.q < 4', 'f.q = 7', 'f.x IS NULL', 'f.v > 500', 'f.id % 3 = 1'],
                     'd': ['d.grp = 1', 'd.grp IN (0, 3)', 'd.pn IS NULL', 'd.w > 12', "d.ps <> 's1'"],
                     's': ['s.g3 = 2', 's.pn3 IS NULL', 's.g3 < 2', "s.nm3 LIKE 'z1%'"],
                     'all': ['f.x < d.w', 'd.grp <> s.g3', 'f.q = s.g3', '1 // (d.w + 1) < f.q']}
            branch = lambda: ' AND '.join(r.choice(about[t]) for t in r.choice(
                [['f', 'd'], ['d', 's'], ['f', 'd', 's'], ['f', 'd', 's'], ['f', 'f', 's'], ['d'], ['f', 'd', 'all'], ['all']]))
            ors = ' OR '.join(f'({branch()})' for _ in range(r.randint(2, 4)))
            kind = lambda: r.choice(['JOIN', 'JOIN', 'LEFT JOIN'])
            what, tail = r.choice([('count(*) AS n, sum(f.v) AS sv', ''), ('f.id, d.pk, s.pk3', f' ORDER BY f.id, d.pk, s.pk3 LIMIT {lim()}'),
                                   ('d.grp, count(*) AS n', ' GROUP BY d.grp ORDER BY d.grp')])
            key = r.choice(['d.pk', 'd.pk', 'd.pk + 0 // (d.w - 6)'])
            sql = (f"SELECT {what} FROM {F} f {kind()} {D} d ON f.fk = {key} {kind()} {S} s ON {r.choice(['f.fk2', 'd.nk'])} = s.pk3 "
                   f"WHERE {r.choice(['', 'f.q <> 5 AND '])}({ors}){tail}")
        elif shape == 'asks' and r.random() < 0.3:
            # The texts of `m` have no room in 16 MB unless `c` is asked first, and `o` goes by the same key as `m`.
            M, C, O = (f"'{T}/{t}.parquet'" for t in ('met', 'customers', 'big'))
            only = r.choice(['c.id % 100 = 3', "CAST(c.id AS VARCHAR) LIKE '1_'", 'c.id < 9', 'c.kind = 3 AND c.id < 99'])
            o = f"(SELECT * FROM {O} o WHERE {r.choice(['o.id % 10 < 9', 'o.id > 5'])})" if r.random() < 0.5 else O
            tables = [f'JOIN {M} m ON m.n = b.id', f'JOIN (SELECT * FROM {C} c WHERE {only}) c ON c.id = m.k', f'JOIN {o} o ON o.id = b.id']
            if r.random() < 0.3: w.append('m.s < 3')
            w = [c for c in w if not c.startswith('f.')]
            if r.random() < 0.5: tables = [tables[0], tables[2], tables[1]]
            what, tail = 'count(*) AS n, sum(c.id) AS s, max(length(m.pad)) AS p, sum(o.id) AS o', ''
            if r.random() < 0.4:   # the counts are looked for in a read of its own, that has all joins too
                what, tail = 'b.txt, count(*) AS n', ' GROUP BY b.txt ORDER BY n DESC, b.txt LIMIT 10'
                tables = [t.replace('c.id = m.k', "c.id = m.k AND m.pad <> CAST(c.id AS VARCHAR)") for t in tables]
            sql = f"SELECT {what} FROM '{T}/big.parquet' b {' '.join(tables)}{wh()}{tail}"
        elif shape == 'asks':
            about = {'d': (D, 'pk', ['d.grp = 1', 'd.w < 9', 'd.pn > 5']), 's': (S, 'pk3', ['s.g3 < 2', "s.nm3 LIKE 'z1%'"]),
                     'u': (DU, 'dpk', ['u.dg = 1']), 'e': (E, 'eid', ['e.egrp <> 2', 'e.esal > 60'])}
            frm, by, names = f'{F} f', ['f.fk', 'f.fk', 'f.fk', 'f.fk2'], r.sample(sorted(about), r.randint(2, 4))
            for t in names:
                file, key, filters = about[t]
                own = f"{t}.{key}{r.choice(['', '', '', '', ' + 0'])}"
                more = r.choice(['', '', '', '', f' AND {t}.{key} <> f.ek'])
                only = r.choice(['', '', 'inside', 'above'])
                if only == 'inside': file = f'(SELECT * FROM {file} {t} WHERE {r.choice(filters)})'
                if only == 'above': w.append(r.choice(filters))
                frm += f" {r.choice(['JOIN'] * 5 + ['LEFT JOIN'])} {file} {t} ON {r.choice(by)} = {own}{more}"
                by += [f'{t}.{key}'] + {'d': ['d.nk'], 'e': ['e.boss']}.get(t, [])
            keys = ', '.join(f'{t}.{about[t][1]}' for t in names)
            what, tail = r.choice([('count(*) AS n, sum(f.v) AS sv, min(f.id) AS lo', ''), (f'f.id, {keys}', ''),
                                   (f'f.id, {keys}', f' ORDER BY f.id, {keys} LIMIT {lim()}'),
                                   (f'{names[0]}.{about[names[0]][1]} AS k, count(*) AS n', ' GROUP BY 1 ORDER BY 1 NULLS FIRST')])
            sql = f'SELECT {what} FROM {frm}{wh()}{tail}'
        elif shape == 'few':
            L, O, C = (f"'{T}/{t}.parquet'" for t in ('lines', 'orders', 'customers'))
            ks = r.choice([['tenant'], ['tenant'], ['wide'], ['small'], ['tenant', 'state'], ['wide', 'wider'], ['tenant', 'wider']])
            k, columns = ks[0], 'tenant, state, wide, wider, small'
            same = lambda a, b: ''.join(f' AND {a}.{k} = {b}.{k}' for k in ks)
            # Of zpq's files it's only known what room a column has, and that's not enough to tell of what is made from customers.
            ways = lambda t, own, n: r.choice([
                f'SELECT * FROM {t}', f'SELECT * FROM {t} WHERE id % 9 <> 1', f'SELECT DISTINCT id, uid, {own}, {columns} FROM {t}',
                f'SELECT id, uid, {own}, {columns}, count(*) AS n FROM {t} GROUP BY id, uid, {own}, {columns}',
                f'SELECT *, row_number() OVER (PARTITION BY {k} ORDER BY id) AS n FROM {t}',
                f'SELECT * FROM {t} WHERE id IN (SELECT {n} FROM {O if n == "customer_id" else L} WHERE small < 4)',
                # Counted as twice its rows, so with orders it may as well be several rows for each id.
                f'SELECT * FROM {t} WHERE id < 300' + (f' UNION ALL SELECT * FROM {t} WHERE id >= 300' if t == C else f' OR id >= 300'),
                f"SELECT id, uid, {own}, lower(tenant) AS tenant, lower(state) AS state, wide + 0 AS wide, wider + 0 AS wider, small + 0 AS small FROM {t}"][:2 if p['by_zpq'] and t == C else None])
            what, tail = r.choice([('c.kind, sum(l.amount) AS s', ' GROUP BY c.kind ORDER BY c.kind'), ('count(*) AS n, max(c.id) AS m', ''),
                                   ('l.id, o.id AS oid, c.kind', ' WHERE l.amount < 3 AND c.id % 5 = 2')])
            i = r.choice(['id', 'id', 'uid'])
            sql = (f"WITH o1 AS ({ways(O, 'customer_id, customer_uid', 'order_id')}), c1 AS ({ways(C, 'kind', 'customer_id')}) SELECT {what} FROM {L} l "
                   f"JOIN o1 o ON l.order_{i} = o.{i}{r.choice(['', same('l', 'o')])} JOIN c1 c ON o.customer_{i} = c.{i}{same(r.choice(['l', 'l', 'o']), 'c')}{tail}")
        elif shape == 'several':
            L, O, C = (f"'{T}/{t}.parquet'" for t in ('lines', 'orders', 'customers'))
            # A line has one of each of these, if any.
            one = {'o': (O, 'o.id = l.order_id', 'o.status < l.amount'), 'q': (C, 'q.id = l.id', 'q.kind <> l.amount'),
                   'g': (f'(SELECT small, count(*) AS id FROM {O} GROUP BY small)', 'g.small = l.small', 'g.id > l.amount'),
                   'x': (O, 'x.uid = l.order_uid', 'x.status <> l.status')}
            # And several of these: by a key with few values, which the files may say or not.
            k = r.choice(['small', 'tenant', 'wide', 'tenant', 'wide'])
            more = {t: (f'(SELECT * FROM {file} WHERE id < {n})', f'{t}.{k} = l.{k}{and_}', f'{t}.id <> l.amount')
                    for t, file, n, and_ in (('c', C, p['tenants'] * 4, r.choice(['', f' AND c.wider = l.wider'])),
                                             ('b', O, p['tenants'] * 3, ''))}
            names = r.sample(sorted(one), r.randint(1, 3)) + r.sample(sorted(more), r.randint(1, 2))
            while len(names) < 3: names = sorted(set(names + [r.choice(sorted(one))]))
            r.shuffle(names)
            frm, there, w = f'{L} l', ['l'], [r.choice(['l.id % 41 = 3', 'l.amount = 7', 'l.id < 300'])]
            for t in names:
                file, on, rest = {**one, **more}[t]
                frm += f" {r.choice(['JOIN'] * 4 + ['LEFT JOIN'])} {file} {t} ON {on}{r.choice(['', '', '', ' AND ' + rest])}"
                there.append(t)
                if t == 'o' and r.random() < 0.6:   # this one has to wait for the orders
                    frm += f" JOIN {C} p ON p.id = o.customer_id{r.choice(['', f' AND p.{k} = l.{k}'])}"
                    there.append('p')
                if len(there) > 2 and r.random() < 0.2: w.append(f'{there[-1]}.id <> {there[-2]}.id')
            if r.random() < 0.3: w.append(f"l.order_id {r.choice(['', 'NOT '])}IN (SELECT id FROM {C} WHERE kind = 3)")
            keys = ', '.join(f'{t}.id AS {t}id' for t in there)
            what, tail = r.choice([(keys, ''), (keys, ''), ('count(*) AS n, sum(l.amount) AS s, ' + ', '.join(f'max({t}.id) AS {t}x' for t in there), ''),
                                   (f'{there[-1]}.id AS k, count(*) AS n', ' GROUP BY 1 ORDER BY 1 NULLS FIRST')])
            sql = f'SELECT {what} FROM {frm}{wh()}{tail}'
        elif shape == 'held':
            H, M = f"'{T}/held.parquet'", f"'{T}/met.parquet'"
            on = r.choice(['m.k = h.k', 'm.k = h.k', 'm.t = h.t', 'm.t = h.t AND m.k = h.k'])
            rest = lambda: r.choice(['m.s <> h.s', 'm.s < h.s', 'm.s <> h.s AND m.n % 3 = 0', 'm.v <> h.t', '(m.s = h.s OR h.g = 1)'])
            form = r.choice(['rows', 'rows', 'two', 'two', 'groups', 'joined', 'count', 'count', 'counts', 'of-counts', 'twice', 'shared'])
            one = lambda: f"{r.choice(['', 'NOT '])}EXISTS (SELECT 1 FROM {M} m WHERE {on} AND {rest()})"
            w = [c for c in [r.choice(['h.id >= 0', 'h.id >= 0', 'h.g < 3', 'h.g = h.s AND h.g <> h.s', 'h.s IS NULL'])] if c]
            u = r.choice(['h.u', 'h.ut'])
            left = f"{H} h LEFT JOIN {M} m ON {'m.k = h.u' if u == 'h.u' else 'm.t = h.ut'}{r.choice(['', ' AND m.s = 1', ' AND m.n % 2 = 0', ' AND m.s > h.s'])}"
            if form in ('rows', 'two', 'groups', 'joined'):
                w += [one() for _ in range(2 if form == 'two' else 1)]
                frm = f"{H} h" + (f" LEFT JOIN '{T}/places.parquet' p ON p.k = h.g" if form == 'joined' else '')
                sql = (f"SELECT h.g, count(*) AS n, min(h.id) AS lo FROM {frm}{wh()} GROUP BY h.g ORDER BY h.g" if form == 'groups' else
                       f"SELECT h.id, h.k, h.t{', p.name' if form == 'joined' else ''} FROM {frm}{wh()}{r.choice(['', ' ORDER BY h.id DESC', ' ORDER BY h.g, h.id'])}")
            elif form == 'shared':   # read once or twice, by the memory there is
                w += [f"{r.choice(['', 'NOT '])}EXISTS (SELECT 1 FROM x {a} WHERE {a}.k = h.k AND {a}.pad {op} h.t)" for a, op in (('m', '<>'), ('y', '<'))]
                sql = f"WITH x AS (SELECT k, pad FROM {M}) SELECT h.id, h.t FROM {H} h{wh()}"
            elif form == 'count':
                sql = f"SELECT {u}, count(m.v) AS n FROM {left}{wh()} GROUP BY {u}"
            elif form == 'counts':
                sql = f"SELECT h.g, {u} AS u, count(*) AS r, count(m.v) AS n, count(m.s) AS ns FROM {left}{wh()} GROUP BY h.g, {u} ORDER BY u NULLS FIRST, h.g"
            elif form == 'of-counts':
                sql = f"SELECT n, count(*) AS c FROM (SELECT {u} AS u, count(m.s) AS n FROM {left}{wh()} GROUP BY {u}) x GROUP BY n ORDER BY n"
            else:   # keys that are there twice: the plan has it, the rows say no
                sql = f"SELECT h.k, count(*) AS r, count(m.v) AS n FROM {H} h LEFT JOIN {M} m ON m.k = h.k{wh()} GROUP BY h.k"
        else:  # exists
            form = r.choice(['exists', 'not-exists', 'not-in', 'in', 'exists-cond', 'not-exists-str', 'both', 'bare', 'in-join',
                             'named', 'implicit', 'of-join', 'of-join', 'of-join'])
            sql = f'SELECT count(*) AS n, sum(f.v) AS sv FROM {F} f'
            if form == 'named':   # no name a query can spell changes its meaning: the frontend's own, as aliases
                al = lambda: r.choice(['__zpq_not_exists', '__zpq_using_left', '__zpq_using_right', '__zpq_group_all', '__zpq_order_0'])
                x, y = al(), al()
                sub = r.choice([f'f.fk2 NOT IN (SELECT nk AS {al()} FROM {D} {y})', f'f.fk2 IN (SELECT nk AS {al()} FROM {D} {y})',
                                f'NOT EXISTS (SELECT nk AS {al()} FROM {D} {y} WHERE {y}.nk = f.fk2)'])
                w = [c.replace('f.', x + '.') for c in w + [sub]]
                sql = f'SELECT count(*) AS n, sum({x}.v) AS sv FROM {F} {x}'
            elif form == 'implicit':   # a file without an alias goes by its own name, outside and inside the subquery
                w.append(r.choice([f'f.fk2 IN (SELECT d.nk FROM {D} WHERE d.grp < 3)', f'f.fk2 NOT IN (SELECT nk FROM {D})',
                                   f'F.fk2 NOT IN (SELECT d.nk FROM {D} WHERE d.nk IS NOT NULL)',
                                   f'EXISTS (SELECT 1 FROM {D} WHERE d.nk = f.fk2)', f'NOT EXISTS (SELECT 1 FROM {D} WHERE d.nk = f.fk2)']))
                sql = f'SELECT count(*) AS n, sum(f.v) AS sv FROM {F}'
            if form in ('named', 'implicit'): pass
            elif form == 'exists': w.append(f'EXISTS (SELECT 1 FROM {D} d WHERE d.nk = f.fk2)')
            elif form == 'both':   # two of them on one table, beside the NOT IN whose NULLs differ
                w.append(f'EXISTS (SELECT 1 FROM {DU} u WHERE u.dpk = f.fk)')
                w.append(f"NOT EXISTS (SELECT 1 FROM {D} d WHERE f.fk2 = d.nk AND d.grp <> {r.randint(0, 3)})")
                if r.random() < 0.5: w.append(f'f.ek NOT IN (SELECT pk FROM {D} WHERE w > 3)')
            elif form == 'bare':   # no alias on the subquery's table, SELECT *, the key either way round
                w.append(f"{r.choice(['', 'NOT '])}EXISTS (SELECT * FROM {D} WHERE {r.choice(['nk = f.fk2', 'f.fk2 = nk'])} AND w < {r.randint(0, 30)})")
            elif form == 'in-join':   # on the probe and on a build of a join
                w.append(f"{r.choice(['', 'NOT '])}EXISTS (SELECT 1 FROM {DU} u WHERE u.dpk = {r.choice(['f.fk2', 'd.pk'])})")
                sql = f'SELECT d.grp, count(*) AS n, sum(f.v) AS sv FROM {F} f JOIN {D} d ON f.fk = d.pk'
            elif form == 'of-join':   # what is looked through is a join itself, and there is more to ask than the key
                key, more = r.choice([('d.pk = f.fk', 'd.w <> f.x'), ('d.nk = f.fk2', 'd.grp < f.q'), ('s.pk3 = f.fk2', 's.g3 <> f.q'), ('d.pk = f.fk', 's.pn3 < f.x')])
                w.append(f"{r.choice(['', 'NOT '])}EXISTS (SELECT 1 FROM {D} d {r.choice(['', '', 'LEFT '])}JOIN {S} s ON d.nk = s.pk3 "
                         f"WHERE {key} AND {more}{r.choice(['', '', ' AND d.grp > 0', ' AND s.g3 < 4'])})")
                if r.random() < 0.3: sql = sql.replace('count(*) AS n, sum(f.v) AS sv', 'f.id')
            elif form == 'not-exists': w.append(f'NOT EXISTS (SELECT 1 FROM {D} d WHERE d.nk = f.fk2)')
            elif form == 'not-in': w.append(f'f.fk2 NOT IN (SELECT nk FROM {D})')
            elif form == 'in': w.append(f'f.fk2 IN (SELECT nk FROM {D})')
            elif form == 'exists-cond': w.append(f"{r.choice(['', 'NOT '])}EXISTS (SELECT 1 FROM {D} d WHERE d.nk = f.fk2 AND d.grp = {r.randint(0, 3)})")
            else: w.append(f'NOT EXISTS (SELECT 1 FROM {DS} ds WHERE ds.spk = f.sk)')
            sql += wh() + (' GROUP BY d.grp ORDER BY d.grp' if form == 'in-join' else '')
        out.append({'id': f's{seed}-{i}-{shape}', 'shape': shape, 'sql': sql,
                    'j': r.choice([1, 4, 16] if shape == 'globfk' else [1, 2, 8])})
    return out


def tight(zpq, q, timeout):
    """What is amiss with a query where memory is short, or None. It may be refused there, but not answered differently.
    And those that have the texts of `m` may not be refused, nor may any attempt hold `m` without asking whom it can. That
    wouldn't always show, as the next attempt has an answer too.
    """
    wide = q['shape'] == 'asks' and 'm.pad' in q['sql']
    want = common.run_zpq(zpq, q['sql'], threads=q['j'], timeout=timeout)
    for limit in ('16MB', '32MB'):
        x = ['--max-memory', limit]
        plan = common.run_cmd([zpq, 'query', '--explain', '-j', str(q['j']), '--query', q['sql']] + x, timeout=timeout)
        got = common.run_zpq(zpq, q['sql'], threads=q['j'], timeout=timeout, extra=x)
        for z, what in ((plan, '--explain '), (got, '')):
            if z['rc'] not in (0, 1, 2) or common.CRASH.search(z['err']):
                return 'crash', f"{what}at {limit}: rc {z['rc']} {common.first_line(z['err'])[:200]}"
        if got['rc'] == 0 and (want['rc'], want['out']) != (0, got['out']):
            return 'wrong', f'has another answer at {limit}'
        if wide and re.search(r'from \[\d+\] [^"]*met\.parquet \((?![^"]*asks for the keys)', plan['out']):
            return 'wrong', f'holds all of met at {limit}'
        if wide and got['rc'] != 0 and want['rc'] == 0:
            return 'wrong', f"is refused at {limit}: {common.first_line(got['err'])[:200]}"
    return None


def parse_seeds(s):
    out = []
    for part in s.split(','):
        a, _, b = part.partition('-')
        out += list(range(int(a), int(b or a) + 1))
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--zpq', default='zig-out/bin/zpq')
    ap.add_argument('--duckdb', default=os.environ.get('ZPQ_DUCKDB', common.DEFAULT_DUCKDB))
    ap.add_argument('--seeds', default='1-12')
    ap.add_argument('--queries', type=int, default=40, help='per seed')
    ap.add_argument('--shapes', default=','.join(SHAPES))
    ap.add_argument('--dir', default=None)
    ap.add_argument('--json', default=None)
    ap.add_argument('--keep', action='store_true')
    ap.add_argument('--timeout', type=int, default=120)
    ap.add_argument('-v', '--verbose', action='store_true')
    args = ap.parse_args()
    shapes = args.shapes.split(',')
    bad_shapes = set(shapes) - set(SHAPES)
    if bad_shapes:
        raise SystemExit('unknown shapes: ' + ','.join(sorted(bad_shapes)))
    if args.dir is None:
        if not os.environ.get('ZPQ_TEST_PARQUET_DIR'):
            raise SystemExit('set --dir or ZPQ_TEST_PARQUET_DIR for the generated tables')
        args.dir = os.path.join(os.environ['ZPQ_TEST_PARQUET_DIR'], 'joins-differential')
    args.dir = os.path.abspath(args.dir)
    eng = common.zpq_version(args.zpq)
    total, by_shape, duck_err, fails, results = Counter(), defaultdict(Counter), 0, [], []
    for seed in parse_seeds(args.seeds):
        p = params(seed)
        T = os.path.join(args.dir, f's{seed}')
        os.makedirs(T, exist_ok=True)
        g = common.run_cmd([args.duckdb, '-no-agent', '-c', gen_sql(seed, p, T)], timeout=600)
        if g['rc'] != 0:
            raise SystemExit(f'seed {seed}: DuckDB could not build the tables: {common.first_line(g["err"])}')
        for name in ('lines', 'orders', 'customers') if p['by_zpq'] and {'few', 'several'} & set(shapes) else ():
            own, new = os.path.join(T, name + '.parquet'), os.path.join(T, name + '.new.parquet')
            g = common.run_cmd([args.zpq, 'query', own, '--row-group-size', str(p['cut']), '-o', new], timeout=600)
            if g['rc'] != 0:
                raise SystemExit(f'seed {seed}: zpq could not write the tables: {common.first_line(g["err"])}')
            os.replace(new, own)
        for n, q in enumerate(queries(seed, p, T, args.queries, shapes)):
            if n % 3 == 0 or q['shape'] == 'asks' and 'm.pad' in q['sql']:
                why = tight(args.zpq, q, args.timeout)
                if why:
                    total[why[0]] += 1
                    by_shape[q['shape']][why[0]] += 1
                    fails.append(dict(q, seed=seed, cls=why[0], detail=why[1]))
                    print(f"{why[0].upper():6} {q['id']} {why[1]}\n  {q['sql']}", flush=True)
                    continue
            # With a LIMIT and no order zpq takes the first rows of the file, and DuckDB any.
            bare = q['sql'].startswith('SELECT h.id') and 'ORDER BY' not in q['sql']
            first = q['sql'].replace(' LIMIT ', ' ORDER BY h.id LIMIT ') if bare else q['sql']
            # DuckDB joins the tables of `few` by the tenant alone at times, and that makes many rows.
            d = common.run_duckdb(args.duckdb, first, timeout=args.timeout, memory='1GB' if q['shape'] == 'few' else '8GB')
            if q['shape'] in JOBS:   # an answer must not go by the number of workers, nor may whether there is one
                said = {j: (z['rc'], z['out'], common.first_line(z['err'])) for j in JOBS[q['shape']]
                        for z in [common.run_zpq(args.zpq, q['sql'], threads=j, timeout=args.timeout)]}
                if q['shape'] in ('fails', 'ors', 'held') or q['shape'] == 'asks' and not q['sql'].startswith('SELECT f.id'):
                    z = common.run_zpq(args.zpq, q['sql'], timeout=args.timeout, extra=['--scan-all'])
                    said['--scan-all'] = (z['rc'], z['out'], common.first_line(z['err']))
                # An EXISTS only has it if the left keys lie within the right ones, by the footers. And there may not be too
                # much to read on the left.
                if q['shape'] in PLANS and p['held'] <= 9000 and q['sql'].count('EXISTS') == q['sql'].count('NOT EXISTS'):
                    z = common.run_cmd([args.zpq, 'query', '--explain', '--query', q['sql']])
                    if not re.search(PLANS[q['shape']], z['out']):
                        said['plan'] = None
                if len(set(said.values())) > 1:
                    why = 'has no such plan' if 'plan' in said else 'goes by the workers or by --scan-all'
                    total['wrong'] += 1
                    by_shape[q['shape']]['wrong'] += 1
                    fails.append(dict(q, seed=seed, cls='wrong', detail=why))
                    print(f"WRONG  {q['id']} {why}\n  {q['sql']}", flush=True)
                    continue
            if d['rc'] != 0:
                duck_err += 1
                if args.verbose:
                    print(f"{q['id']:24} duckdb-error {common.first_line(d['err'])[:120]}")
                continue
            z = common.run_zpq(args.zpq, q['sql'], threads=q['j'], timeout=args.timeout)
            cls, detail = common.classify(q['sql'], d['out'], z)
            total[cls] += 1
            by_shape[q['shape']][cls] += 1
            rec = dict(q, seed=seed, params={k: v for k, v in p.items() if k != 'strs'}, cls=cls, detail=detail)
            results.append(rec)
            if cls in ('wrong', 'crash'):
                fails.append(rec)
                print(f"{cls.upper():6} {q['id']} -j{q['j']} {detail}\n  {q['sql']}", flush=True)
            elif args.verbose:
                print(f"{q['id']:24} {cls:15} {detail[:120]}")
        if not args.keep:
            shutil.rmtree(T, ignore_errors=True)
    if not args.keep:
        try:
            os.rmdir(args.dir)
        except OSError:
            pass
    print('shape        ' + ' '.join(f'{c:>15}' for c in common.CLASSES))
    for s in shapes:
        print(f'{s:12} ' + ' '.join(f'{by_shape[s][c]:15}' for c in common.CLASSES))
    n = sum(total.values())
    ref = total['refused-named'] + total['refused-unnamed']
    print(f"joins-differential seeds {args.seeds} x {args.queries} ({n} run, {duck_err} DuckDB errors skipped) {eng}: "
          f"{total['correct']} correct, {ref} refused ({total['refused-named']} named, {total['refused-unnamed']} unnamed), "
          f"{total['wrong']} wrong, {total['crash']} crash")
    if args.json:
        json.dump({'engine': eng, 'seeds': args.seeds, 'queries': args.queries, 'totals': total, 'results': results},
                  open(args.json, 'w'), indent=1, ensure_ascii=False)
    return 1 if fails else 0


if __name__ == '__main__':
    sys.exit(main())
