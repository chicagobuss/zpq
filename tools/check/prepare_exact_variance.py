#!/usr/bin/env python3
"""Write the exact variance and standard deviation of the values that `sql_aggs.json` asks about.

argv: agv_exact.parquet, beside agv.parquet and dict.parquet of the same cases.

A value counts as its nearest DOUBLE, a DECIMAL and an integer too. The sums of the values and of their squares are
exact fractions, and only the result is rounded, once. A root is taken from the exact variance, not from the rounded one.
Several values with a NaN or an infinity among them give NaN. A single value, whatever it is, has no sample variance and
a population variance of 0. DuckDB adds up DOUBLEs one after another, so its last digits depend on the order of the rows
and on its threads.
"""

import math
import sys
from fractions import Fraction

import pyarrow as pa
import pyarrow.parquet as pq


def root(x):
    """The DOUBLE nearest to the root of a fraction."""
    shift = max(0, 64 - (x.numerator.bit_length() - x.denominator.bit_length()) // 2)
    whole, rest = divmod(x.numerator << 2 * shift, x.denominator)
    r = math.isqrt(whole)
    below = r * r != whole or rest != 0  # the root is a little more than r: enough to know on which side of a tie it is
    return float(Fraction(2 * r + below, 2 << shift))


def moments(values):
    """var_samp, var_pop, stddev_samp, stddev_pop."""
    xs = [float(x) for x in values if x is not None]
    n = len(xs)
    if n == 0:
        return (None,) * 4
    if n == 1:
        return (None, 0.0) * 2
    if not all(map(math.isfinite, xs)):
        return (math.nan,) * 4
    whole = [Fraction(x) for x in xs]
    spread = n * sum(x * x for x in whole) - sum(whole) ** 2
    pop = spread / n**2
    samp = spread / (n * (n - 1))
    return (float(samp), float(pop), root(samp), root(pop))


def main():
    out = sys.argv[1]
    beside = lambda name: pq.read_table(out.replace("agv_exact.parquet", name + ".parquet")).to_pylist()
    agv, coded = beside("agv"), beside("dict")
    answers = []

    def over(name, rows, value, key=lambda r: ""):
        groups = {}
        for r in rows:
            groups.setdefault(key(r), []).append(value(r))
        for k, values in groups.items():
            answers.append((name, k, *moments(values)))

    def plus(x, y):
        return None if x is None or y is None else x + y

    g = lambda r: str(r["g"])
    gs = lambda r: r["gs"] or ""
    low = [r for r in agv if r["g"] < 6]
    for c in ("v", "id", "big", "ub", "sm", "fl", "d2", "d18", "d38"):
        over(c + " by g", agv, lambda r: r[c], g)
    for c in ("g", "big", "ub", "sm", "fl", "d2", "d18", "d38"):
        over(c, agv, lambda r: r[c])
    for name, rows, key in (("", low, lambda r: ""), (" by g", low, g)):
        over("v - 1e9, g < 6" + name, rows, lambda r: plus(r["v"], -1e9), key)
        over("2 * d2, g < 6" + name, rows, lambda r: plus(r["d2"], r["d2"]), key)
    over("v, g < 6", low, lambda r: r["v"])
    over("v, g < 3", [r for r in agv if r["g"] < 3], lambda r: r["v"])
    over("v, id < 0", agv, lambda r: None)
    over("v, id = 10", [r for r in agv if r["id"] == 10], lambda r: r["v"])
    over("id, g = 1", [r for r in agv if r["g"] == 1], lambda r: r["id"])
    over("2 * id + 1, g < 6", low, lambda r: 2 * r["id"] + 1)
    over("id / 7, g < 6", low, lambda r: r["id"] / 7)
    over("2 * fl, g < 6 by g", low, lambda r: plus(r["fl"], r["fl"]), g)
    over("sm + id, g < 6 by g", low, lambda r: plus(r["sm"], r["id"]), g)
    over("sm, sm > 0 by g", agv, lambda r: r["sm"] if (r["sm"] or 0) > 0 else None, g)
    over("sm, id < 100 by g", agv, lambda r: r["sm"] if r["id"] < 100 else None, g)
    over("d2 by gs", agv, lambda r: r["d2"], gs)
    over("g by gs", agv, lambda r: r["g"], gs)
    for c in ("sm", "fl"):
        over(c + " by g, gs", agv, lambda r: r[c], lambda r: g(r) + gs(r))
    for c in ("v", "sm"):
        over(c + " by id // 2", [r for r in agv if r["id"] < 80], lambda r: r[c], lambda r: str(r["id"] // 2))
    over("j of dict, id < 40", [r for r in coded if r["id"] < 40], lambda r: r["j"])

    names = ("over", "key", "var_samp", "var_pop", "stddev_samp", "stddev_pop")
    types = (pa.string(), pa.string()) + (pa.float64(),) * 4
    columns = [pa.array(column, t, from_pandas=False) for column, t in zip(zip(*answers), types)]
    pq.write_table(pa.table(dict(zip(names, columns))), out)


main()
