"""Write the `neighbours` suite's inputs, `~/bench/data/neighbours/{trend,trend_us,keys}.parquet`, with PyArrow.

    neighbours_data.py

The check suite's neighbour fixtures (tools/check/prepare_neighbours.py) at bench scale: `trend` and `trend_us`
9,600,000 rows (the check suite's are 96,000) in row groups of 1,048,576; `keys` 30,000,000 rows and 10 million keys,
the perf census's `c10d` shape.
"""

import importlib.util
from pathlib import Path

OUT = Path.home() / "bench/data/neighbours"
GENERATOR = Path(__file__).resolve().parents[1] / "tools/check/prepare_neighbours.py"


def main():
    spec = importlib.util.spec_from_file_location("prepare_neighbours", GENERATOR)
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    OUT.mkdir(parents=True, exist_ok=True)
    gen.write(OUT / "trend.parquet", OUT / "trend_us.parquet", OUT / "keys.parquet", trend_scale=100, keys_scale=25)


if __name__ == "__main__":
    main()
