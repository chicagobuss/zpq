"""Cross-architecture answer comparison. Same-architecture manifests use manifest-diff."""

import hashlib
from pathlib import Path
import re
import sys

TEXT_CASES = {"sql_casts:varchar:nan-sign", "sql_scalar:math:acos", "sql_scalar:math:asin"}


def same_parquet(left, right):
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    a, b = (pq.read_table(pa.BufferReader(data)).combine_chunks() for data in (left, right))
    if a.num_rows != b.num_rows or not a.schema.equals(b.schema, check_metadata=True):
        return False
    changed = False
    for x, y in zip(a.columns, b.columns):
        if x.type not in (pa.float32(), pa.float64()):
            if not x.equals(y):
                return False
            continue
        # Compare the bits at every non-NaN position, including both zeros.
        word = pa.uint32() if x.type == pa.float32() else pa.uint64()
        x, y = x.combine_chunks(), y.combine_chunks()
        mask = pc.is_nan(x)
        if not mask.equals(pc.is_nan(y)):
            return False
        xb, yb = x.view(word), y.view(word)
        if not xb.equals(yb):
            changed = True
            if not pc.if_else(mask, pa.scalar(0, word), xb).equals(pc.if_else(mask, pa.scalar(0, word), yb)):
                return False
    return changed


def matches(case, left, right):
    if left == right:
        return True
    if left.startswith(b"PAR1") and right.startswith(b"PAR1"):
        return same_parquet(left, right)
    if case in TEXT_CASES:
        def normalize(data):
            return data.replace(b':"-nan"', b':"nan"')
        return normalize(left) == normalize(right)
    return False


def manifest(path):
    result = {}
    for line in path.read_text().splitlines():
        name, digest = line.split("\t")
        if name in result or not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError(f"invalid manifest entry {name}")
        result[name] = digest
    if not result:
        raise ValueError("empty manifest")
    return result


def evidence(directory, digest):
    data = (directory / digest).read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("answer digest mismatch")
    return data


def main(ref, other, ref_dir, other_dir):
    a, b = manifest(ref), manifest(other)
    if a.keys() != b.keys():
        raise ValueError(f"case sets differ {a.keys() ^ b.keys()}")
    failed = False
    for name, digest in a.items():
        if digest == b[name]:
            continue
        try:
            if matches(name, evidence(ref_dir, digest), evidence(other_dir, b[name])):
                print(f"manifest-diff: {name} differs only in NaNs")
                continue
        except (OSError, ValueError) as err:
            print(err)
        print(f"manifest-diff: {name} differs")
        failed = True
    print(f"compared {len(a)} answers")
    return int(failed)


if __name__ == "__main__":
    sys.exit(main(*map(Path, sys.argv[1:])))
