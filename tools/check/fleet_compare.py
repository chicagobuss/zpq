"""Cross-architecture answer comparison. Same-architecture manifests use manifest-diff."""

import hashlib
import math
import struct
from pathlib import Path
import re
import sys

TEXT_CASES = {"sql_casts:varchar:nan-sign", "sql_scalar:math:acos", "sql_scalar:math:asin"}


def same_parquet(left, right):
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    def layout(file):
        # Byte offsets and compressed sizes can change with the NaN bits.
        # Preserve row boundaries, encoding choices and statistics.
        meta = file.metadata.to_dict()
        meta.pop("serialized_size", None)
        for group in meta["row_groups"]:
            group.pop("total_byte_size", None)
            for col in group["columns"]:
                for key in ("file_offset", "data_page_offset", "dictionary_page_offset",
                            "index_page_offset", "total_compressed_size", "total_uncompressed_size"):
                    col.pop(key, None)
                stats = col.get("statistics") or {}
                for key in ("min", "max"):
                    v = stats.get(key)
                    if isinstance(v, float):
                        stats[key] = "nan" if math.isnan(v) else struct.pack("d", v)
        return meta

    a, b = (pq.ParquetFile(pa.BufferReader(data)) for data in (left, right))
    if not a.schema_arrow.equals(b.schema_arrow, check_metadata=True) or layout(a) != layout(b):
        return False
    changed = False

    def same(x, y):
        nonlocal changed
        t = x.type
        if not x.is_null().equals(y.is_null()):
            return False
        if pa.types.is_struct(t):
            return all(same(x.field(i), y.field(i)) for i in range(t.num_fields))
        if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_map(t):
            return x.offsets.equals(y.offsets) and same(x.values, y.values)
        if pa.types.is_fixed_size_list(t):
            return same(x.values, y.values)
        if t == pa.float16():
            return x.view(pa.uint16()).equals(y.view(pa.uint16()))
        if t not in (pa.float32(), pa.float64()):
            return x.equals(y)
        word = pa.uint32() if t == pa.float32() else pa.uint64()
        mask = pc.is_nan(x)
        if not mask.equals(pc.is_nan(y)):
            return False
        xb, yb = x.view(word), y.view(word)
        changed |= not xb.equals(yb)
        zero = pa.scalar(0, word)
        return pc.if_else(mask, zero, xb).equals(pc.if_else(mask, zero, yb))

    for x, y in zip(a.read().columns, b.read().columns):
        if not same(x.combine_chunks(), y.combine_chunks()):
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
