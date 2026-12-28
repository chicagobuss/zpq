"""ALP files (encoding 10), made from parquet-format's AlpEncoding.md, since PyArrow and DuckDB don't write them yet. Each
has a twin with the same values in PLAIN, page for page. PyArrow 27 reads ALP; `check` compares the two with it."""
import math
import pathlib
import random
import struct

import pyarrow as pa
import pyarrow.parquet as pq

from .parquet import T_I32, T_STRUCT, T_TRUE, Reader, field, rewrite_footer, write_value

FLOAT, DOUBLE, ALP = 4, 5, 10
KIND = {FLOAT: ("f", "i", 10, 32), DOUBLE: ("d", "q", 18, 64)}


def f32(x: float) -> float:
    return struct.unpack("<f", struct.pack("<f", x))[0]


def integer(kind: int, raw: bytes, e: int, f: int):
    """The integer that gives `raw` back bit for bit with this exponent and factor, or None."""
    code, _, _, bits = KIND[kind]
    x = struct.unpack("<" + code, raw)[0]
    if not math.isfinite(x) or abs(x) > 1e200:
        return None
    n = round(x * 10.0 ** (e - f))
    if not -(1 << bits - 1) <= n < 1 << bits - 1:
        return None
    # Two products of two 24-bit numbers are exact in a DOUBLE, so rounding them once more is FLOAT arithmetic.
    r = f32 if kind == FLOAT else float
    back = r(r(r(n) * r(float(f"1e{f}"))) * r(float(f"1e-{e}")))
    return n if struct.pack("<" + code, back) == raw else None


def encode_vector(kind: int, raws: list) -> bytes:
    code, int_code, top, _ = KIND[kind]
    # The shortest integers without an exception in a sample, or else the fewest exceptions.
    some, best = raws[:: max(1, len(raws) // 40)], None
    for e, f in sorted(((e, f) for e in range(top + 1) for f in range(e + 1)), key=lambda p: (p[0] - p[1], p)):
        missed = sum(integer(kind, r, e, f) is None for r in some)
        if best is None or missed < best[0]:
            best = missed, e, f
        if missed == 0:
            break
    _, e, f = best
    ints = [integer(kind, r, e, f) for r in raws]
    left = [i for i, n in enumerate(ints) if n is None]
    first = next((n for n in ints if n is not None), 0)
    ints = [first if n is None else n for n in ints]
    low = min(ints)
    width = (max(ints) - low).bit_length()
    packed = 0
    for i, n in enumerate(ints):
        packed |= (n - low) << i * width
    return (struct.pack("<BBH" + int_code + "B", e, f, len(left), low, width)
            + packed.to_bytes((len(ints) * width + 7) // 8, "little")
            + struct.pack(f"<{len(left)}H", *left) + b"".join(raws[i] for i in left))


def encode_page(kind: int, plain: bytes, log2: int) -> bytes:
    size = struct.calcsize(KIND[kind][0])
    raws = [plain[i:i + size] for i in range(0, len(plain), size)]
    vectors = [encode_vector(kind, raws[i:i + (1 << log2)]) for i in range(0, len(raws), 1 << log2)]
    offsets, at = [], 4 * len(vectors)
    for v in vectors:
        offsets.append(at)
        at += len(v)
    return struct.pack("<BBBi", 0, 0, log2, len(raws)) + struct.pack(f"<{len(offsets)}I", *offsets) + b"".join(vectors)


def copied(struct_fields: list) -> list:
    return Reader(write_value(T_STRUCT, struct_fields)).value(T_STRUCT)


def recode(path: pathlib.Path, out: pathlib.Path, log2: int = 10, codec: str | None = None, copies: int = 1,
           alp: bool = True) -> None:
    """`path`, a file in PLAIN without compression, with its FLOAT and DOUBLE pages in ALP, or left as they are for the
    twin. `copies`: how many times each row group comes."""
    out.write_bytes(path.read_bytes())

    def edit(meta, body):
        source, groups, indexes = bytes(body), [], []
        body[4:] = b""
        nullable = [field(leaf, 3)[2] == 1 for leaf in field(meta, 2)[2][1][1:]]
        for original in field(meta, 4)[2][1] * copies:
            rg = copied(original)
            groups.append(rg)
            chunks = field(rg, 1)[2][1]
            for chunk, null in zip(chunks, nullable):
                indexes.append((chunk, *recode_chunk(source, body, chunk, null, log2, codec, alp)))
            own = [field(chunk, 3)[2] for chunk in chunks]
            for fid, value in [(2, sum(field(cm, 6)[2] for cm in own)), (5, field(own[0], 9)[2]),
                               (6, sum(field(cm, 7)[2] for cm in own)), (7, len(groups) - 1)]:
                if field(rg, fid):
                    field(rg, fid)[2] = value
        for chunk, columns, offsets in indexes:
            for fid, index in [(6, columns), (4, offsets)]:
                field(chunk, fid)[2], field(chunk, fid + 1)[2] = len(body), len(index)
                body += index
        field(meta, 4)[2] = (T_STRUCT, groups)
        field(meta, 3)[2] *= copies

    rewrite_footer(out, edit)


def recode_chunk(source, body, chunk, nullable, log2, codec, alp):
    """Append the chunk to `body`, correct what its footer entry says, and give its two page indexes back."""
    cm = field(chunk, 3)[2]
    kind, at, begin = field(cm, 1)[2], field(cm, 9)[2], len(body)
    end = at + field(cm, 7)[2]
    assert field(cm, 4)[2] == 0 and not field(cm, 11), "PLAIN without compression"
    columns, offsets = (source[field(chunk, fid)[2]:][:field(chunk, fid + 1)[2]] for fid in (6, 4))
    offsets = Reader(offsets).value(T_STRUCT)
    compress = (lambda b: pa.compress(b, codec, asbytes=True)) if codec else bytes
    unpacked = 0
    for where in field(offsets, 1)[2][1]:
        parser = Reader(source[at:end])
        header = parser.value(T_STRUCT)
        payload = source[at + parser.pos:][:field(header, 3)[2]]
        at += parser.pos + len(payload)
        v1, v2 = field(header, 5), field(header, 8)
        if v2:
            levels = field(v2[2], 5)[2] + field(v2[2], 6)[2]
        else:
            levels = 4 + struct.unpack("<I", payload[:4])[0] if nullable else 0
        values = payload[levels:]
        if alp and kind in KIND:
            values = encode_page(kind, values, log2)
            field((v1 or v2)[2], 2 if v1 else 4)[2] = ALP
        if v2:
            stored = payload[:levels] + compress(values)
            v2[2][:] = [x for x in v2[2] if x[0] != 7] + [[7, T_TRUE, bool(codec)]]
        else:
            stored = compress(payload[:levels] + values)
        field(header, 2)[2], field(header, 3)[2] = levels + len(values), len(stored)
        head = write_value(T_STRUCT, header)
        field(where, 1)[2], field(where, 2)[2] = len(body), len(head) + len(stored)
        body += head + stored
        unpacked += len(head) + levels + len(values)
    assert at == end
    field(cm, 6)[2], field(cm, 7)[2], field(cm, 9)[2] = unpacked, len(body) - begin, begin
    field(cm, 4)[2] = {None: 0, "snappy": 1, "zstd": 6}[codec]
    if alp and kind in KIND:
        field(cm, 2)[2] = (T_I32, [3, ALP])
    cm[:] = [x for x in cm if x[0] != 13]  # how many pages have which encoding
    return columns, write_value(T_STRUCT, offsets)


def array(kind: int, raws: list) -> pa.Array:
    """Bit for bit, which a list of Python floats isn't for FLOAT NaNs. None is NULL."""
    size = struct.calcsize(KIND[kind][0])
    valid = pa.array([r is not None for r in raws]).buffers()[1]
    data = pa.py_buffer(b"".join(r or bytes(size) for r in raws))
    return pa.Array.from_buffers(pa.float32() if kind == FLOAT else pa.float64(), len(raws), [valid, data])


def hard(kind: int, n: int, rng: random.Random) -> list:
    """Prices, and at the ends of vectors, now and then between, and for one long stretch what ALP can't express."""
    code, int_code, _, bits = KIND[kind]
    as_bits = lambda x: struct.pack("<" + int_code.upper(), x)
    exponent = {FLOAT: 0x7F800000, DOUBLE: 0x7FF << 52}[kind]
    odd = [as_bits(exponent | 1 << bits // 2 - 3 | 77), as_bits(1 << bits - 1 | exponent | 5), as_bits(1 << bits - 1),
           as_bits(exponent), as_bits(1 << bits - 1 | exponent), as_bits(1), as_bits(exponent - 1)]
    out = []
    for i in range(n):
        if i % 1024 in (0, 1023, 31, 32) or rng.random() < 0.02 or 3000 <= i < 3500:
            out.append(rng.choice(odd) if i % 3 else as_bits(rng.getrandbits(bits)))
        else:
            out.append(struct.pack("<" + code, rng.randint(-99999, 99999) / 100))
    return out


def alp(out_dir) -> None:
    """alp_v1, alp_v2 (vectors of 8, of 1,024; the second in zstd) and their twins plain_v1, plain_v2."""
    rng, n = random.Random(71), 9000
    raw = lambda code, values: [struct.pack("<" + code, v) for v in values]
    nulls = lambda values: [None if 4000 <= i < 6200 or rng.random() < 0.1 else v for i, v in enumerate(values)]
    table = pa.table({
        "i": pa.array(range(n), type=pa.int32()),
        "price": array(DOUBLE, raw("d", [rng.randint(90000, 10494950) / 100 for _ in range(n)])),
        "f": array(FLOAT, hard(FLOAT, n, rng)),
        "d": array(DOUBLE, hard(DOUBLE, n, rng)),
        "fn": array(FLOAT, nulls(hard(FLOAT, n, rng))),
        "dn": array(DOUBLE, nulls(hard(DOUBLE, n, rng))),
        "same": array(DOUBLE, raw("d", [2.5] * n)),
        "wide": array(DOUBLE, raw("d", [float(rng.getrandbits(53) << rng.randrange(10)) * rng.choice([1, -1])
                                        for _ in range(n)])),
        "fwide": array(FLOAT, raw("f", [f32(rng.randint(-(2**31) + 128, 2**31 - 128)) for _ in range(n)])),
        "none": array(DOUBLE, [None] * n),
    }).cast(pa.schema([pa.field("i", pa.int32(), False), pa.field("price", pa.float64(), False),
                       *((name, pa.float32() if name[0] == "f" else pa.float64())
                         for name in ("f", "d", "fn", "dn", "same", "wide", "fwide", "none"))]))
    base = pathlib.Path(out_dir) / "base.parquet"
    for version, log2, codec in [("1.0", 3, None), ("2.0", 10, "zstd")]:
        pq.write_table(table, base, compression="none", use_dictionary=False, data_page_version=version,
                       data_page_size=16384, write_batch_size=512, row_group_size=5000, write_page_index=True)
        for encoding, is_alp in [("alp", True), ("plain", False)]:
            recode(base, base.with_name(f"{encoding}_v{version[0]}.parquet"), log2, codec, alp=is_alp)
    base.unlink()


def check(a: pathlib.Path, b: pathlib.Path) -> int:
    """How many values of two files are the same bits, as PyArrow 27 reads them; an error if one isn't."""
    x, y = (pq.read_table(p).combine_chunks() for p in (a, b))
    assert x.schema == y.schema and x.num_rows == y.num_rows
    for name in x.column_names:
        kind = pa.int32() if x[name].type.bit_width == 32 else pa.int64()
        p, q = (t[name].chunk(0).view(kind) for t in (x, y))
        assert p.equals(q), name
    return x.num_rows * x.num_columns
