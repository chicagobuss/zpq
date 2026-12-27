"""Check final thin macOS executables and dylibs on the release builder, without Apple tools."""
from pathlib import Path
import struct
import sys


def check(image):
    magic, _, _, kind, count, size, _, _ = struct.unpack_from("<8I", image)
    if magic != 0xFEEDFACF or kind not in (2, 6):
        raise ValueError("expected a 64-bit Mach-O executable or dylib")
    pos = 32
    end = pos + size
    base = None
    for _ in range(count):
        cmd, length = struct.unpack_from("<II", image, pos)
        if length < 8 or pos + length > end or end > len(image):
            raise ValueError("invalid Mach-O load command")
        if cmd == 0x19:  # LC_SEGMENT_64
            sections, = struct.unpack_from("<I", image, pos + 64)
            if length != 72 + sections * 80:
                raise ValueError("invalid Mach-O section table")
            for at in range(pos + 72, pos + length, 80):
                name, addr, power, flags = struct.unpack_from("<16s16xQ12xI8xI", image, at)
                if flags & 0xff not in (0x11, 0x12):  # S_THREAD_LOCAL_REGULAR, S_THREAD_LOCAL_ZEROFILL
                    continue
                # dyld copies the template to a 16-byte boundary. The relative offset must be aligned
                # even when each section's preferred virtual address already has the proper alignment.
                if base is None:
                    base = addr
                if power > 4 or addr < base or (addr - base) % (1 << power):
                    section = name.rstrip(b"\0").decode("ascii")
                    raise ValueError(f"{section} at TLS offset {addr-base:#x} requires 2^{power} alignment "
                                     f"(template starts at {base:#x})")
        pos += length
    if pos != end:
        raise ValueError("inconsistent Mach-O load command count")


if __name__ == "__main__":
    for path in sys.argv[1:]:
        try:
            check(Path(path).read_bytes())
        except (ValueError, struct.error) as exc:
            sys.exit(f"{path}: {exc}")
        print(f"{path}: Mach-O TLS alignment OK")
