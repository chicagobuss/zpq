import struct
import unittest

from macho_tls import check


def image(kind, start):
    def section(name, addr, align, flags):
        return struct.pack("<16s16sQQII8xI12x", name, b"__DATA", addr, 8, 0, align, flags)

    sections = section(b"__thread_vars", 0x1000, 3, 0x13)
    sections += section(b"__thread_data", start, 3, 0x11)
    sections += section(b"__thread_bss", 0x1080, 4, 0x12)
    size = 72 + len(sections)
    return (struct.pack("<8I", 0xFEEDFACF, 0x1000007, 3, kind, 1, size, 0, 0)
            + struct.pack("<II56xI4x", 0x19, size, 3) + sections)


class MachOTLS(unittest.TestCase):
    def test_template_alignment(self):
        for kind in (2, 6):
            check(image(kind, 0x1070))
            with self.assertRaisesRegex(ValueError, "__thread_bss at TLS offset 0x8"):
                check(image(kind, 0x1078))


if __name__ == "__main__":
    unittest.main()
