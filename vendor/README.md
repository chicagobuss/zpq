# Vendored code

Third-party code built from this tree. Licenses and home pages are in `THIRD_PARTY_NOTICES.md`. Below are the local
changes recorded in git history since each library was imported; the import itself (commit `50d2259`) was not
diffed against upstream here.

## liteparser (`vendor/liteparser`, SQL front end)

- `column_ref` nodes record which parts were quoted in the source (`quoted`, `LP_QUOTED_*` in `liteparser.h`, set
  by the `lp_make_column_ref*` constructors and copied by the node clone), and unparse keeps those parts quoted
  even where SQL would not need it, so `"a"."b"` does not come back as `a.b` and `--query` binds a quoted path the
  way the flag forms do.

- The parser is generated, not written: `lp_parse.y` (upstream's grammar, github.com/sqliteai/liteparser `src/lp_parse.y` at
  7591a18) and the template `lp_lempar.c` make `parse.c` and `parse.h` with `vendor/lemon/lemon.c` (SQLite 3.52.0's
  `tool/lemon.c`, pinned by sha256 in `tools/grammar.sh`). `tools/grammar.sh regen` rewrites them and `check` (the
  `grammar` stage of the check tiers) fails when they differ from what the grammar makes. Local changes to the grammar
  from upstream's: `lp_parser_stack_limit` returns `LP_PARSER_STACK_LIMIT` (`liteparser.h`) where upstream has 1000.
  ON or USING after the first table is a syntax error, as in SQLite; upstream drops the condition.
  Edit the `.y`, never `parse.c`.
- `lp_ast_to_sql_one_case` is zpq's own: the text of `lp_ast_to_sql` with the names of functions, types and units of
  time in small letters. The binder tells by it whether two expressions are the same.
- `lp_tokenize.c`: a `/* comment */` may hold others and has to end, as in PostgreSQL. Upstream follows SQLite, which
  ends at the first `*/` and lets the end of the text close a comment.
- `zpq/guard_alloc.c` is zpq's own, and `arena.c` is compiled as it stands. `-Dparser-guard` (off by default; Linux and
  macOS) compiles `arena.c` with `malloc`, `calloc` and `free` renamed to the ones in that file, which map each block on
  its own and make it unreadable when it is freed. A slice of a query that outlived its parse then faults where it is
  read. In an ordinary build the same read depends on the C library: glibc leaves the bytes in place and musl unmaps
  them, so a glibc test can pass over what crashes a release.

## snappy (`vendor/snappy`, google/snappy 1.2.1)

`build.zig`, `build.zig.zon`, `root.zig` and `config.h` are ZPQ's build glue and bindings around the upstream
sources.

- `config.h`: the SSSE3, x86 CRC32 and BMI2 code paths follow the target's CPU features (`__SSSE3__`,
  `__SSE4_2__`, `__BMI2__`) instead of being off; NEON follows `__ARM_NEON` (always set on aarch64), NEON CRC32
  stays off. (`b63f9c4`, `6ca9110`)
- `build.zig`: no longer passes `-mno-avx` on x86. (`b63f9c4`)
- `build.zig`, `root.zig`: `snappy-c.h` is imported through a translate-c step (`snappy_c`) instead of `@cImport`,
  which Zig 0.17 removed; `build.zig.zon` requires Zig 0.17.1.
- `build.zig`: `pic` and `hidden-symbols` options, which libzpq's archive sets: position-independent, with its
  symbols hidden so the shared library does not export them.
- `snappy.cc`: `WorkingMemory` (the compressor's hash table and scratch buffers, up to ~200 KiB) takes its memory
  from a `thread_local` block kept for the thread's later calls and freed when it exits, instead of allocating and
  freeing it on every call, an mmap/munmap pair per page under musl. The block is mapped directly rather than taken
  from malloc, so it goes back to the OS when freed whatever the host's malloc does. The bytes written are unchanged:
  the table is cleared per fragment as before.

## boring_tls (`vendor/boring_tls`, Zig bindings over BoringSSL)

- `build.zig` links prebuilt `libcrypto.a`/`libssl.a` from `prebuilt/<triple>/`, fetched from ZPQ's R2 bucket
  when absent (present since the import). The URLs and sha256 digests are now pinned in `prebuilt.sha256`; a missing
  pair is downloaded by a build step (`fetch_prebuilt.zig`) that verifies the digest and leaves the result in the Zig
  cache, instead of by curl into the source tree at configure time.
- `build.zig`, `src/tls.zig`: OpenSSL headers come through a translate-c step instead of `@cImport`, which Zig 0.17
  removed, and the local-prebuilt probe declares its file dependencies to the configure cache, since 0.17 runs the
  configure phase in its own process.
- `build.zig`: a `source-build` option compiles BoringSSL from its source package instead, position-independent and
  with its symbols hidden, for libzpq's shared library; on Darwin also with `_DARWIN_C_SOURCE`, without which
  `_XOPEN_SOURCE` hides the BSD types the system headers use.
- `build.zig`: a `prebuilt` step (`zig build prebuilt -Dtarget=<arch>-macos.11.0 -Doptimize=ReleaseFast`, run in
  `vendor/boring_tls` with the pinned Zig) compiles the macOS archives `prebuilt.sha256` pins, from the same source
  package and source lists. They keep the flags the first macOS prebuilts had (C++ exceptions and RTTI on) and add
  hidden visibility, so a macOS executable exports none of BoringSSL's symbols; `__FILE__` names files from the
  package root and there is no debug info, so the archives carry no build path and rebuild byte for byte.
  `src/macos_delete.cpp` hides libc++'s weak `operator delete`, which the executable would otherwise export.

## zstd (`vendor/zstd`, facebook/zstd 1.5.7)

`vendor/zstd/lib` holds upstream's `lib/common`, `lib/compress`, `lib/decompress` and the public headers, copied
unmodified from the 1.5.7 release (`LICENSE` and `COPYING` beside them); the dictionary builder, deprecated API and all
pre-1.0 legacy decoders (`lib/legacy`) are left out. The library is built by `zstdLibrary` in the top-level `build.zig`
(`ZSTD_LEGACY_SUPPORT=0`, `ZSTD_MULTITHREAD=1` except on WASI, `ZSTD_DISABLE_ASM` off x86-64). Local changes are kept
as patch files in `vendor/zstd/patches/`, each applied to the tree and listed here.

- `0001-huf-compress4x-avx512.patch` (`lib/compress/huf_compress.c`): `HUF_compress4X_usingCTable_internal` first
  offers the block to `ZPQ_HUF_compress4X_avx512` (`vendor/zstd/zpq/huf4x_avx512.c`, zpq's own code, MIT), an AVX-512
  encoder of the four Huffman streams that writes the same bytes zstd does, and returns its result unless it declines
  with `(size_t)-1`. It declines when the CPU or OS lacks AVX-512 F, BW, VL, VBMI or VBMI2 (checked once, with CPUID
  and XGETBV), when `ZPQ_ZSTD_SCALAR` is set to anything but `0`, and for tables over 11 bits; off x86-64 the file is
  a stub that always declines. Guarded by `ZPQ_HUF4X_AVX512`, which `zstdLibrary` defines: without it the file is
  upstream's. `vendor/zstd/zpq/huf4x_check.c` compares the two encoders for the unit tests.

To check the tree against the release: unpack zstd 1.5.7, apply the patches with `patch -p1`, and compare
`vendor/zstd/lib` with its `lib` (only the files listed above are vendored).

## libdeflate (`vendor/libdeflate`, ebiggers/libdeflate 1.26)

`COPYING`, `libdeflate.h`, `common_defs.h` and the whole of `lib/`, copied from the v1.26 tag. zpq builds
only the decompression sources (`libdeflateLibrary` in `build.zig`: `deflate_decompress.c`, `gzip_decompress.c`,
`crc32.c`, `utils.c` and the x86 and arm `cpu_features.c`, each of which compiles to nothing on other architectures),
to read GZIP pages; the compressor stays vendored for a later GZIP writer. libdeflate picks its CPU-specific paths at
run time (BMI2, AVX2/AVX-512, PCLMUL/VPCLMUL on x86; PMULL/CRC32 on arm) and falls back to portable code.
`ZPQ_GZIP_STD` set to anything but `0` reads GZIP pages with Zig's `std.compress.flate` instead, to compare
the two or to fall back.

Local changes are kept as patch files in `vendor/libdeflate/patches/`, each applied to the tree and listed here.

- `0001-export-sym-overridable.patch` (`lib/lib_common.h`): a `LIBDEFLATE_EXPORT_SYM` the build defines wins over
  the default-visibility attribute. `libdeflateLibrary` defines it empty for libzpq's archives, which are compiled
  with hidden visibility so the shared library exports its own API alone; without it the file is upstream's.

To check the tree against the release: clone `ebiggers/libdeflate` at `v1.26`, apply the patches with `patch -p1`,
and compare its `lib`, `libdeflate.h`, `common_defs.h` and `COPYING` with `vendor/libdeflate`.

## lz4 (`vendor/lz4`, lz4/lz4 1.10.0)

`lib/lz4.c`, `lib/lz4.h` and `lib/LICENSE` from the v1.10.0 tag, unmodified. zpq builds `lz4.c` (`lz4Library` in
`build.zig`) and calls `LZ4_compress_default` to write LZ4_RAW pages: the format's reference block encoder,
deterministic for a given input. Reading stays with zpq's own decoder (`src/core/parquet/lz4.zig`), which also parses
the Hadoop and frame containers the deprecated LZ4 codec appears in. No local changes.

To check the tree against the release: clone `lz4/lz4` at `v1.10.0` and compare its `lib/lz4.c`, `lib/lz4.h` and
`lib/LICENSE` with `vendor/lz4`.


## mimalloc (`vendor/mimalloc`, microsoft/mimalloc 3.6.0)

`LICENSE`, `include/` and `src/` from the v3.6.0 tag, unmodified: the release tarball
`https://github.com/microsoft/mimalloc/archive/refs/tags/v3.6.0.tar.gz`, sha256
`c663101ba193b5b823c8541c1b719ab67e3ebf9976e425a02359a5cad5e52990`. zpq builds `src/static.c`, upstream's single
translation unit (`mimallocLibrary` in `build.zig`), for musl release builds only (`usesMimalloc`), where it is the
process allocator (`core.memory.processAllocator`). It is built without `MI_MALLOC_OVERRIDE`, so `malloc` stays
musl's for the C libraries, and with upstream's option defaults: freed pages are kept for reuse and purged
(`MADV_DONTNEED`) after `purge_delay`, 1 s; arenas reserve address space 1 GiB at a time and commit it as touched.
mimalloc reads `MIMALLOC_*` environment variables at start, as upstream does. No local changes.

To check the tree against the release: unpack the tarball above (checking its sha256) and compare its `LICENSE`,
`include` and `src` with `vendor/mimalloc`.
