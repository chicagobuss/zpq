# Checking zpq on macOS

The macOS CLIs are cross-compiled on Linux (`zig build -Dtarget=aarch64-macos -Doptimize=ReleaseFast cli`, likewise
`x86_64-macos`; the build fetches the pinned macOS BoringSSL prebuilts, or uses `vendor/boring_tls/prebuilt/<target>`
when present). CI runs native macOS runners on both Apple silicon (`macos-15`) and Intel macOS (`macos-15-intel`). The fleet carries broader checks to a real Mac.

Local file I/O goes through `src/local_fs.zig` (`std.posix`, libc on every zpq binary), so the same code serves Linux
and macOS. Linux-only fast paths include batched `getdents64` directory reads behind glob expansion (macOS lists
directories with `std.Io.Dir`), `copy_file_range` block sharing, `posix_fadvise`, and the epoll loop (`src/io/epoll.zig`,
whose tests skip elsewhere). Shipped release archives target macOS 11.0 (`-Dtarget=aarch64-macos.11.0`), whereas an
unversioned local `-Dtarget=aarch64-macos` build defaults to macOS 15.0 (Zig 0.17's default).

## Checking on a Mac

```bash
tools/check/fleet.sh --host MAC          # or --release, which includes hosts the inventory marks manual
```

The fleet script cross-builds the `aarch64-macos` bundle on a Linux builder: `zpq-check` and the ReleaseFast `zpq`
(with `--full`, the Debug unit-test executables and `libzpq` too). It fails if `llvm-objdump` finds a raw `svc`/`syscall`
instruction in any of them: macOS code reaches the kernel through libSystem, so one would be a Linux syscall that
survived. On the Mac every case runs answers-only and the answers manifest must equal the Linux reference's, case for
case (`zpq-check manifest-diff`, and `fleet_compare.py` for ARM comparisons); with `--full` the unit-test executables run under `zpq-check stage` too. A Mac has
no GNU `timeout`, which the runner bounds each CLI point with: the host script supplies `gtimeout` or a Perl alarm.

CI's `macos-15` (Apple silicon) and `macos-15-intel` (x86_64) runners run native shards in `.github/workflows/platform-gate.yml` (units, corpus, CPU, and on Apple silicon the full cases, OS, and libzpq shards).
