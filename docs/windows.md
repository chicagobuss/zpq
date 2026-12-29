# Windows installation

## Install

Download `zpq-x86_64-windows-gnu.zip` and `zpq-x86_64-windows-gnu.zip.sha256` from the
[latest release](https://github.com/chicagobuss/zpq/releases/latest) (on older x86-64 CPUs without AVX2, use
`zpq-x86_64-windows-gnu-compat.zip` instead; the default archive targets x86-64-v3 and checks at startup).
In PowerShell, compare `Get-FileHash .\zpq-x86_64-windows-gnu.zip -Algorithm SHA256`
with the digest in the checksum file. Extract the archive, then run `.\bin\zpq.exe --version`.
Add the extracted `bin` directory to your user PATH if you want to run `zpq` from other directories.

For example, from the extracted directory:

```powershell
.\bin\zpq.exe query .\share\zpq\tiny.parquet --aggregate 'count(*)'
.\bin\zpq.exe query .\share\zpq\tiny.parquet --output .\copy.parquet
```

## Signing and Smart App Control

`zpq.exe` isn't signed, so Windows Smart App Control blocks it on systems where Smart App Control is enabled. Windows
Defender SmartScreen may also warn on first run.

## Differences and limits on Windows

- **Speed:** Windows is slower than Linux on the same hardware. Across seven warm queries on a 40-million-row Parquet
  file on a 16-core Windows 11 laptop (shipped x86-64-v3 builds, 5 alternating rounds), Windows took 1.1× to 1.6× as
  long as Linux in WSL at the default 16 workers (median 1.4×, geometric mean 1.36×; 0.9× to 1.6× with `-j 16`,
  geometric mean 1.29×). About 20–25 ms of each short call is Windows process startup, compared with about 1 ms on
  Linux.
- **CLI only:** `libzpq` and `zpq-lambda` aren't built for Windows.
- **Memory default:** Without `--max-memory`, zpq uses 80% of the smaller of available physical memory and available
  commit limit, at least 40 MiB (see [capabilities](capabilities.md)).
- **HTTPS and `UPDATE`:** The Windows build uses Windows certificate chain policy for HTTPS (S3 and Azure). `UPDATE`
  works on local files: it checks the input before replacing it and checks the replaced backup for concurrent changes,
  restoring the backup on conflict or naming the retained backup if restoration fails.
- **Files written by 0.6.4:** Parquet files written by 0.6.0 to 0.6.4 can carry incorrect statistics if they joined
  small row groups or ran `UPDATE`; 0.7.1 can read them with `--scan-all` or rewrite them
  ([which files, and what to do](statistics-trust.md#files-written-by-060-to-064)).

## Building for Windows

You can't build zpq natively on Windows yet. Cross-build the CLI from Linux or macOS with Zig 0.17.1 or a later 0.17
release:

```sh
zig build cli -Dtarget=x86_64-windows-gnu -Doptimize=ReleaseFast -Dstrip=true
```
