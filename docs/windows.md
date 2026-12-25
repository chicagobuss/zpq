# Windows installation

There's no Windows build of 0.7.0. [0.6.4](https://github.com/chicagobuss/zpq/releases/tag/v0.6.4) runs on Windows.
Before you write Parquet with it, read the next section.

## Files that 0.6.4 writes

zpq 0.6.0 to 0.6.4 can write incorrect statistics into a Parquet file. The values are right, but zpq and other readers use
the statistics to decide what to skip, so a filter on such a file can miss rows. It can happen when zpq does one of these:

- **It joins small row groups into larger ones,** as it does when it writes many small files into one, and the originals
  have one of these:
  - text beyond ASCII, unsigned integers or fixed-length DECIMAL, with only the old `min` and `max` in their statistics.
    Impala and parquet-mr from 1.10 on write such files, and so do some programs that leave out `created_by`.
  - FLOAT or DOUBLE with statistics in the page headers
  - INTERVAL or GEOMETRY
- **It changes a file with `UPDATE`,** and the file has long strings, geospatial columns, or pages of floats that are all
  NULL or NaN.

Read such a file with `--scan-all`, in 0.6.4 too: zpq then tests every row and believes no statistics. To repair it, write
it again from its original inputs with 0.7.0 on Linux or macOS. If you have to stay on Windows, keep the originals, and
query them instead of the joined or updated file.

## Install 0.6.4

Download `zpq-x86_64-windows-gnu.zip` and its `.sha256` file from the 0.6.4 release.
In PowerShell, compare `Get-FileHash .\zpq-x86_64-windows-gnu.zip -Algorithm SHA256`
with the digest in the checksum file. Extract the archive, then run `bin\zpq.exe --version`.
Add the extracted `bin` directory to your user PATH if you want to run `zpq` from other directories.

For example, from the extracted directory:

```powershell
.\bin\zpq.exe query .\data.parquet --aggregate 'count(*)'
.\bin\zpq.exe query .\data.parquet --output .\copy.parquet
```

The x86-64 Windows build uses Windows certificate chain policy for HTTPS. UPDATE works on local files. It checks the input before replacing it and checks the replaced backup for concurrent changes. If it detects a change, it restores the backup and reports an error. If restoration fails, the error names the retained backup.

## 0.7.0 on Windows

You can't build 0.7.0 on Windows. The CLI cross-builds from Linux (`-Dtarget=x86_64-windows-gnu`), while `libzpq` and `zpq-lambda` are not built for Windows. Pilot CI runs only unit tests (`zpq-core-test.exe`, `zpq-cli-test.exe`) and `zpq.exe --version`; the oracle, corpus, OS, and `libzpq` suites are untested on Windows.
