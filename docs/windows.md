# Windows installation

0.7.0 has no Windows prebuilt binary; [0.6.4](https://github.com/chicagobuss/zpq/releases/tag/v0.6.4) remains available for Windows.

On 0.7.0 source, native compilation on Windows is unsupported. The CLI cross-builds from Linux (`-Dtarget=x86_64-windows-gnu`), while `libzpq` and `zpq-lambda` are not built for Windows. Pilot CI runs only unit tests (`zpq-core-test.exe`, `zpq-cli-test.exe`) and `zpq.exe --version`; the oracle, corpus, OS, and `libzpq` suites are untested on Windows.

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
