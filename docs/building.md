# Building zpq

Toolchain, recipes, release archives and a local Homebrew rehearsal.

Requires a Zig 0.17.x release (not master), with 0.17.1 as the minimum in `build.zig.zon`. On Linux x86-64, `just bootstrap` installs
the pinned toolchain (sha256-checked against ziglang.org's published digest) to `~/.zvm/0.17.1` and warms the build. The first release CLI or Lambda build fetches prebuilt BoringSSL artifacts from
R2 and checks them against the sha256 digests in `vendor/boring_tls/prebuilt.sha256`; `just fetch-deps` stores them in
`vendor/boring_tls/prebuilt/` for offline builds. `libzpq` and `test-core` compile BoringSSL from source. No system OpenSSL.

```bash
just build           # ReleaseFast — both binaries
just check           # the commit gate: fixtures, unit tests, every case against DuckDB
just full            # the full gate (tools/check/README.md)
just test-integration  # Lambda integration tests
just lambda-build    # static musl Lambda zips (ReleaseFast), both archs
just lambda-deploy zpq-filter-s3 x86_64   # push to AWS
```

`zpq --version` reports the release the binary was built from.

The CLI is `zig-out/bin/zpq`; the Lambda bootstrap is `zig-out/bin/zpq-lambda`. Tagged releases ship the CLI for Linux
and macOS (x86_64 and arm64 as `zpq-<target>.tar.gz`, with Linux also packaged as `.deb` and `.rpm`) and Windows
(`zpq-x86_64-windows-gnu.zip` and `zpq-x86_64-windows-gnu-compat.zip`), each with a `.sha256` checksum and
`release.json`, on the GitHub Release, where `releases/latest/download/zpq-<target>.tar.gz` (or `.zip`) always names
the newest, and at `https://pub-4d2e7e2925bb43dc9d3c0323d6d61a84.r2.dev/releases/latest/<asset>` (or
`releases/v<version>/`). The Windows binaries are cross-built from Linux and aren't signed, so Smart App Control
blocks them; Windows takes 1.1× to 1.6× as long as Linux in WSL on the same 16-core laptop (median 1.4× across seven
warm queries on 40 million rows at the default 16 workers), and `libzpq` and `zpq-lambda` aren't built for Windows.
See [Windows installation](windows.md).
Linux and Windows x86_64 builds target x86-64-v3 (AVX2); the -compat archives run on any x86-64.
An archive holds the binary, the man page, completions, `tiny.parquet` and the guides under
`share/doc/zpq/`. `python3 tools/package_release.py --tag v<version>-rc2` builds a release candidate (`--tag` must match
`build.zig.zon`'s `.version`): the tag's suffix goes into `zpq --version`, the binary's `created_by` and `release.json`
(`zig build -Dprerelease=rc2` does the same for a local build). A final tag (`v<version>`) builds exactly as without `--tag`.

For a private local Homebrew rehearsal, pass the release manifest as the generator's positional argument.
Keep the tarballs beside that manifest and use their directory as the local URL prefix:

```bash
python3 tools/homebrew_formula.py /absolute/path/to/releases/release.json \
  --base-url file:///absolute/path/to/releases --out local-tap/Formula/zpq.rb
```
