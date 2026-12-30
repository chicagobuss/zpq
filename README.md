# zpq

zpq is a small Unix tool for Parquet. It queries, joins, filters, aggregates and rewrites Parquet files on your disk, on S3
or on Azure Blob Storage, and reads local CSV files too. Rows come out as NDJSON, JSON, CSV, Arrow or Parquet, ready for the
next tool in the pipe.

<!-- examples:first -->
```console
$ zpq query --query "SELECT SearchPhrase, count(*) AS c FROM 'hits_0.parquet' \
  WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 3"
{"SearchPhrase":"ведомосквы вместу","c":4943}
{"SearchPhrase":"ведомосквы вы из","c":2471}
{"SearchPhrase":"ведомосквиталия страции","c":2026}
```
<!-- examples:first:end -->

It's fast because it's lazy: zpq skips all work that it can prove the answer doesn't need. It looks at a file's footer and
statistics first, and then reads only the pages that matter. The answer is exact all the same. DECIMAL values stay
integers, and you get the same rows in the same order with any number of threads.

zpq is one binary. The codecs, TLS and the SQL parser are compiled in, so there's no server, JVM or Python to set up.

## Similarity search

zpq runs exact nearest-vector search directly on Parquet files, local or on S3. Every row the filter keeps is compared
against the query vector; no database or index is needed. Find the ten articles nearest to article 42:

```bash
zpq query --query "
  SELECT id, title,
         cosine_distance(embedding, (SELECT embedding FROM 'news.parquet' WHERE id = 42)) AS distance
  FROM 'news.parquet'
  WHERE id <> 42
  ORDER BY distance LIMIT 10"
```

If you search the same files repeatedly, build an index. [What zpq can do](docs/capabilities.md) lists the
functions.

## How fast

We time zpq against the newest DuckDB and Polars, on ClickBench and a few hundred other queries. Every query runs in a new
process, so starting up counts for all three. [Benchmarks](https://zpq.chicagobuss.dev/numbers.html) has the results,
including the queries that zpq loses. [CHANGELOG.md](CHANGELOG.md) lists what got slower since the last release.

## What zpq isn't

zpq isn't a database or a dataframe library. It has no server, no transactions and no tables of its own, just files. Pair it
with DuckDB, Polars or Spark, and let zpq do the Parquet part.

- A query's groups, its rows to sort and all but one of the tables it joins have to fit into memory. `--max-memory` sets how
  much that may be. If a query runs out, zpq tries again in smaller pieces, and only then gives up with an error.
- Every `SELECT` needs a `FROM`, and there's no `FULL JOIN`, `NATURAL JOIN` or `LATERAL`.
  [What zpq can do](docs/capabilities.md) lists all the SQL.
- Inputs are files, globs or URLs. zpq doesn't read standard input, and all the files of a glob or a list need the same
  columns in the same order.
- JSON has no dates, so it gets the integers that the file stores. CSV gets dates as text.
- zpq believes a file's metadata about what it can skip, except NULL counts and float ranges from writers that we haven't
  checked. It doesn't take a file's statistics as an answer. `--scan-all` believes none of this metadata.
  `--trust-stats` believes those writers too, and answers from statistics where it can. With `--trust-stats`, `>`, `>=`
  and `ORDER BY ... DESC LIMIT` can also leave out rows with NaN, if the file doesn't say how many there are.
  [More about trust](docs/statistics-trust.md).

## Install

With Homebrew, on Linux or a Mac with Apple silicon:

```bash
brew install chicagobuss/zpq/zpq
```

Or take a binary from the [latest release](https://github.com/chicagobuss/zpq/releases/latest). The archives have no folder
of their own at the top, so give them one:

```bash
curl -sSL https://github.com/chicagobuss/zpq/releases/latest/download/zpq-x86_64-linux-musl.tar.gz \
  | (mkdir zpq && tar xz -C zpq)
export PATH="$PWD/zpq/bin:$PATH"
```

| Platform | Archive |
|---|---|
| Linux x86_64 (needs AVX2) | `zpq-x86_64-linux-musl.tar.gz` |
| Linux x86_64, older CPUs without AVX2 | `zpq-x86_64-linux-musl-compat.tar.gz` |
| Linux arm64 | `zpq-aarch64-linux-musl.tar.gz` |
| macOS, Apple silicon | `zpq-aarch64-macos.tar.gz` |
| macOS, Intel | `zpq-x86_64-macos.tar.gz` |
| Windows x86_64 (needs AVX2) | `zpq-x86_64-windows-gnu.zip` |
| Windows x86_64, older CPUs without AVX2 | `zpq-x86_64-windows-gnu-compat.zip` |

The release has `.deb` and `.rpm` packages as well (x86_64 needs AVX2): `sudo apt install ./zpq_0.7.2_amd64.deb` or
`sudo dnf install ./zpq-0.7.2-1.x86_64.rpm`. For ARM64, take the files with `arm64` and `aarch64` in their names.

**Windows:** The Windows zips ship the CLI only (`libzpq` and `zpq-lambda` aren't built for Windows). The binary isn't
signed, so Windows Smart App Control blocks it. Windows is slower than Linux (1.1× to 1.6× as long as Linux in WSL on
the same 16-core laptop across seven warm queries on 40 million rows at the default 16 workers, median 1.4×).
[Windows notes](docs/windows.md).

To build it yourself you need Zig 0.17.1 or a later 0.17 release, and nothing else. The first build downloads BoringSSL and
checks it against a pinned checksum.

```bash
git clone --branch v0.7.2 https://github.com/chicagobuss/zpq && cd zpq
zig build cli -Doptimize=ReleaseFast                                  # zig-out/bin/zpq
zig build cli -Doptimize=ReleaseFast -Dtarget=aarch64-linux-musl      # a static arm64 Linux binary, from anywhere
```

## First commands

`hits_0.parquet` is a public file from ClickBench with one million rows of web traffic:
[download it](https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet) (122 MB) to follow along.
[Getting started](docs/getting-started.md) does the same with a file of three rows, and there are
[more examples](https://zpq.chicagobuss.dev/examples.html) on the site.

<!-- examples:begin -->
Filter and aggregate with flags instead of SQL:

```console
$ zpq query hits_0.parquet --filter 'IsMobile = 1' \
  --aggregate 'count(*) AS n, count(DISTINCT UserID) AS users, avg(ResolutionWidth) AS width'
{"n":35239,"users":5146,"width":846.5504696501035}
```

Write Parquet with `-o`, then read it back as CSV:

```console
$ zpq query hits_0.parquet --filter "SearchPhrase <> ''" --select 'UserID, RegionID, SearchPhrase' -o phrases.parquet
$ zpq query phrases.parquet --limit 3 --format csv
UserID,RegionID,SearchPhrase
-9214751021948998350,2,авомосква веб каменисный
-9214751021948998350,2,авомосква веб каменисный
-9213728704863893851,103,чагин выпуска на волна 2 сезон 24 резюме онлайн
```

Read straight from S3. A glob reads all 100 files, and `count(*)` needs only their footers:

```console
$ S3_NO_SIGN_REQUEST=1 AWS_REGION=eu-central-1 zpq query \
  's3://clickhouse-public-datasets/hits_compatible/athena_partitioned/hits_*.parquet' --aggregate 'count(*) AS n'
{"n":99997497}
```

Look inside a file without reading its data:

```console
$ zpq inspect hits_0.parquet | head -9
hits_0.parquet: Parquet v1, 1000000 rows, 122446530 bytes, 2 row groups
  created_by: parquet-cpp version 1.5.1-SNAPSHOT; sorting_columns: unsupported
  row group 0: 450560 rows, 188923477 uncompressed bytes
    WatchID INT64 SNAPPY: 3883794/3883596 compressed/uncompressed bytes
      min=4611687214012840539 (unknown) max=9223369186199968220 (unknown); nulls=0
      index=absent/absent, Bloom=absent, dictionary fallback=present
      hint: page pruning unavailable: column index absent
      hint: compression saves no bytes: compressed >= uncompressed
      hint: dictionary fallback: mixed data encodings in encoding_stats
```
<!-- examples:end -->

`zpq query --help` lists the options, and `man zpq` says more about them.

## Not only a command

- **On AWS Lambda.** `zpq-lambda` is a static binary for the `provided.al2023` runtime that reads and writes S3 and Azure Blob
  Storage. `zpq fanout` splits one query over many of them. [Lambda, S3 and Azure](docs/lambda-and-s3.md).
- **From C or Python.** [libzpq](docs/libzpq.md) is a C library, and `python/zpq.py` uses it without a compiled extension. SQL and
  Arrow streams through libzpq are experimental.
- **In Spark.** `spark.read.format("zpq")` scans and pre-aggregates Parquet in zpq and hands the rows to Spark as Arrow.
  [The Spark data source](integrations/spark/README.md).
- **In Zig.** [Use zpq as a module](docs/zig-module.md).

## Documentation

- [Getting started](docs/getting-started.md), the first ten minutes.
- [What zpq can do](docs/capabilities.md): every type, function and join, and what isn't there.
- [Output](docs/output-format.md): formats, how each type prints, the summary and the exit codes.
- [CSV input](docs/csv.md), and [writing to S3 and Azure](docs/remote-output.md).
- [Profiling a query](docs/profiling.md).
- [How it works](https://zpq.chicagobuss.dev/how.html), on the site.
- [Source layout](docs/source-layout.md), if you want to read the code.

## Build and contribute

```bash
just build             # the CLI and the Lambda program
just check             # before each commit: unit tests, fixtures and every case against DuckDB
just full              # before a release (tools/check/README.md)
just test-integration  # Lambda
```

[AGENTS.md](AGENTS.md) has the rules for the code, for people as well as for coding agents.
[docs/building.md](docs/building.md) covers the toolchain, release archives and packages.

## License

MIT. [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) has the licenses of what zpq builds on.
