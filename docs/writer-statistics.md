# Writer-version statistics policy

zpq classifies every file's `created_by` into three states — **proven**, **unknown**, and **defective**:

- **Proven writers** have been verified in upstream source and against real files with awkward values (`NULL`, `NaN`,
  infinities, `-0.0`). Their `null_count` and `FLOAT`/`DOUBLE`/`FLOAT16` bounds are believed by default, and writers
  verified to finish every repeated record within its page also have their list `OffsetIndex` believed.
- **Unknown writers** (unlisted, unversioned, or older than the verified version — including missing `created_by` and
  `parquet-mr compatible Photon ...`) lose only `null_count` and `FLOAT`/`DOUBLE`/`FLOAT16` bounds by default. Ranges
  of integers, dates, timestamps, texts, binary and decimals stay believed unless a known-defect rule applies (for
  example, `@dsnp/parquetjs`, `parquet.js`, `parquets`, and `php-parquet` decline all bounds, including signed integers
  and dates). Passing `--trust-stats` believes unknown writers' `null_count` and float bounds too, and `zpq inspect`
  does not warn about them as defective (its `--format json` output still reports `bounds_usable` under the default
  policy).
- **Defective writers** decline the specific claims that writer is known to get incorrect: bounds as limits (all bounds,
  or non-equal bounds), bounds as exact present values, or null counts. Neither pruning nor `--trust-stats` uses those
  statistics, except in files written by `zpq` before 0.7.2, where `--trust-stats` overrides the default rule on read.
  `zpq inspect` flags all of these writers with `bad_statistics`.

Decoded values and structural row counts keep their existing semantics. Chunk statistics and page indexes use the same
table; one affected page drops its index as a whole. Raw input metadata remains available for inspection.

**zpq's signature stands only under statistics that zpq computed itself or took from a proven writer.** A plain copy of
a single file without recompression keeps the first writer's `created_by` and its carried claims (stripped only for
known defects and unproven weak claims as before). Whenever an output may be signed `zpq version 0.7.2` — recompression
(`--codec`), multi-file merges, or filtered queries that copy whole row groups — every copied chunk whose source column
is not proven strips all carried claims (footer and page-header statistics, page indexes, `encoding_stats`, and carried
Bloom filters; freshly requested `--bloom-filter` filters stay), even if `--trust-stats` is passed. Recompressed or
merged copies from unknown writers therefore have no ranges until rewritten with `zpq repack IN -o OUT`.

If your writer is not on the proven list below, you can pass `--trust-stats` when you know its statistics are accurate,
rewrite a file once with `zpq repack IN -o OUT` to recompute statistics from the values under `zpq version 0.7.2`, or
share a small test file from that writer containing `NULL`, `NaN`, infinities and `-0.0` so its source and output can
be checked and listed.

Whoever wrote a file, three structural checks apply without naming any writer:
1. A bound has to be as long as a value of its column: 4 bytes for INT32 and
   FLOAT, 8 for INT64 and DOUBLE, and the column's length for a fixed-length
   DECIMAL or FLOAT16. Other fixed-length values order byte by byte, so their
   bounds may be shorter, but not longer or empty. A chunk with any other bound
   counts as one without statistics, even if that bound is one zpq wouldn't
   read, and one such page drops its index as a whole.
2. A `ColumnIndex` page on a non-repeated column flagged all-null whose
   `null_count` does not match its page row count contradicts itself and drops
   the index whole on read, copy, coalesce and `UPDATE`.
3. Whenever copy, coalesce, mixed-order output or `UPDATE` strips written
   bounds, any `null_count` that contradicted those bounds (`null_count ==
   num_values` beside written bounds, or out of range) is dropped before the
   bounds are removed, so stripping bounds never turns a refuted all-null count
   into an uncontradicted one for any writer.

`writer_statistics.mayRestrict` checks the same table as `policy()` so proven
writers skip the per-leaf provenance walk at footer read time.

## Proven writers

| Writer (`created_by`) | `null_count` since | `FLOAT`/`DOUBLE`/`FLOAT16` bounds since | Whole-list `OffsetIndex` since | Evidence |
| --- | --- | --- | --- | --- |
| `zpq version X.Y.Z` | `0.7.2` | `0.7.2` | `0.7.2` | Encodes fresh type-ordered bounds, `null_count`, and `nan_count`; strips foreign unproven/defective stats on copy/coalesce/recompress; finishes lists in-page |
| `parquet-cpp-arrow version X.Y.Z` | `6.0.0` | `4.0.0` | `12.0.0` | 19 PyArrow releases (`0.17.1`..`27.0.0`) tested across `NULL`, `NaN`, `-0.0`, `±Inf`, dict/plain, V1/V2; `ARROW-12513` fixed in `6.0.0` (accepts StarRocks' `starrocks-<ver>` suffix) |
| `parquet-cpp version X.Y.Z` | — | `1.3.0` (numeric) | — | PyArrow `0.17.1`..`3.0.0` (`1.5.1-SNAPSHOT`) float bounds sound; `null_count` unversioned and broken on dict `BYTE_ARRAY` |
| `parquet-mr version X.Y.Z` | `1.0.0` | `1.10.0` | `1.11.0` | 8 standalone `parquet-mr` (`1.8.3`..`1.15.2`) and 5 Spark (`3.3.4`..`4.3.0`) releases tested; `PARQUET-1246` fixed in `1.10.0` (accepts `-databricks*`, `-dataproc` suffixes; excludes `parquet-mr compatible Photon ...`) |
| `parquet-mr-trino version X[.Y[.Z]]` | `484` | `484` | — | Trino `484` checked across 1.45M rows (`NaN`, `±Inf`, all-`NULL`, `-0.0`, 24 row groups); `352` wrote `NaN` as max, and versions between have not been checked |
| `parquet-rs version X.Y.Z` | `38.0.0` | `38.0.0` | `41.0.0` | DataFusion/Arrow Rust releases `38.0.0`..`56.0.0` tested across `NULL`, `NaN`, `-0.0`, `±Inf`, V1/V2 |
| `datafusion version X.Y.Z` | `43.0.0` | `43.0.0` | — | DataFusion `43.0.0`..`56.0.0` tested across `NULL`, `NaN`, `-0.0`, `±Inf`, V1/V2 |
| `delta-rs version [py-]X.Y.Z` | `0.32.0` / `py-1.5.1` | `0.32.0` / `py-1.5.1` | `0.32.0` / `py-1.5.1` | `deltalake 1.5.0` already stamped compacted and z-ordered files `delta-rs version py-1.5.0`, while standard writes switched in `rust-v0.32.0` / `python-v1.5.1` on `parquet-rs >= 58` (floor stays `0.32.0` / `py-1.5.1`); `deltalake 1.7.0` (`py-1.7.0`) verified across multi-RG/multi-page `NULL`, `NaN`, `-0.0`, `±Inf`, dict/plain, V1/V2 and lists |
| `DuckDB version [v]X.Y.Z` | `1.1.0` | any version | — | 17 DuckDB releases (`0.4.0`..`2.0.1`) tested; multi-RG `null_count` fixed in `0.10.1`, versioned banner starts in `1.1.0` |
| `DuckDB` (bare) | — (defective) | all | — | Float bounds sound in `0.4.0`..`1.0.0`; `null_count` defective in `0.4.0`..`0.10.0` |
| `Polars (python) version X.Y.Z` | `2.1.0` | `2.1.0` | any version | Polars PRs `#29868` (`NaN`) and `#30199` (`UInt32`/`UInt64`) landed in `py-2.1.0`; `2.1.0` and `2.2.0` tested sound |
| `Polars (standalone)` / `Polars (cli) version X.Y.Z` | `0.56.0` | `0.56.0` | any version | Rust Polars counterpart of `py-2.1.0` fixes (`#29868`, `#30199`) |
| `Polars` (bare) / `Arrow2 - Native Rust implementation of Arrow` | — (defective) | — (defective) | all | Verified to keep repeated records in-page; statistics defective (see below) |
| `fastparquet-python version X.Y.Z` | `0.7.2` | `0.7.2` | — | 9 releases (`0.7.2`..`2026.11.0`) tested across `NULL`, `NaN`, `-0.0`, `±Inf` |
| `ClickHouse vX.Y.Z...` / `ClickHouse version X.Y.Z` | `24.8.0` (numeric) | `24.8.0` (numeric) | — | `chdb` `24.8.4.1-lts`, `25.5.2.1-stable`, `26.12.1` tested sound (`24.8` all-NaN `(+inf, -inf)` caught by `min > max`) |
| `parquet-go version X.Y.Z` (Apache `arrow-go`) | `18.4.0` | `18.4.0` | `18.8.0` | `arrow-go` `v18.4.0`, `v18.9.0` tested sound; list `OffsetIndex` fixed in `v18.8.0` (excludes `parquet-go version latest` and bare `parquet-go`) |
| `github.com/parquet-go/parquet-go version X.Y.Z` (Segment) | `0.24.0` | `0.28.0` | — | 8 releases (`v0.24.0`..`v0.34.2`) tested; float `NaN` min/max bug fixed in `v0.28.0` |
| `hardwood version X.Y.Z[.Final]` | `1.1.0` | `1.1.0` | `1.0.0` | `1.1.0.Final` tested with mixed/all-`NaN` `FLOAT`/`FLOAT16`, dict `NULL`s, `FLBA DECIMAL`, `UInt32`; `.Final` sorts as `1.1.0` so `Beta`/`CR` stay excluded |

We have not checked a file written by Amazon Athena; Athena v3 signs with Trino's name, and unless it gives version 484
or later, zpq doesn't use its NULL counts and FLOAT/DOUBLE ranges to skip rows. Pass `--trust-stats` to use them if you
know your writer.

Notable writers intentionally left **unknown** (not proven): Databricks Photon (`parquet-mr compatible Photon ...`, no
public float-NaN file audited), Meta Velox (`parquet-cpp-velox version 0.0.0`, unversioned and fixed `±Inf` bounds in
`#14603`), Apache Impala (`IMPALA-15640` fixed cumulative `BOOLEAN` `null_count` across files in late 2026), NVIDIA
cuDF / `RAPIDS Spark Plugin` (`#12938` null_count, `#22818` NaN, open `±Inf` identity bounds, unversioned Spark banner),
and Apache Doris and Presto (no real files checked).

Independent package writers checked with 0 incorrect answers by default and intentionally kept **unknown** (no extra
trust granted): `carquet` 0.7.2..0.9.0 (`Carquet`, unversioned; 0.7.2 checked on default files without decimals),
`parquet-typescript` 0.4.0 (`parquet-typescript`), `piko-parquet` 0.3.1 (`piko-parquet`), `flow-php/parquet` 0.48.0
(`flow-php parquet version 1.0.0+no-version-set`), `nanoparquet` 0.5.2 (`https://github.com/gaborcsardi/nanoparquet`),
`herringbone` 1.0.0 (`herringbone-ruby 1.0.0`), `github.com/parquet-tools/parquet-go` v0.0.6
(`github.com/parquet-tools/parquet-go`), `github.com/fraugster/parquet-go` v0.12.0 (`parquet-go`, unversioned; omits
byte bounds and compares `UINT_32`/`UINT_64` as signed so chunks crossing `2^31`/`2^63` emit inverted bounds rejected by
zpq), and `Parquet2.jl` 0.2.37 (`Parquet2.jl`, opt-in `compute_statistics=true`). Checked independent writers that emit
no ranges by default: `Parquet2.jl` (default), `Parquet.jl` 0.8.6 (`Parquet.jl 0.7.0`), `tavolato`, `tiny-parquet`
(empty `created_by`), and `@addmaple/parquet-lite` (empty `created_by`).

## Known writer defects

| Writer | Columns | Declined claims | Cause |
| --- | --- | --- | --- |
| `parquet-cpp` before 1.3.0 | Non-signed-order | Bounds as limits (unless equal) | PARQUET-1025: signed bytewise comparison |
| `parquet-cpp` (through 1.5.1-SNAPSHOT, PyArrow <= 3.0.0) | `BYTE_ARRAY` / `FIXED_LEN_BYTE_ARRAY` `DECIMAL` | Bounds as limits and exact values | PARQUET-1655: signed-byte comparison of two's-complement decimal bytes (fixed in Arrow 4.0.0) |
| `parquet-cpp` (all) and `parquet-cpp-arrow` before 6.0.0 | Dictionary `BYTE_ARRAY` | Null count and exactness (bounds stay limits) | ARROW-12513 / ARROW-11634: direct dictionary path wrote `null_count = 0` and full-dictionary bounds including unreferenced entries |
| `parquet-mr` before semantic version 1.8.0 | `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` | All (bounds, exactness, null count) | PARQUET-251: reused buffers corrupted binary statistics (CDH backport banner ignored, matching Arrow) |
| `parquet-mr` before 1.10.0 | Non-signed-order | Bounds as limits (unless equal) | PARQUET-686: signed bytewise comparison |
| `parquet-mr` before semantic version 1.10.0 | `FLOAT`, `DOUBLE`, `FLOAT16` | Bounds as limits and exact values | PARQUET-1246: `NaN` poisoned page/chunk min/max updates, leaving finite bounds that excluded later values |
| `zpq` before semantic version 0.7.2 | All | All by default. `--trust-stats` overrides this on read, but `zpq inspect` still flags the file, and 0.7.2 strips them when it writes a copy under its own name | Copies, recompressions and merges before 0.7.2 could carry any foreign writer's false statistics under `zpq`'s name, including signed integers (`@dsnp/parquetjs`, `parquet.js`) and dates (`php-parquet`), and < 0.6.0 wrote unsigned `BYTE_ARRAY` `DECIMAL` bounds |
| `parquet-go version latest` (`xitongsys/parquet-go`) | All | All (bounds, exactness, null count) | Dictionary pages check row 0 for `null_count`, plain pages skip row 0, float bounds corrupt on `NaN`, `ColumnIndex` shifts dictionary pages |
| `github.com/parquet-go/parquet-go` before 0.28.0 (Segment) | `FLOAT`, `DOUBLE`, `FLOAT16` | Bounds as limits and exact values | `NaN` reset running min/max (`minFloat64`/`maxFloat64` and `VMINPD`/`VMAXPD`), leaving finite bounds that excluded earlier values |
| `Parquet.Net` (through 6.1) | `STRING`/`UTF8`/`JSON`/`ENUM` | Bounds as limits (unless equal) | UTF-16 code-unit order instead of UTF-8 byte order |
| `Parquet.Net` (through 6.1) | `TIMESTAMP` (all units: `MILLIS`, `MICROS`, `NANOS`) | Bounds as limits and exact values | `TryEncode(DateTime)` wrote `ToUtc().ToUnixMilliseconds()` while `Encode` wrote local time for `MILLIS` and column unit for `MICROS`/`NANOS` |
| `hyparquet` (unversioned) | `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` | Bounds as limits and exact values | `hyparquet-writer` <= `0.15.6` cut `min_value`/`max_value` to 16 bytes/UTF-16 code units without rounding `max_value` up (and could split surrogate pairs); <= `0.16.8` compared `STRING` bounds in UTF-16 order |
| `hyparquet` (unversioned) | `INT32` `DECIMAL` | Bounds as limits and exact values | `hyparquet-writer` <= `0.16.8` serialized `INT32` `DECIMAL` statistics with `DataView.setFloat32` instead of `setInt32` |
| `@dsnp/parquetjs` (unversioned; also `@shanghaikid/parquetjs` and forks) | All (including signed integers and dates) | Bounds as limits and exact values, and `ColumnIndex` including `null_pages` (`null_count` stays unknown) | UTF-16 string order; JSON columns compare objects with `>` (`min == max == row[0]`); string-fed `INT64` values ordered as text; cumulative `null_pages` flags full pages all-null after an all-null page |
| `parquet.js` (unversioned; `parquetjs-lite`, `parquetjs` and forks) | All (including signed integers and dates) | Bounds as limits and exact values, and `ColumnIndex` including `null_pages` (`null_count` stays unknown) | `parquetjs-lite` shares the UTF-16 string, JSON object `>`, and string-fed `INT64` bound defects (`parquetjs` writes no bounds) |
| `parquets` (unversioned; `@dobesv/parquets`, `parquets` and forks) | All (including signed integers and dates) | Bounds as limits and exact values, and `ColumnIndex` including `null_pages` (`null_count` stays unknown) | `@dobesv/parquets` includes PLAIN's 4-byte length prefix inside `BYTE_ARRAY` bounds, breaking even plain ASCII (`parquets` writes no bounds) |
| `php-parquet` (unversioned; `codename/parquet`, `jocoon/parquet`) | All (including signed integers and dates) | Bounds as limits and exact values, and `ColumnIndex` including `null_pages` (`null_count` stays unknown) | `OtherExtensions::ToUnixDays`/`ToUnixMilliseconds` drop the minus sign before 1970 while `compare()` orders chronologically, leaving finite non-inverted `DATE`/`TIMESTAMP` bounds that exclude values near 1970; PHP `<=>` returns `1` for `NaN` in both directions so `NaN` resets running `min` and later finite values exclude smaller earlier floats; `ByteArrayDataTypeHandler::compare()` returns `0` |
| `Polars` (bare, 0.19 .. 1.44.2 / 2.0.0-rc.1) | `FIXED_LEN_BYTE_ARRAY` `DECIMAL` | Bounds as limits and exact values | Unsigned bytewise comparison of signed two's-complement decimal bytes |
| `Polars` (bare) and `Polars (python)` < 2.1.0, `Polars (standalone)`/`(cli)` < 0.56.0 | `FLOAT`, `DOUBLE`, `FLOAT16` | All (bounds, exactness, null count / `null_pages`) | Polars PR #29868: `NaN` written as bounds (<= 1.26) or pages with `NaN` flagged `null_pages = true` and omitted from chunk bounds (1.28 .. 2.0.0) |
| `Polars` (bare) and `Polars (python)` < 2.1.0, `Polars (standalone)`/`(cli)` < 0.56.0 | `UInt32`, `UInt64` | Bounds as limits and exact values | Polars PR #30199: page bounds merged as signed `i32`/`i64` (`UInt8`/`UInt16` stay trusted) |
| `Polars` (bare), dictionary chunk (any type) | Any | Positive `null_count` (0 stays trusted under `--trust-stats`; all `null_count` ignored by default) | Polars 1.38.1 .. 1.44.2 wrote `true_nulls * pages` into dictionary chunks and `true_nulls` into every page; 0 stays exact |
| `Polars` (bare), footer version 2 | Dictionary `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` | Null count (including 0) and exactness (bounds stay limits) | Inherited `arrow2` `dictionary.rs` shadowed `array.values()` (`null_count = 0`); fixed in Polars 0.20.15 (PR #14818), footer switched from version 2 to 1 in 0.20.31 (PR #16125) |
| `Polars` (bare), footer version 1 | Dictionary `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` | Exactness and positive `null_count` (bounds stay limits) | `Categorical` chunks included unreferenced dictionary entries in `min_value`/`max_value` through at least 1.30.0 |
| `Arrow2 - Native Rust implementation of Arrow` | `FLBA` `DECIMAL`, `FLOAT`/`DOUBLE`/`FLOAT16`, `UInt32`/`UInt64`, dictionary `BYTE_ARRAY`/`FLBA` | Same as bare `Polars` (`null_count` and exactness declined on dictionary bytes for any footer version) | Upstream `arrow2` (archived at 0.18.0) had all four defects |
| `DuckDB` (bare, 0.4.0 .. 1.0.0) | All | Null count only (float bounds stay proven) | `null_count` summed across row groups (fixed in 0.10.x, unversioned banner through 1.0.0) |

Unlike parquet-mr's CDH exception for `[1.5.0-cdh5.5.0, 1.5.0)`, zpq conservatively
rejects all pre-1.8 binary statistics, as Arrow does. Numeric version boundaries
for the ordering rule ignore suffixes, as Arrow does. Semantic boundaries order
prereleases before releases; trailing `.Final` (Hardwood) sorts as the release
itself. Existing checks still refuse deprecated signed-byte extrema where they
do not express the type's order, even if equal. This policy only removes claims;
it never makes previously unreadable bounds usable.

`created_by` parsing is allocation-free and case-sensitive. Exact application names,
ASCII whitespace, optional `(build ...)` (with or without a separating space),
numeric major/minor/patch (omitted minor or patch becomes zero), optional leading
`v` for DuckDB and ClickHouse, optional leading `py-` for `delta-rs`, and rc/prerelease/build suffixes are recognized.
Parsing must succeed completely before a version satisfies a proven floor. A
recognized versioned application with a missing or malformed version carries no
version: it fails every proven floor and triggers its old-writer defect rules.
Missing/empty `created_by` or an unlisted application is **unknown** (never
defective): it loses `null_count` and float bounds by default and is believed
under `--trust-stats`.

When `FileMetaData.key_value_metadata` contains `original.created.by` (as written
by Java's `ParquetRewriter`), the policy intersects both `created_by` and
`original.created.by`, evaluating `original.created.by` conservatively under
footer version 2 rules since a rewriter replaces the footer version. Copy tools
such as `parquet-concat` replace `created_by` and drop `key_value_metadata`
without leaving any trace; `--scan-all` is the way out when a file was copied
that way.

Sources: Arrow's [ApplicationVersion parser and HasCorrectStatistics](https://github.com/apache/arrow/blob/main/cpp/src/parquet/metadata.cc),
[logical sort orders](https://github.com/apache/arrow/blob/main/cpp/src/parquet/types.cc),
PARQUET-1655 (`79d1f44911`), ARROW-12513 (`64ed8ae1ae`) / ARROW-11634,
parquet-mr's [CorruptStatistics](https://github.com/apache/parquet-java/blob/master/parquet-column/src/main/java/org/apache/parquet/CorruptStatistics.java)
and [SemanticVersion](https://github.com/apache/parquet-java/blob/master/parquet-common/src/main/java/org/apache/parquet/SemanticVersion.java),
Polars PRs #14818 (`9510c22b68`), #16125 (`be57336621`), #29106, #29868 (`ba0fa1901d`), and #30199 (`d1316ed9c8`).

Copied pages keep their encoded bodies and CRCs. Policies that only decline
exactness clear `is_min_value_exact` and `is_max_value_exact` in the footer and
leave page bytes and `ColumnIndex` untouched. Policies that decline bounds or
null counts strip affected page-header statistics with bounded stack scratch
without decompressing or buffering the page, update offsets and size totals, and
drop optional indexes if the layout changes or the policy declines them.
Recompressed pages apply the same policy and drop the old payload CRC.
