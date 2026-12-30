# Writer-version statistics policy

Known writer defects decline only the claims that writer is known to get
incorrect: bounds as limits (all bounds, or non-equal bounds), bounds as exact
present values, and null counts. Neither pruning nor `--trust-stats` answers may
use a declined claim. Decoded values and structural row counts keep their
existing semantics. Chunk statistics and page indexes use the same table; one
affected page drops its index as a whole. Copy and recompression paths strip
declined footer, page-header and index claims before an output can advertise
another writer, including mixed inputs and a fully matching filter copied beside
encoded data. Raw input metadata remains available for inspection.

Whoever wrote a file, two structural checks apply without naming any writer:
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

`writer_statistics.mayRestrict` checks the same rules table as `policy()` so
modern writers skip the per-leaf provenance walk at footer read time.

| Writer | Columns | Declined claims | Cause |
| --- | --- | --- | --- |
| `parquet-cpp` before 1.3.0 | Non-signed-order | Bounds as limits (unless equal) | PARQUET-1025: signed bytewise comparison |
| `parquet-cpp` (through 1.5.1-SNAPSHOT, PyArrow <= 3.0.0) | `BYTE_ARRAY` / `FIXED_LEN_BYTE_ARRAY` `DECIMAL` | Bounds as limits and exact values | PARQUET-1655: signed-byte comparison of two's-complement decimal bytes (fixed in Arrow 4.0.0) |
| `parquet-cpp` (all) and `parquet-cpp-arrow` before 6.0.0 | Dictionary `BYTE_ARRAY` | Null count and exactness (bounds stay limits) | ARROW-12513 / ARROW-11634: direct dictionary path wrote `null_count = 0` and full-dictionary bounds including unreferenced entries |
| `parquet-mr` before semantic version 1.8.0 | `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` | All (bounds, exactness, null count) | PARQUET-251: reused buffers corrupted binary statistics (CDH backport banner ignored, matching Arrow) |
| `parquet-mr` before 1.10.0 | Non-signed-order | Bounds as limits (unless equal) | PARQUET-686: signed bytewise comparison |
| `parquet-mr` before semantic version 1.10.0 | `FLOAT`, `DOUBLE`, `FLOAT16` | Bounds as limits and exact values | PARQUET-1246: `NaN` poisoned page/chunk min/max updates, leaving finite bounds that excluded later values |
| `zpq` before 0.6.0 | `BYTE_ARRAY` `DECIMAL` | Bounds as limits and exact values | Raw-byte encoder bounds used unsigned byte order |
| `parquet-go version latest` (`xitongsys/parquet-go`) | All | All (bounds, exactness, null count) | Dictionary pages check row 0 for `null_count`, plain pages skip row 0, float bounds corrupt on `NaN`, `ColumnIndex` shifts dictionary pages. Numbered `parquet-go version X.Y.Z` (`arrow-go`) and bare `parquet-go` (`fraugster`) stay trusted |
| `github.com/parquet-go/parquet-go` before 0.28.0 (Segment) | `FLOAT`, `DOUBLE`, `FLOAT16` | Bounds as limits and exact values | `NaN` reset running min/max (`minFloat64`/`maxFloat64` and `VMINPD`/`VMAXPD`), leaving finite bounds that excluded earlier values |
| `Parquet.Net` (through 6.1) | `STRING`/`UTF8`/`JSON`/`ENUM` | Bounds as limits (unless equal) | UTF-16 code-unit order instead of UTF-8 byte order |
| `Parquet.Net` (through 6.1) | `TIMESTAMP` (all units: `MILLIS`, `MICROS`, `NANOS`) | Bounds as limits and exact values | `TryEncode(DateTime)` always wrote `value.ToUtc().ToUnixMilliseconds()` while `Encode` wrote `element.ToUnixMilliseconds()` without `.ToUtc()` for `TIMESTAMP(MILLIS)` (shifting non-UTC values by the writer host's timezone offset) and wrote the column's unit for `MICROS`/`NANOS` (off by 10^3 or 10^6); `TIME`, numbers, dates, decimals and raw binary stay trusted |
| `Polars` (bare, 0.19 .. 1.44.2 / 2.0.0-rc.1) | `FIXED_LEN_BYTE_ARRAY` `DECIMAL` | Bounds as limits and exact values | Unsigned bytewise comparison of signed two's-complement decimal bytes |
| `Polars` (bare) and `Polars (python)` < 2.1.0, `Polars (standalone)`/`(cli)` < 0.56.0 | `FLOAT`, `DOUBLE`, `FLOAT16` | All (bounds, exactness, null count / `null_pages`) | Polars PR #29868: `NaN` written as bounds (<= 1.26) or pages with `NaN` flagged `null_pages = true` and omitted from chunk bounds (1.28 .. 2.0.0) |
| `Polars` (bare) and `Polars (python)` < 2.1.0, `Polars (standalone)`/`(cli)` < 0.56.0 | `UInt32`, `UInt64` | Bounds as limits and exact values | Polars PR #30199: page bounds merged as signed `i32`/`i64` (`UInt8`/`UInt16` stay trusted) |
| `Polars` (bare), dictionary chunk (any type) | Any | Positive `null_count` (0 stays trusted) | Polars 1.38.1 .. 1.44.2 wrote `true_nulls * pages` into dictionary chunks and `true_nulls` into every page; 0 stays exact |
| `Polars` (bare), footer version 2 | Dictionary `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` | Null count (including 0) and exactness (bounds stay limits) | Inherited `arrow2` `dictionary.rs` shadowed `array.values()` (`null_count = 0`); fixed in Polars 0.20.15 (PR #14818), footer switched from version 2 to 1 in 0.20.31 (PR #16125) |
| `Polars` (bare), footer version 1 | Dictionary `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` | Exactness and positive `null_count` (bounds as limits and `null_count = 0` stay trusted) | `Categorical` chunks included unreferenced dictionary entries in `min_value`/`max_value` through at least 1.30.0 |
| `Arrow2 - Native Rust implementation of Arrow` | `FLBA` `DECIMAL`, `FLOAT`/`DOUBLE`/`FLOAT16`, `UInt32`/`UInt64`, dictionary `BYTE_ARRAY`/`FLBA` | Same as bare `Polars` (`null_count` and exactness declined on dictionary bytes for any footer version) | Upstream `arrow2` (archived at 0.18.0) had all four defects |
| `DuckDB` (bare, 0.4.0 .. 1.0.0) | All | Null count only (bounds stay trusted) | `null_count` summed across row groups (fixed in 0.10.x, unversioned banner through 1.0.0; `DuckDB version ...` stays trusted) |

Unlike parquet-mr's CDH exception for `[1.5.0-cdh5.5.0, 1.5.0)`, zpq conservatively
rejects all pre-1.8 binary statistics, as Arrow does. Numeric version boundaries
for the ordering rule ignore suffixes, as Arrow does. Semantic boundaries (pre-1.8
`parquet-mr`, pre-6.0 `parquet-cpp-arrow`, pre-2.1 `Polars (python)`, pre-0.56
`Polars (standalone)`/`(cli)`) order prereleases before releases. Existing checks
still refuse deprecated signed-byte extrema where they do not express the type's
order, even if equal. This policy only removes claims; it never makes previously
unreadable bounds usable.

`created_by` parsing is allocation-free and case-sensitive. Exact application names,
ASCII whitespace, optional `(build ...)` (with or without a separating space),
numeric major/minor/patch (omitted minor or patch becomes zero), and
rc/prerelease/build suffixes are recognized. Parsing must succeed completely before
a version is classified. A recognized versioned application (`parquet-mr`,
`parquet-cpp`, `parquet-cpp-arrow`, `zpq`, `github.com/parquet-go/parquet-go`,
`Parquet.Net`, `Polars (python)`, `Polars (standalone)`, `Polars (cli)`) with a
missing or malformed version is **0.0.0**, so its old-writer rules apply.
Missing/empty `created_by` or an unknown application means **modern**: no
writer-specific suppression.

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
