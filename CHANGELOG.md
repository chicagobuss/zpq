# Changelog

## 0.7.2 — 2026-12-31

zpq 0.7.2 adds exact nearest-vector search over Parquet files on disk or S3. You query the Parquet files directly, with no separate database or index: zpq compares every row the filter keeps, so the answer is exact. `zpq inspect` now warns when a file's statistics can't be trusted or when only one worker at a time can read its embeddings, and `zpq repack` writes a new copy without touching the original.

This release also ignores known false statistics written by other Parquet writers, some of them in their current versions. In 0.7.1, filters on those files could return an incorrect answer without an error (see Fixes). For NULL counts and float ranges, zpq now believes only writers that we have checked. Copies made by older zpq versions can carry the same false statistics; the last section below says how to repair them.

Find the ten articles nearest to article 42:

```bash
zpq query --query "
  SELECT id, title,
         cosine_distance(embedding, (SELECT embedding FROM 'news.parquet' WHERE id = 42)) AS distance
  FROM 'news.parquet'
  WHERE id <> 42
  ORDER BY distance LIMIT 10"
```

Replace the path with `'s3://my-bucket/news/*.parquet'` to query S3, with `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_REGION` set.

| Measured | Compared with | 0.7.2 | Machine and setting |
|---|---:|---:|---|
| Nearest 10 vectors, sum over nine public files (4.3 GB) | 2,145 ms (DuckDB 2.0.1), 2,308 ms (Polars 2.2.0) | 310 ms | 16-core Linux, 16 workers, new process each time |
| Nearest 10 of 90,432 vectors, after `zpq repack` | 109 ms (original file) | 13 ms | 20-core Linux, 16 workers, new process each time |
| 43 ClickBench queries | 5,704 ms (0.7.1) | 5,479 ms | 16-core Linux, 16 workers, warm |
| 22 TPC-H queries, scale 10 | 1,440 ms (0.7.1) | 1,441 ms | 16-core Linux, 16 workers, warm |

TPC-H timings use the benchmark's queries and aren't official TPC-H results.

Known limits and slowdowns:

- If you search the same files repeatedly, build an index. On ten million vectors (19.6 GB, 16-core Linux), zpq takes 3.0 seconds on the first search, about as fast as the disk reads the files, and about half a second once the files are in the system's cache. An in-memory Faiss IVF index takes 461 seconds and 12.7 GB of memory to build. It then answers in 5 ms and returns 94.8% of the ten nearest, where zpq returns all ten. That build time breaks even after about 930 searches, or about 700 on a million vectors.
- When a row group of embeddings is compressed with V1 pages and has no page index, only one worker at a time can read it. pyarrow up to 26 writes that layout by default. `zpq repack` writes a new copy that several workers can read in parallel.
- On S3 and in `zpq fanout`, each row group is still read by one worker.
- `zpq fanout` rejects searches that look up the target vector in the same files (as in the query above). Put the vector directly in the query, or, when searching several files, point the lookup at just the one file that holds the vector.
- `ORDER BY cosine_similarity(...) DESC` and `ORDER BY inner_product(...) DESC` sort NaN results first. `cosine_similarity` gives NaN for vectors that contain NaN or infinity, or only zeros; `inner_product` gives NaN for vectors that contain NaN. Add `WHERE NOT isnan(cosine_similarity(...))` to leave them out, or use `ORDER BY cosine_distance(...)`, which sorts them last.
- Vectors with a NULL element, or comparisons between vectors of different lengths, fail with an error.
- A filter on a float column reads more data from files written by Polars before 2.1.0 because their statistics can't be used: in two tests, 116 MB instead of 30 MB from S3, and 8.8 ms instead of 7.2 ms from disk.
- zpq no longer uses NULL counts and float ranges from writers we haven't checked, so float filters and `IS NULL` filters on their files can read much more data. This affects files from Databricks Photon, and files from Amazon Athena unless they name Trino 484 or later. In one test on a 279 MB file where only one of 48 row groups is needed, a float filter took 5.6 seconds instead of 0.2 over a 25 MB/s connection, and 7 ms instead of 4 with the file in memory (20-core Linux). `IS NULL` took 5.2 seconds instead of 0.2 over that connection. Filters on integers, dates, timestamps, text, and decimals still skip as before. `--trust-stats` or `zpq repack` gets the speed back (see "Which statistics zpq believes").
- Filters on files from the PHP packages and the "other JavaScript packages" listed under Fixes no longer skip data by its ranges, so they can read much more. `zpq repack` writes a copy with correct ranges.
- When zpq combines files or changes the codec with `--codec`, it leaves out the statistics, page indexes, and Bloom filters that came from writers it hasn't checked or from zpq before 0.7.2. Filters on the new file then skip less, in other programs too. With `--trust-stats`, the same happens to row groups that a filter keeps whole. `zpq repack` writes a copy with fresh statistics. A plain copy of one file keeps the first writer's name and the statistics that zpq believes.
- `parquet-concat` copies false statistics under its own writer name, so zpq can't recognize them. Pass `--scan-all` for files joined with it.
- zpq drops the `geo` note from GeoParquet files whenever it writes a copy (plain, filtered, or repacked). The geometry values stay the same, but map tools may no longer recognize them. `zpq repack` reports the dropped note; `zpq query` does not.
- `UNION`, `UNION ALL`, and `GROUPING SETS` write columns of Parquet's own `GEOMETRY` and `GEOGRAPHY` types with an incorrect type (BSON), as 0.7.1 did, and DuckDB refuses to read the file. Copies, filters, `GROUP BY`, and `zpq repack` keep the type.
- On S3, fetching filter columns first adds up to about 7% overhead when the filter keeps every row.
- ClickBench 9 uses 754 MiB of memory instead of 488 (16 workers).
- Under a memory limit of about 350 to 400 MB, one filtered grouping query took 201 to 268 ms, up from 143 to 184.
- Window queries that select a text column and rank by a number computed from it use 8 extra bytes per row.

### Embeddings

- `cosine_distance`, `cosine_similarity`, `euclidean_distance`, and `inner_product` support lists of `FLOAT`, `DOUBLE`, and `FLOAT16`, along with DuckDB's `list_...` and `array_...` aliases.
- zpq computes distances in `DOUBLE`, so results match to the last bit on any CPU and with any number of workers.
- `len(v)` returns a vector's length and works in `WHERE` and `GROUP BY`.
- `isnan(x)` finds NaN in numeric columns and expressions, and works in `WHERE`, `HAVING`, and `QUALIFY`.
- Lists of these three types can now be selected, filtered, sorted, and written to Parquet and Arrow (0.7.1 could only copy them).
- You can search for many vectors in one query using `CROSS JOIN` and `QUALIFY ROW_NUMBER()`. Searching 50,000 vectors for 40 query vectors at once takes 191 ms and 116 MB (20-core Linux, one worker).
- Added read support for Parquet's `FINITE_VECTOR` type.

### Inspect and repack

- At the top of its output, `zpq inspect` prints at most one warning and a suggested command if it spots statistics that can't be trusted or embeddings that only one worker at a time can read.
- `zpq repack IN -o OUT` writes the same rows in the same order with statistics recomputed from the data, leaving the original file untouched.
- Repacked files can speed up other readers too: on the 90,432-vector search from the table above, DuckDB 2.0.1 takes 90 ms instead of 282 ms.
- Repacked files can be larger. For Zstd embeddings, `zpq inspect` suggests `--codec snappy`, which decompresses faster and uses more space (139 MB instead of 129 MB for those 90,432 vectors).
- Repacking drops `sorting_columns`, per-column notes, and statistics inside lists. Categories become plain strings, and signaling NaNs in `FLOAT` and `FLOAT16` columns become quiet NaNs.
- `zpq repack` refuses files with `FINITE_VECTOR`, `INT96`, maps, or lists of non-float types before writing anything.

### Remote storage & Lambda

- `zpq fanout` now distributes `ORDER BY ... LIMIT` across workers. Finding the 10 nearest vectors in 2.8 GB on S3 takes 0.80 seconds with 32 warm workers and 36.5 seconds with one (1,769 MB each). The first query on new workers takes 1.5 seconds with 32.
- When a filter keeps few rows on S3, zpq fetches large columns only where those rows are. Three searches took 81 to 128 ms on one warm 1,769 MB Lambda, versus 864 to 3,204 ms when reading all vectors.
- `zpq fanout` keeps Lambda connections open for two minutes, avoiding reconnects after a pause.
- On x86-64 Lambda, queries with many groups use large memory pages and take 2 to 7% less time.

### Performance & execution

- When a query computes `count(DISTINCT x)` but keeps only the groups with the most rows (`ORDER BY count(*) DESC LIMIT 10`), zpq can count the rows of each group first and read values only for groups that can still make the list. ClickBench 9 takes 146 ms instead of 309 (16-core Linux).
- When a grouping or join only needs a few output rows, it uses less time and memory under a memory limit. With 8 GB and 8 workers on 16-core Linux, finding duplicates takes 274 ms instead of 1,045 ms, and a join takes 390 ms instead of 911.
- `count(*)` with a filter on one column is faster when equal values stand next to each other in the file. Counting ClickBench's rows with `AdvEngineID <> 0` takes 9.7 ms instead of 27.8 with one worker, and 5.9 ms instead of 8.0 with 16 (16-core Linux).
- `MIN` and `MAX` on text columns compare eight bytes at a time.

### Fixes

- Filters no longer miss rows or include extra ones because of false statistics stored by other writers. We wrote files with the current versions of the independently written Parquet writers we found in the package registries of twelve languages, and compared filters with a full scan. `CData.Parquet` (commercial) and a few rarely used packages remain unchecked. zpq now ignores the affected statistics in files from:
  - **Older versions:** Polars before 2.1.0, Arrow2, pyarrow up to 5.0.0, DuckDB up to 0.10.0, parquet-mr before 1.10, and `parquet-go/parquet-go` before 0.28.0. The affected fields are mostly floats with NaN, large unsigned integers, decimals, and NULL counts.
  - **Parquet.Net and `xitongsys/parquet-go`,** through the latest versions tested (6.1 and 1.6.2).
  - **`hyparquet-writer`:** up to 0.15.6 it cut the largest text value to 16 characters without rounding up, and up to 0.16.8 it ordered text by UTF-16 and wrote the statistics of `INT32` decimals as floats. Its files don't name a version, so zpq ignores the ranges of text, fixed-length bytes, and `INT32` decimals in all of them.
  - **Other JavaScript packages:** `@dsnp/parquetjs`, `@shanghaikid/parquetjs`, `parquetjs-lite`, and `@dobesv/parquets`. Filters on ordinary text or integers could miss rows. zpq ignores all of their ranges.
  - **PHP:** `codename/parquet` and `jocoon/parquet`, if they wrote statistics. Dates and timestamps before 1970 and floats with NaN were affected. zpq ignores all of their ranges.

  [docs/writer-statistics.md](https://github.com/chicagobuss/zpq/blob/v0.7.2/docs/writer-statistics.md) lists each case, and the writers we checked without finding a fault.
- zpq now reads files that 0.7.1 rejected unnecessarily: integers from Parquet.Net's default settings, dictionary columns from Polars 0.19, and compressed files from `hyparquet-writer` up to 0.16.13.
- `zpq fanout` now produces the same `arg_min` and `arg_max` as a single process when two joins each multiply rows. In 0.7.1 it could pick a different tied row.
- Filtered, sorted, and copied Parquet files now keep their pandas, Arrow, and Spark notes, preserving time zones and fixed-size vectors. Files with categories, files whose Arrow schema carries other notes such as `geo`, and queries with a join still drop all of those notes.
- `--row-group-size` and `--row-group-bytes` now also split row groups when a file is copied unchanged. 0.7.1 kept the file's own row groups. The copy keeps the file's main codec unless you pass `--codec`. `--bloom-filter` now replaces a Bloom filter that the file already has.
- zpq now refuses to combine files whose field names inside a `VARIANT` differ only in upper and lower case, such as `Type` and `type`. 0.7.1 returned the second file's values under the first file's name.
- `FLOAT16`, `INT96`, and `BYTE_ARRAY` decimal columns keep their field ID when zpq stores them differently.
- Files whose V2 page headers state an incorrect number of NULLs can now be copied. `arrow-go` writes such headers when statistics are off, and older versions of parquet-java did too. When zpq combined small row groups of such a file, the copy could stop with an error. If a header stated too many NULLs, zpq reported success but wrote a file that no program can read; we know of no writer that does this. Where zpq has to encode such a page again, it now counts the NULLs itself and corrects the page's header.

### Which statistics zpq believes

Parquet files store each column's smallest and largest value and its number of NULLs, and zpq uses them to skip data. NULL counts and the ranges of `FLOAT`, `DOUBLE`, and `FLOAT16` columns were incorrect most often in the files we tested.

- **Believed by default:** NULL counts and float ranges from writers whose source code and files we checked. These are recent versions of pyarrow, Spark and parquet-mr, DuckDB, Polars, DataFusion, parquet-rs, delta-rs, Trino, ClickHouse, fastparquet, Apache arrow-go, `parquet-go/parquet-go`, Hardwood, and zpq from 0.7.2. [docs/writer-statistics.md](https://github.com/chicagobuss/zpq/blob/v0.7.2/docs/writer-statistics.md) lists the versions.
- **All other writers**, and files that don't name a writer or version, have only their NULL counts and float ranges ignored by default, unless they're listed under Fixes. zpq still uses their ranges for integers, dates, timestamps, text, and decimals.
- **If you know that a writer's statistics are accurate,** `--trust-stats` uses them for that query, including in files written by zpq before 0.7.2. It also assumes that float columns without a NaN count hold no NaN, so filters such as `x > 5` can miss NaN rows. Other statistics known to be false stay ignored.
- **To fix a file for good,** `zpq repack old.parquet -o new.parquet` writes a copy with statistics computed from the data.
- `zpq inspect` doesn't warn about files from unchecked writers. `--scan-all` still turns off everything that relies on statistics.

### Files written by older zpq versions

zpq 0.7.1 and earlier could copy false statistics from another writer's file into a new file under zpq's own name. Filters on such a copy can return incorrect answers, in other programs too.

- **Affected files:** copies that an older zpq made of files from the writers listed under Fixes, if it copied the rows unchanged, changed only the codec, or combined several files.
- **How to find them:** for a file that names zpq 0.7.1 or earlier, `zpq inspect` says that its statistics can't be trusted and suggests `zpq repack`. It says so for every such file, because it can't see which program wrote the original.
- **How to fix them:** `zpq repack old.parquet -o new.parquet` recomputes the statistics from the data.
- **Write filtered results again:** if an older zpq filtered a file with false statistics, rows can be missing from the result, and `zpq repack` can't bring them back. Run the query again on the original file with 0.7.2.
- **Until you repack them,** 0.7.2 uses no stored ranges and no NULL counts from these files by default. Filters can read more data than in 0.7.1, including filters on integers and dates. `--trust-stats` uses their statistics again for that query. Only use it if you know they're correct. Copies written under 0.7.2's own name still leave those statistics out. On a 212 MB file sorted by a number, looking up one value reads 95 MB instead of 3, and takes 8 ms instead of 2.4 with the file in memory (20-core Linux, 16 workers).

## 0.7.1 — 2026-12-29

zpq 0.7.1 speeds up joins and grouping. On S3 and AWS Lambda, `ORDER BY ... LIMIT` reads much less, wide tables under tight memory take far fewer requests, and `zpq fanout` takes about half as long with 256 workers. Windows x86-64 CLI builds return, and Parquet's preview ALP floating-point encoding can now be read.

Seven bugs from 0.7.0 are repaired, six of them about correct results. Above 16 CPUs, zpq now defaults to one worker per physical core instead of one per hardware thread. A new `zpq info` command shows how zpq picked its workers and memory. TPC-H times below come from that benchmark's queries and aren't official TPC-H results.

| Benchmark | Before | Now | Machine and setting |
|---|---:|---:|---|
| 22 TPC-H queries, scale 10 | 2,207 ms (0.7.0) | 1,303 ms | 16-core Linux, one process, 16 workers, warm |
| 464-query suite | 52.2 s (0.6.4), 37.4 s (0.7.0) | 32.6 s | 16-core Linux, 16 workers, warm |
| 32 grouped `count(DISTINCT)` queries | 7,050 ms (0.6.4), 6,916 ms (0.7.0) | 5,582 ms | 16-core Linux, 16 workers, warm |
| ClickBench 23 on S3 (`ORDER BY ... LIMIT`) | 22.2 s / 2.7 GB (0.7.0) | 6.1 s / 0.8 GB | 3,008 MB AWS Lambda in bucket region |
| `zpq fanout`, 256 workers × 1 MiB | 5.5–7.2 s (0.7.0) | 3.1–3.3 s | AWS Lambda, simulated workers (1.25 s reply) |
| Default workers: TPC-H / ClickBench | 1,585 / 5,816 ms (0.7.1, 32 workers) | 1,381 / 5,613 ms (0.7.1, 16 workers) | 16-core (32-thread) Linux, fresh processes |
| Windows x86-64 CLI vs Linux | no 0.7.0 build | 1.1×–1.6× (median 1.4×) | 16-core laptop vs WSL, 16 workers, 7 warm queries |

In the second and third rows, the times of 0.6.4 are from 13 December.

Known limits and slowdowns:

- `zpq.exe` isn't signed, so Windows Smart App Control refuses to run it when enabled.
- `libzpq` and `zpq-lambda` aren't built for Windows, and Windows takes 1.1× to 1.6× as long as Linux in WSL (~20–25 ms startup).
- The 16-worker default cuts processor time nearly in half on the 16-core machine, while eight ClickBench queries take 6 to 12% longer than at 32 workers.
- 20 of the 464 queries are more than 10% slower than 0.6.4 (16 workers, warm), 6 of them by 10 ms or more: two groupings by two columns (69 to 100 ms and 67 to 91) and four top 10 by sum (189 to 222, 186 to 209, 177 to 200 and 97 to 108).
- Compared with 0.7.0, 8 of the 464 are more than 10% slower, by at most 21 ms (179 to 200 ms, and ClickBench 5, 186 to 205). With each version's default workers, ClickBench 20 takes 176 instead of 145 ms, and ClickBench 27 takes 143 instead of 129.
- With limits of about 64 to 256 MB, some groupings over joins take up to 7 times as long as in 0.7.0, with correct answers. With 10 to 25% more memory they take as long as before.
- Joining three large tables with a small one can take up to 2.2 times as long as in the better order, if the small one has at least 128 rows for each key and drops nearly all rows.
- `count(DISTINCT x)` within groups can hold more memory while rows wait: ClickBench 8 needs 883 instead of 437 MiB (16 workers), and takes 205 instead of 317 ms.
- Sorted-run `GROUP BY` trusts footer statistics and can run slower on files with incorrect statistics (`--scan-all` avoids trusting footers).
- ALP support is read and raw-copy only; zpq doesn't write ALP pages.

### Performance & execution

- Above 16 CPUs, zpq now defaults to one worker per physical core (never fewer than 16). Cgroup CPU quotas and Lambda memory tiers still cap the count as before. Up to 16 CPUs, zpq still uses one worker per hardware thread, and `-j N`, library, and service settings still accept any count.
- `--profile-summary` now shows the machine, worker, memory, and remote request choices. It also prints why each was picked, how to change it, and `used N` when a query ran fewer workers. The new `zpq info` command prints the same choices without running a query.
- Joins of three or more tables take less time and much less memory. zpq no longer holds rows that another table in the join will rule out, including tables joined by the same key such as `part` and `partsupp`. Inner joins also test join keys while reading so non-matching rows skip decoding other columns.
- Selective two-table joins take less time and much less memory when a filter leaves few rows on one side and the other side is large, as in TPC-H Q12. zpq holds the smaller filtered side first and filters out non-matching keys before probing the hash table.
- `(a.x = 1 AND b.y = 2) OR (a.x = 2 AND b.y = 1)` above a join now filters both tables before joining. A `LIKE` on the largest table still waits for the join when another column is also tested. In 0.7.0 the whole `OR` waited until after the join.
- `EXISTS` and `NOT EXISTS` with an extra condition beside the key take less time and much less memory when fewer rows of the left table remain after filtering. Counts per row over a `LEFT JOIN` gain in the same way.
- In 0.7.0, joining three or more tables that share a low-cardinality column such as `tenant` or `country` could join by that column first and take far longer than necessary. zpq now avoids joining by such columns first. It also reorders joins during execution when another order takes less time, while keeping the same row order.
- `GROUP BY` takes much less time where a file is sorted by the key, such as TPC-H `lineitem` by `l_orderkey`. When `HAVING` leaves few of those groups, it also takes much less memory. Single-key counts over dictionary-encoded columns, including behind a filter, also take less time by counting dictionary codes while reading.
- Top-N group queries such as `GROUP BY id ORDER BY count(*) DESC, id LIMIT 10` take much less time under tight memory when footers rule out most row groups. zpq no longer reads the surviving row groups twice.
- `MIN` and `MAX` of longer texts take less time when there are many groups.
- `count(DISTINCT x)` on its own, and `SELECT DISTINCT x` with `ORDER BY x`, take much less time and memory for integers and dates that lie close together.
- `count(DISTINCT x)` within groups takes less time on large files, for numbers and short texts, and where values repeat frequently. Files of a few million rows often take as long as before, and some queries hold more memory (see the known limits). When one group dominates, workers now share out its values instead of reading the file a second time. Grouping by a low-cardinality column from a joined table also takes less time and memory.
- `regexp_matches` takes much less time on patterns with many alternatives such as `ERROR|WARN`, and now accepts repeated non-capturing groups like `(?:a+)+`. `regexp_replace`, `regexp_extract`, and `regexp_matches` also take less time on patterns like `^https?://([^/]+)/.*$`.
- `ORDER BY ... LIMIT` takes less time and reads less, both locally and from remote storage, when footers show which row groups come first. zpq now stops as soon as no later row group can enter the top N.
- On Linux and Windows, queries reuse freed memory instead of returning it to the OS and reallocating it. In `libzpq` on Linux, some of it now also stays with the process between queries: up to 256 MiB, or a quarter of `max_memory` if that's smaller. 0.7.0 returned it. To get that back, set the new `keep_memory` option to `0`.
- Cold disk reads on Linux take less time and read fewer bytes. zpq now tells the kernel about more dictionaries before pages they may rule out, and about payload columns as soon as most pages are needed.
- Queries that read dictionary-coded columns take a little less CPU time on x86-64 builds with AVX2 and on ARM64.
- Joins where matching rows cluster inside a mostly unmatched table take a little less CPU time.

### Remote storage & Lambda

- `SELECT * ... ORDER BY ... LIMIT` fetches much less from S3 and other remote storage. zpq reads the filter and order columns first, then fetches the remaining columns only for winning rows when footers show it saves 32 MiB or more.
- Reading wide tables (`SELECT *`) from S3 and other remote storage under tight memory takes far fewer requests. zpq now coalesces nearby small columns up to 1 MiB, reads ahead in small tiles, and holds each dictionary once. In our local test over 105 columns, requests drop from 1,369 to 537 at 3 GB Lambda memory, from 30,581 to 1,594 at `--max-memory 64MB`, and from 30,751 to 1,784 at 128 MB Lambda memory.
- Reading over HTTPS with many connections on few CPUs takes less time by avoiding allocator lock contention during TLS setup. On AWS Lambda with 64 simulated workers sending 1 MiB each after 1.25 s, the first `zpq fanout` query drops from 2.6 s in 0.7.0 to 2.0 s.
- `zpq fanout` now replaces connections whose TCP receive buffers grew too large instead of reusing them. On AWS Lambda with 64 replies of 6 MB each, an immediate follow-up query drops from 8–38 s in 0.7.0 to 4.8 s.
- `zpq fanout` now runs up to 128 calls at once by default and up to 256 with `--concurrency 256`. 0.7.0 accepted the same values but never ran more than 64. It also reads up to 16 replies at a time instead of four when memory permits. On AWS Lambda with 256 simulated workers sending 1 MiB each, a query drops from 5.5–7.2 s in 0.7.0 to 3.1–3.3 s.

### Formats & platforms

- zpq reads `FLOAT` and `DOUBLE` columns encoded with ALP, a new Parquet encoding for floating-point numbers that Parquet still marks as a preview. 0.7.0 refused such columns by name. Raw copies keep ALP pages as they are, while `UPDATE` refuses to edit ALP pages and `SELECT` with `-o` writes another encoding.
- Windows x86_64 returns as two CLI archives with `.sha256` checksums: `zpq-x86_64-windows-gnu.zip` (x86-64-v3 / AVX2, checked at startup) and `zpq-x86_64-windows-gnu-compat.zip` (any x86-64 CPU). `libzpq` and `zpq-lambda` aren't built for Windows, and the binary isn't signed, so Windows Smart App Control blocks it. Across seven warm queries on 40 million rows on a 16-core Windows 11 laptop (shipped x86-64-v3 builds, 16 workers), Windows takes 1.1× to 1.6× as long as Linux in WSL (median 1.4×), including about 20–25 ms of Windows process startup vs ~1 ms on Linux.
- On Windows, zpq defaults to 80% of the smaller of available physical memory and available commit limit (at least 40 MiB). It also discovers L2 cache size per worker, sets UTF-8 console output when attached to a console, copies hot Parquet spans with overlapped `ReadFile`, and reuses freed memory blocks.

### Fixes

- Window functions give the same result with any number of workers again. In 0.7.0, with more than one worker, a window could take rows out of input order across runs. That changed answers for windows without `ORDER BY` (such as `row_number() OVER ()`, `lag(x) OVER ()`, or running `sum(x)`) and for tied `ORDER BY` rows.
- A `RANGE` of days now leaves infinite `DATE` values in place. In 0.7.0 even `0 PRECEDING` could report an overflow.
- If a table has both `a` and `A`, `* EXCLUDE (a)` now drops only `a`. If a query has both `t` and `T`, `t.*` and `t.x` read only from `t`. Ambiguous table names now give an error.
- Where some files of a table store a column as `UBIGINT` and others as `BIGINT`, a value past the `BIGINT` maximum now always reports an error in queries with a join, `IN (SELECT ...)`, or `EXISTS`. In 0.7.0 the number of workers could decide whether it was reported.
- `a JOIN b ON a.k = 1 // b.k` where `b.k` is `0` now also reports the error when `IN (SELECT ...)` or `EXISTS` leaves no rows of `a`, or when `a.k` is NULL in every row. In 0.7.0 it returned no rows then. If a `WHERE` or another inner join leaves no rows of `a`, the result can still be empty without an error.
- If another program cuts a file short while zpq reads it, zpq now always reports that. In 0.7.0, a second worker could in rare cases read zeros in place of the missing part.
- A damaged file whose footer claims far too many rows no longer makes zpq reserve memory for them before it reads any data. In 0.7.0 a file of a few kilobytes could take gigabytes, up to the memory limit.

## 0.7.0 — 2026-12-27

zpq 0.7.0 has one planner and one query engine, with joins built in. A query that filters orders,
joins them to customers and ranks regions can use the customer keys to skip pages of orders. If you
ask for the top twenty customers, zpq can wait until it knows which twenty before reading their addresses.

The CLI, libzpq, WebAssembly and Lambda all use it, and the previous engine is gone. Requests that a 0.6 coordinator
sends to its workers are translated for the new one.
There is no Windows build of 0.7.0. [0.6.4](https://github.com/chicagobuss/zpq/releases/tag/v0.6.4) runs on Windows, but Parquet files that it writes can
carry incorrect statistics. [Which files, and what to do](docs/statistics-trust.md#files-written-by-zpq-before-072).

### How much faster?

With 16 workers and warm inputs, 0.7.0 was faster on 369 of 464 cases, including
40 of 43 ClickBench queries. The geometric mean of the per-query time ratios
(0.7.0 ÷ 0.6.4) was 0.72 overall and 0.58 on ClickBench.

The table sums wall times in seconds, so long queries count for more. A speedup of 2×
means 0.7.0 took half as long. Ratios use the unrounded times.

| Suite | Faster on 0.7.0 | 0.7.0 | 0.6.4 | Speedup |
|---|---:|---:|---:|---:|
| ClickBench | 40/43 | 8.37 | 12.92 | 1.54× |
| Study | 307/390 | 27.67 | 37.41 | 1.35× |
| Local reads | 7/14 | 0.207 | 0.204 | 0.99× |
| PDS-H | 7/8 | 0.802 | 1.01 | 1.26× |
| Votes | 1/1 | 0.066 | 0.070 | 1.07× |
| All reads | 362/456 | 37.11 | 51.62 | 1.39× |
| Disk writes | 7/8 | 0.611 | 0.666 | 1.09× |

Study runs 15 query shapes across 26 datasets. PDS-H runs Q1 and Q6 on four versions of the
lineitem table. The eight disk writes are separate from the read totals.

Each query ran in a fresh process after warm-up. Wall time includes startup and excludes answer
checking. The input was in the page cache (for ClickBench, the pages needed by the query).
Times are medians of three runs on the same machine, 0.6.4 on 13 December and 0.7.0 on
26 December. For 19 cases of 0.7.0 we took five, because the slowest of the first three took over
20% longer than the fastest. In 0.6.4 that was so for 24 cases, which we didn't run again. The
same query typically varies by about 4% from run to run. A few fixes came after these runs and
haven't been timed. They change copies that put small row groups together, how zpq skips row groups
in files with Bloom filters and in remote files with dictionaries, and how a file's columns are
looked up.

When the files have to come from disk, the gain is much smaller. With none of the input in the page
cache, 0.7.0 was faster on 285 of 463 cases, including 32 of 42 ClickBench queries, and took 66.6 s
in total instead of 73.8 s (medians of three runs each, or five for 19 cases of 0.7.0). In 13 cases
of 0.7.0 the disk had slowed down to about 60 MB/s in some runs. We left those out and ran 11 of
the cases again. The geometric mean was 0.93 overall and 0.82 on ClickBench. 59 cases were slower
by more than 10% and more than 5 ms, the worst by 1.6× (Study `rg64k_10m/q09_grp_cd`, from 191 to
301 ms). ClickBench 22 isn't counted, because the saved 0.6.4 runs failed our check for
disturbances. In an earlier comparison, its steady runs took about 2.2 s with an earlier build of
0.7.0, against 1.8 s in 0.6.4.

### What's new

- Read and write Parquet on Azure Blob Storage, including `az://container/path`, ABFS and Blob HTTPS
  URLs. Write Parquet straight to Azure or S3 with `-o` or a write request's `output_url`. Other
  output formats require a local destination. See [remote output](docs/remote-output.md) for
  permissions, retries and cleanup after an interrupted upload.
- Query [local CSV](docs/csv.md) with the same SELECTs as Parquet, including joins between the two,
  globs, windows, `ORDER BY` and `LIMIT`. Type inference looks at the whole file by default.
  `--explain` covers these queries, CTEs, subqueries and set operations too.
- Join more than 64 tables, join repeated keys on both sides, and use cycles, expression keys and
  non-equality conditions. CTEs, windows and grouping sets run in memory. A scalar subquery can
  supply a value in a join condition. See [SQL support and limits](docs/capabilities.md).
- Add an INTERVAL to a DATE or TIMESTAMP column in a condition too: `WHERE due + INTERVAL 1 MONTH < DATE '2026-01-31'`.
- Stream Arrow IPC to stdout or a local file with `--format arrow`. Buffers are 64-byte aligned. A batch ends
  with 65,536 rows, or with the row that brings its values to 1 MiB (batch cut boundaries can differ from
  0.6.4), so the stream has the same bytes for every `-j` and `--max-memory`. Read whole Parquet structs or
  name nested fields with `--columns`. Across different Parquet schemas, counts and NULL tests can work even
  when a column's values have incompatible types.
- Use `sum`, `avg` and `avg_state` on BOOLEAN. Several quantiles of the same column share work.
  An OR filter can skip a group or page when every branch rules it out.
- [Lambda fan-out](docs/lambda-and-s3.md) sizes work by the bytes to read and waits for capacity
  after throttling. Lambda also accepts `sql` requests (0.6.4 did not). **Upgrade workers first, all of a function
  together, then coordinators.** A 0.6.4 coordinator can use new workers
  ([what it refuses while workers are mixed](docs/lambda-and-s3.md)). A new coordinator refuses 0.6.4 workers with
  `UnsupportedPartialVersion` and an upgrade hint.
  Worker refusals report `WorkerRefused: <Reason>`. In fan-out aggregates, `count(distinct ...)`, `stddev` and empty
  files now work; integer counts and sums print as integers instead of `2000.0`; `--group-by "(g)"` names the key `g`;
  an unknown `--order-by` without groups is refused (`UnknownOrderColumn`); and a duplicate key, two aggregates with the
  same name (0.6.4 returned only the last) or an aggregate colliding with a group key is refused
  (`DuplicateOutputColumn`). A JSON join with `"join_strategy":"replicated"` also takes globs, local files, text keys,
  and a joined table larger than 64 MiB if it fits into the worker's memory.
  An aligned join with `scan_all` now fails with `DuplicateBuildKey` for a repeated key outside the inputs' keys too:
  0.6 never read such rows, because it believed the inputs' footers even then.
  SQL, aggregate flags and JSON joins share one protocol (`prepare_partial` and `partial`). If workers share a remote
  path, the store must supply a strong ETag. Otherwise use `--workers 1` or separate files. An Azure SAS in a URL is
  part of what the workers get and send back, and patterns and joins can't use it. Set `AZURE_STORAGE_SAS_TOKEN` for
  the functions instead.
- Build both the CLI and `zpq-lambda` with `-Dsql=false` on the single engine without the SQL grammar and tokenizer.
  Flag, `row_groups`, JSON join, and worker requests continue to run; SQL requests and SQL fan-out parts are refused
  with `SqlNotCompiledIn`, and `capabilities` reports `"sql": false` (`libzpq` still includes SQL).

### Changes for existing scripts

- **Order and names.** Without `ORDER BY`, [join order](docs/output-format.md#join-order) normally
  follows the largest eligible input by row count, then its matches in input order. Specify the
  order you need. Give computed and window columns explicit aliases if you depend on their spelling.
  An exact match takes precedence when column names differ only by case.
  In a join, `p.x` is field `x` of a struct `p`, if one of the tables has one and table `p` has no column `x`. 0.6.4 took
  field `x` of another struct in table `p`. In `ON`, `a.a.x` is field `x` of struct `a` in table `a`, where 0.6.4 took
  column `x` of that table if there was one. If the table also has a column named `a.x`, `a.a.x` is refused as ambiguous.
  A field of any joined table is named by its path, as in `"st.a"`, where 0.6.4 wrote `"a"` for all tables but one.
  In `SELECT t.*`, `t` has to be the table's alias, or its name if it has none. 0.6.4 took any name there.
- **Errors.** Unsupported queries refused before execution exit 2, including incompatible join keys,
  `FULL JOIN`, `NATURAL JOIN`, `RIGHT JOIN ... USING`, incompatible set operations, `WindowDefaultType`,
  `WindowTimestampDefault`, `BadS3Url` and `AmbiguousColumn`. File and execution errors can exit 1.
  Error messages name the column (and include `"column"` in JSON responses). An error can arrive before the header.
  Many messages have new wording, and an internal name such as `UnsupportedQuery` no longer follows a sentence. If a script
  reads errors, use the `code` that `--summary=json` gives.
  `WITH … UPDATE` is refused instead of ignoring the WITH. Deeply nested FROM subqueries can reach the parser limit
  around 164 levels. The binder limits computed expressions to 33 levels (depth 33 is accepted; 0.6.4 refused at 33).
  `EXISTS` with `LIMIT` or under `OR` is refused.
- **Stray commas beside ROLLUP, CUBE and GROUPING SETS.** 0.6.4 let two of them pass that are refused now, as they
  always were in other queries: one before `FROM` (`SELECT i, FROM t GROUP BY CUBE (i)`) and one before an `OFFSET`
  without `LIMIT` (`GROUP BY ROLLUP (i), OFFSET 1`). Take the comma out. One after the last key still works at the end
  of the query and before `HAVING`, `ORDER BY` and `LIMIT`.
- **Lambda requests that ask for nothing.** A request with inputs but without `sql`, `aggregate`, `group_by` or
  `output_url` is refused with `NoOperation`, as libzpq always did. 0.6.4 scanned the first file for a column named `int8`.
  It did the same with an event that was a Parquet file itself; that's `bad_json` (`NotAnObject`) now.
- **Help.** `zpq --help` now fits on a screen, and each command has its own: `zpq query --help`. The details are in `man zpq`.
- **Types.** Boolean arithmetic such as `flag + 1` is refused. In SQL, comparing text to an unquoted whole number
  with `=`, `<>` or `IN` converts the text (`ConversionInvalid`, exit 1 if non-numeric), so `s = 1` finds `01` too.
  0.6.4 compared the texts. `<` and `>`, and a number such as `1.0` or `1e0`, are refused with exit 2, advising to quote
  the number. `s = '1'` is unchanged. `--filter` compares as before: `--filter 's = 1'` still compares the texts, and
  `s < 2` and `s = 1.0` still work there. In SQL, comparing a DATE, TIMESTAMP or TIME to a number, quoted or not, is
  refused with exit 2: write `d > DATE '2026-01-31'`, and `t > '12:00:00'` for a TIME. `--filter` and `--select` still
  compare with the stored number. In SQL, comparing text to TRUE or FALSE is refused with exit 2 as well: write
  `s = 'true'`.
  An empty integer UNION branch may
  need a CAST to combine with text or DECIMAL. INTERVAL supports counting but not grouping,
  comparison, `CAST` or `string_agg`. For TIMESTAMP_NS, `dayname`, `monthname`, `last_day`, `date_trunc` and
  casts to DATE or TIMESTAMP round to microseconds first. Numeric extraction drops the fraction below a microsecond.
  Cast to TIMESTAMP before using `strftime`.
- **Subqueries and UUIDs.** `EXISTS (SELECT s.nope ...)` with a column that doesn't exist is an error. 0.6.4 ignored it.
  An aggregate function in the ORDER BY of an `EXISTS` subquery is refused. 0.6.4 ignored it, which could give incorrect
  rows.
  Comparing a UUID column with a text column is refused; 0.6.4 compared the 16 bytes, so a text never matched. Write
  `CAST(u AS VARCHAR) = s`. `string_agg` of a UUID is refused too, and so is `LIKE` on a UUID or a
  `FIXED_LEN_BYTE_ARRAY` that a subselect computes, as it always was on such a column. 0.6.4 took the raw bytes as text.
  Here too, `CAST(u AS VARCHAR)` gives you the text of a UUID; for the other type, write `decode(x)`.
- **Text that isn't marked as text.** Many Parquet files don't say that a column holds text, ClickBench's public files
  among them. `zpq schema` shows such a column as `BYTE_ARRAY` without `STRING`. In SQL, its type is BLOB.
  In both `SELECT` and `UPDATE`, comparing the column with a number (`bin = 1`, `bin < 5`) or casting it to a number
  with `CAST` or `TRY_CAST` is refused with exit 2. 0.6.4 answered some of these queries.
  To compare as text, quote the number (`bin = '1'`). For numbers stored as text, write
  `CAST(decode(bin) AS BIGINT) = 1`. If the text also contains other values, use
  `TRY_CAST(decode(bin) AS BIGINT) = 1` to skip them. In a script that also runs on 0.6.4, write
  `CAST(CAST(bin AS VARCHAR) AS BIGINT) = 1` for numeric text. `--filter` and `--select` still take `bin = 1`.
  `CAST(bin AS VARCHAR)` now writes quotes, backslashes and all bytes outside printable ASCII as `\xHH`, as DuckDB
  does. From `aé` it makes `a\xC3\xA9`, so a comparison with `'aé'` finds nothing. 0.6.4 gave the text itself; now
  `decode(bin)` does. `bin = 'aé'` works in both versions.
  What `||`, CASE and functions such as `upper` or `regexp_replace` make of such a column is a BLOB too. The values are
  the same, but 0.6.4 marked them as text in Parquet and Arrow. To get that, write `decode(upper(bin))`.
- **TIME columns.** `median`, `quantile_cont`, `stddev`, `variance` and arithmetic such as `t + 1` on a TIME are refused
  with exit 2. In SQL, so are `sum`, `avg`, `avg_state` and casts to a number. 0.6.4 used the stored integers, so the
  `avg` of a TIME in milliseconds came out as 2500 for 2.5 seconds. In `--aggregate`, `sum`, `avg` and `avg_state`
  still do. `min`, `max` and `count` work everywhere. `CAST(t AS VARCHAR)` now gives `00:00:01`, where 0.6.4 gave
  `1000`. To calculate with a TIME, take the seconds from that text ([docs/capabilities.md](docs/capabilities.md) has
  the query).
- **Defaults of `lag` and `lead`.** A BLOB or TIME column takes only NULL. 0.6.4 also took a text for a BLOB and a
  number for a TIME. A DECIMAL column now takes a number with a decimal point: `0.0` for a DECIMAL(10, 2), not `0`.
  A default that doesn't fit the column is now refused with an offset of 0 as well. 0.6.4 mostly ignored it there,
  because `lag(x, 0, ...)` never uses it. Leave it out.
- **Averages of DECIMALs.** `avg` is one value everywhere now: the DECIMAL that is printed. In 0.6.4, `HAVING`, `ORDER BY`,
  `QUALIFY`, windows and arithmetic used a DOUBLE with more digits. The DECIMAL has up to four more decimals than the
  column. Over DECIMAL(38,s) there is no room for more, so it keeps s decimals, and every `sum` of DECIMALs is such a
  column. An example: the mean of the daily totals 10.00, 10.00, 10.00 and 10.01 is 10.0025. `avg(total)` is 10.00, so
  `HAVING avg(total) > 10.00` leaves that group out, where 0.6.4 kept it. `avg(CAST(total AS DOUBLE))` is 10.0025 and keeps it.
- **Sums and averages of FLOATs and DOUBLEs.** They round only at the end, as variances and standard deviations do.
  Variances and standard deviations for many groups take less memory than in 0.6.4 all the same: 175 MiB
  instead of 362 for a million groups over 4 million rows, without the pages of the input file. Only groups whose
  values lie more than about 2^43 apart can take more. Results can differ substantially for values that nearly cancel
  or have little spread around a large mean. The sum or average of nothing but `-0.0` is now `-0`, where 0.6.4 gave
  `0`.
- **FLOAT.** Grouping keys, `min` and `max` print at FLOAT precision. `abs`, `floor`, `ceil`, `coalesce`, `greatest`,
  `least` and `CASE` of FLOATs alone now return a FLOAT, as in DuckDB. 0.6.4 returned a DOUBLE and printed `0.1` as
  `0.10000000149011612`. `-f`, `round(f)` and arithmetic such as `f + 1` still return a DOUBLE. In HAVING,
  arithmetic on an unsigned 64-bit aggregate beside a FLOAT compares as FLOAT, as in WHERE and in DuckDB:
  `max(u) - 1 = max(f)` holds for 16777217 and 16777216.0. 0.6.4 compared them as DOUBLE.
  In SQL, a number with an exponent is a DOUBLE, as in DuckDB: `f = 0.1` still finds a stored 0.1, but `f = 1e-1` no
  longer does. A `lag` or `lead` default past FLOAT's range (such as `1e40`) is now refused with `WindowDefaultType`,
  as in DuckDB; 0.6.4 returned `Infinity`.
  A number without an exponent is rounded to FLOAT beside a FLOAT16 too, so `x = 1.50000001` finds a stored 1.5, as in
  DuckDB. 0.6.4 compared FLOAT16 as DOUBLE in subqueries, CTEs, `UNION ALL`, HAVING and QUALIFY, and found nothing. In
  HAVING it did the same with a FLOAT. A FLOAT16 that a UNION, EXCEPT or INTERSECT combines with integers or DOUBLEs is
  a DOUBLE in both versions, and the number isn't rounded there.
  Large integers and DECIMALs compared with a FLOAT now round to FLOAT once, as in DuckDB; 0.6.4 rounded through DOUBLE
  first, which could pick the neighbouring FLOAT near a midpoint.
  FLOAT arithmetic as a join key is refused with `FloatArithmeticComparison` and exit 2, as it already was in WHERE:
  `a.x + 1 = b.x`, or a key that a subquery computes, such as `CAST(price * 100 AS BIGINT)` or
  `count(DISTINCT x + 1)`. SQL rounds each step to FLOAT. 0.6.4 joined some such keys in DOUBLE, which could match
  other rows. To compute in DOUBLE, write `CAST(price AS DOUBLE) * 100`.
- **Column types in Parquet results.** The keys of `ROLLUP`, `CUBE` and `GROUPING SETS` keep their column's type. 0.6.4
  wrote INT8, INT16 and INT32 keys as INT64. Arithmetic on a CSV file's decimal numbers gives a smaller precision: for a
  column with 1.2 and 1.3, `x * 2` is DECIMAL(12,1), where 0.6.4 wrote DECIMAL(28,1).
  A product of aggregates has the type of the same product of columns: for a DECIMAL(10,2), `max(d) * 2` is
  DECIMAL(20,2), as `d * 2` already was. 0.6.4 wrote DECIMAL(18,2), as DuckDB does. `avg(d) * 2` is a DECIMAL now, not a
  DOUBLE.
- **Average state.** In outer JSON and NDJSON results, `avg_state(x) AS a` gives a sum and count.
  CSV, Parquet, Arrow, derived tables, CTEs and UNION arms expose `a__sum` and `a__count`. Avoid
  names that collide even after ASCII case folding. HAVING and ORDER BY read the mean.
  Use `avg` inside expressions and scalar subqueries. For integer totals beyond
  2^53, merge separate `sum` and `count` results to keep the low bits.
- **Memory.** Try `--max-memory 40MB`. This working budget includes remote upload buffers and
  decoded structured plans. Large joins, groups or writes may need a higher limit. Leave room for
  the binary, thread stacks, mapped pages and allocator overhead. A small limit can slow uploads.
- **Parquet.** Listing every column in file order (with SQL `SELECT` or `--select`) can copy pages with their existing
  codec, encodings and missing page indexes, without adding automatic Bloom filters. Ask for `--parquet-version v1` to re-encode
  where possible. If a group’s bounds imply every row passes, zpq can omit the filter. Use `--scan-all` for suspect statistics.
  With `--filter` and only some of the columns in `--columns`, row groups that the filter keeps whole are encoded again.
  0.6.4 copied them if they already had the output's codec (Snappy by default). The rows are the same, but it takes more
  CPU time, the file can have another size, and it doesn't share blocks with its input on btrfs or XFS.
- **NaN with `--trust-stats`.** If a file doesn't say how many NaN a FLOAT or DOUBLE column has,
  `ORDER BY x DESC LIMIT n` can now leave out rows with NaN, as `>` and `>=` already did. 0.6.4 kept them.
- **False page indexes.** If a file's page index gives a false min or max for a page, `WHERE` and `--filter` can leave
  out rows that match. In 0.6.4 that could happen to aggregates, GROUP BY, DISTINCT and joins on local files. Now it can
  happen to any SELECT, on files in S3 too. `--scan-all` ignores the page index and finds them.
- **Old zstd data.** Pages with zstd frames from before zstd 1.0 (2016) are refused. Their decoders have known
  out-of-bounds reads, so zpq no longer contains them.
- **Parquet files from 0.6.0 to 0.6.4.** They can carry incorrect statistics if zpq joined small row groups or ran
  `UPDATE`, and a filter on such a file can then miss rows. Read them with `--scan-all`, and write them again from their
  original inputs with 0.7.0. If those are gone, `zpq query damaged.parquet --scan-all -o repaired.parquet` leaves the
  statistics out. [Which files, and more on the repair](docs/statistics-trust.md#files-written-by-zpq-before-072).
- **Damaged statistics.** A bound that is longer or shorter than the column's values, such as 9 bytes for an INT64, is no
  longer used or copied. 0.6.4 read its first bytes, so filters on DECIMAL columns could miss rows and `--trust-stats`
  could give an incorrect `min` or `max`. No writer that we know of makes such files.
- **Damaged pages.** A query can now stop at a damaged page of a column that it joins or groups by, or at a damaged page
  header, although a condition on another column rules out every row there. 0.6.4 skipped the page and answered. Some
  other queries now answer where 0.6.4 stopped.
- **Copies.** A plain copy can keep the statistics of the original file, also those in the page headers. With `--scan-all`
  it leaves out the original's statistics, page indexes, Bloom filters and `encoding_stats`, the footer's counts of how
  the pages are encoded. Where it merges row groups, it counts the pages afresh. 0.6.4 copied all four, so if one of
  them was false, a filter on the copy could still miss rows.
- **Diagnostics.** Join summaries count all inputs, printed rows report input file sizes, and some
  [summary and profile fields](docs/cli-output-contract.md#changes-to-diagnostics-in-070) have changed or gone away.
  A [profile](docs/profiling.md) has the phases, the workers and every request to a store but listings. It no longer has
  single column chunks and pages, the opening of local files, or how many pages zstd compressed at which level.
  `zpq inspect` names a file that it can't read only on stderr, no longer on stdout too. With `--format json` it's still in both.
- **`--explain`.** It works for every query zpq runs now, not only for aggregates, and prints other fields: `workers`,
  `max_memory` and `plan`, a list of lines for people that can change with every release. `strategy`, `winner`,
  `candidates`, `ndv`, `facts` and the other fields about 0.6's strategies are gone.
- **Lambda and libzpq.** A request with `aggregate` or `group_by` can now write its result to S3 or Azure with
  `output_url`, not only to a local path. The response to any such request is now that of a write: it has `"output"` and
  the counts, but no longer the result in `"agg"`. A request with a `plan` refuses `output_url`, and one with `sql`
  still refuses it as in 0.6.4. With a `plan` and a local path, 0.6.4 answered it and also wrote the result there as
  Parquet. A request that returns an Arrow stream, or asks for neither rows nor groups, refuses `profile_url`.
  Oversized profiles are omitted with `"profile_omitted": true` instead of exceeding the response limit. `max_result_bytes` also limits the response to a request with `output_url`: if it
  would be longer, the request fails with `ResultTooLarge` and an earlier file of that name stays. 0.6.4 ignored the
  limit there. In a Lambda request, a `*` in `inputs` or `s3_url` is a pattern, as on the command line. 0.6.4 looked for
  a file with that name.
  An Arrow stream from libzpq (experimental) whose request names no `max_memory` now gets half of the memory that its
  context has left, not all of it, so that several can be open at once. Name `max_memory` if a large sort or GROUP BY
  needs more ([memory for streams](docs/libzpq.md#memory-for-streams)).
  Many refused requests have another `reason` in their JSON error, such as `AmbiguousColumn` instead of
  `AmbiguousJoinColumn`, `UnsupportedQuery` instead of `UnsupportedStatement`, or `NestedColumnSelected` instead of
  `UnknownColumn` for a struct or a list in a condition (`WHERE a = 1`). If your code goes by these names, compare it
  with [the list](docs/lambda_requests.md#reasons-that-changed-in-070).
- **Requests to S3 and Azure.** Reading from S3 or Azure, zpq now fetches large ranges in parts of 1 MB or more side by
  side: over 365 test queries on S3 it read 42% fewer bytes than 0.6.4 but sent about a third more requests, and a
  single query can send several times as many (finding one row by its id in a 169 MB file written by pyarrow took 43
  requests instead of 7, for the same bytes). If your store charges per request, set `ZPQ_S3_IN_FLIGHT=8` to get
  fewer and larger parts: that query then sends 9, though queries that read a lot can take longer.
  Close to the bucket, 16 is often as fast as the default of 64 ([settings](docs/execution_knobs.md)).
  A large LIMIT or OFFSET without a filter now reads ahead, which helps most where a file has large row groups. In our
  42 test queries it never read more bytes than 0.6.4.
- **Settings.** `--cache`, `--fast-levels` and `--unordered` are accepted but have no effect.
  Check [environment settings](docs/execution_knobs.md) for obsolete overrides. Build from source
  with Zig 0.17.1 or a later 0.17 release.

### Where queries took longer

With warm inputs, 95 cases took longer than in 0.6.4, 42 of them by more than 10% and more than 5 ms.
Most of the 42 are from Study: 15 look for the ten groups with the most rows, and 14 count distinct values, as
ClickBench 8 does. The largest slowdown is 1.8×, from 30 to 54 ms.

The table gives wall times in milliseconds, largest relative slowdown first (by the unrounded times). ClickBench
starts at query 0. Study names identify the dataset and query shape in [the benchmark suite](bench/suites.py).

| Query | 0.7.0 | 0.6.4 |
|---|---:|---:|
| Study `i32_100k/q02_topc_w30` | 54 | 30 |
| Study `card100k/q02_topc_w30` | 53 | 31 |
| Study `carduniq/q09_grp_cd` | 264 | 153 |
| Study `compzipf/q01_topc` | 115 | 69 |
| Study `sorted10m/q01_topc` | 82 | 53 |
| Study `comp100k/q01_topc` | 36 | 23 |
| ClickBench 8 | 316 | 217 |
| Study `comp100k/q06_grp_full` | 97 | 67 |
| Study `card10m/q09_grp_cd` | 223 | 158 |
| Study `sstr100k/q02_topc_w30` | 88 | 64 |
| Study `files50_100k/q01_topc` | 43 | 32 |
| Study `rg64k_10m/q09_grp_cd` | 223 | 164 |
| Study `sstr10m/q07_cd_x` | 21 | 15 |
| Study `sorted10m/q09_grp_cd` | 195 | 144 |
| Study `nulls100k/q09_grp_cd` | 257 | 192 |
| Study `sstr10m/q02_topc_w30` | 89 | 67 |
| Study `files50_100k/q02_topc_w30` | 49 | 37 |
| Local reads `bench100/B1_fullscan` | 34 | 26 |
| Study `sorted10m/q02_topc_w30` | 46 | 36 |
| Study `plainsstr100k/q07_cd_x` | 45 | 36 |
| Study `sstr10m/q14_topsum` | 240 | 189 |
| Study `comp100k/q14_topsum` | 72 | 57 |
| Study `plain100k/q07_cd_x` | 46 | 37 |
| Study `nulls100k/q02_topc_w30` | 54 | 43 |
| Study `plainsstr100k/q02_topc_w30` | 81 | 65 |
| Study `sorted10m/q08_cd_k` | 70 | 57 |
| Study `i32_100k/q09_grp_cd` | 169 | 140 |
| Study `sstr10m/q03_topc_w1` | 39 | 32 |
| Study `sstr100k/q03_topc_w1` | 37 | 31 |
| Study `card100k/q09_grp_cd` | 170 | 143 |
| Study `plain100k/q09_grp_cd` | 155 | 135 |
| ClickBench 22 | 509 | 441 |
| Study `sstr10m/q09_grp_cd` | 393 | 342 |
| Study `files50_100k/q09_grp_cd` | 168 | 146 |
| Study `compzipf/q02_topc_w30` | 67 | 59 |
| Study `nullszipf/q14_topsum` | 110 | 97 |
| Study `heavy/q14_topsum` | 145 | 127 |
| Study `compzipf/q06_grp_full` | 153 | 135 |
| Study `sstr100k/q14_topsum` | 211 | 186 |
| Study `compzipf/q14_topsum` | 118 | 104 |
| Study `carduniq/q14_topsum` | 161 | 143 |
| PDS-H `ours-snappy-sf10/1` | 88 | 78 |

### Fixed

- A moving `sum` or `avg` over a frame of months, such as
  `RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW`, could be incorrect in 0.6.4 when the rows
  are ordered by a TIMESTAMP with times of day. Rows on days that the month at the other end of the
  frame doesn't have were affected: on 29, 30 and 31 March such a frame starts on 28 February again.
  `count`, `min` and `max` were correct.
- Files that store a column in different integer types: 0.6.4 could read a value as the type of the first file. A
  UINT64 value above 9223372036854775807 became negative if a file with a signed or a smaller type came first, and a
  negative number became a huge one if a UINT64 file came first. Sums, `min`, `max`, groups and filters could be
  incorrect then, also with `--scan-all`. Now the types of all files decide, in any order: UINT64 beside smaller
  unsigned types stays UINT64, and a signed type beside an unsigned one gives BIGINT. If a UINT64 value doesn't fit
  BIGINT, the query ends with `IntegerNotBigint` (exit 1). It does so even if the UINT64 file comes first, where 0.6.4
  was right as long as no number was negative. Then read each file in its own SELECT, with `CAST(v AS DECIMAL(20, 0))`,
  and combine them with `UNION ALL`. `SELECT v` and `-o` now read such files as well; 0.6.4 refused both with a schema
  mismatch. [docs/capabilities.md](docs/capabilities.md) has the rule for all number types.
- In an `UPDATE`, casting an unannotated `BYTE_ARRAY` column to `VARCHAR` now escapes binary bytes as in `SELECT`.
  In 0.6.4, `WHERE CAST(bin AS VARCHAR) < 'K'` compared the raw bytes and could change rows the condition excluded.
- An `UPDATE` could change other rows than a `SELECT` with the same `WHERE` shows. In `a.parquet`, `a.v` is column `v`
  to a `SELECT`, but to an `UPDATE` it was a column named `a.v`, or field `v` of a struct `a`. Where the two differ, the
  `UPDATE` is now refused as ambiguous and the file stays as it was. The message says how to write either column, if
  there is a way. A name that a `SELECT` refuses, for instance as ambiguous, is refused in an `UPDATE` as well.
- `UPDATE ... --scan-all` now believes no statistics, Bloom filters or dictionaries when it looks for its rows. 0.6.4
  still believed them: false statistics or a false Bloom filter could leave matching rows unchanged, and false
  statistics could also change rows that don't match.
- `UPDATE` now clears `is_min_value_exact` and `is_max_value_exact` whenever a replaced value is equivalent to a chunk
  bound in the column's order, not only byte-identical to it. In 0.6.4, replacing `+0.0` when `min_value` was `-0.0`
  (or `-0.0` against `+0.0`, or a `BYTE_ARRAY` DECIMAL with different leading sign bytes) left the exact flag true,
  so other readers could return an incorrect `min` or `max`.
- `UPDATE` on a `UINT_8` or `UINT_16` column now refuses values from `2^31` to `2^32 - 1` instead of writing an
  out-of-range integer.
- `UPDATE` now adjusts a `FLOAT` or `DOUBLE` column chunk's `nan_count` instead of dropping it. In 0.6.4, losing
  `nan_count` while keeping finite bounds let readers that rely on those bounds (and zpq with `--trust-stats`) miss
  `NaN` rows or return an incorrect `max`.
- `UPDATE` now refuses setting a non-`NULL` value on a Parquet `NULL` (`LogicalType::UNKNOWN`) column instead of
  writing a value that cannot be decoded.
- `UPDATE` now patches per-page `OffsetIndex` unencoded byte counts whenever any edited page changes length, even when
  opposing page changes cancel across the chunk.
- A file that `UPDATE` changed in 0.6.0 to 0.6.4 can still have a bound marked exact that isn't, or lack its
  `nan_count`. A plain copy or another `UPDATE` can keep both faults.
  [Files written by zpq before 0.7.2](docs/statistics-trust.md#files-written-by-zpq-before-072) says how to write such a file
  again with correct statistics.
- In 0.6.4, `--profile` or `profile_url` naming an input or output could replace the data with a
  trace, even on a failed request. zpq now checks named and expanded inputs and the destination,
  including redirected stdout when it carries the answer. The CLI exits 2. Requests report
  `ProfileUrlConflict`.
- A join with `-o` naming its right-hand input could replace that file with the result. zpq now
  checks every input and refuses the collision before writing.
- An S3-compatible store could return HTTP 200 with a namespaced XML error while completing a
  multipart upload. 0.6.4 could report success without writing the object. zpq now checks the
  completion body and never guesses another writer's upload ID.
- A glob on S3 could read only some of the files in 0.6.4, without an error, if the store's list reply was cut off, was
  marked truncated without a continuation token, or had an entry without a name. It could ask without end if the store
  sent an empty token or one that it had sent before. Now zpq fails with an error in these cases, and takes an empty
  token at the end of a complete list for what it is.
- One failed list request, such as a 503 from a busy store or a connection that closed early, ended `zpq query` and
  `zpq inspect` in 0.6.4. zpq now sends the request again, up to eight times.
- A pattern takes one `*`, in the file name. For two of them there (`d/a**.parquet`), 0.6.4 said that no files matched,
  even if there were some. zpq now refuses the pattern (`BadArgs`) and says why. The code for a pattern without a match
  is `NoFiles` now, not `NoMatches`.
- Copying several small Parquet files into one could fail in 0.6.4 if the files spell a nullable column differently,
  such as `s` and `S`: `SELECT *` over them with `-o` ended with an error such as `ShortDecode`, though the files are
  valid. In rare cases it ended with exit 0 and a file that nothing can read. If you have combined such files with
  0.6.4, read the result once to check it. 0.7.0 copies all rows and NULLs, and the column is called as in the first
  file. Only dictionary-coded columns in data pages of version 1 were affected.
- Repeated or joined columns no longer produce duplicate Parquet field IDs. Copying part of a MAP
  or VARIANT drops the annotation that made some outputs unreadable. Integer `round(max(x), -1)`
  keeps the integer type. Unsigned arithmetic over extrema checks the unsigned range.
- Fixed mixed numeric comparisons and conversions near precision limits, overflowing intermediate
  sums, duplicate keys in IN subqueries and name collisions in windows and set operations.
  A constant-false WHERE over dictionary groups produces no groups. Structured plans reject a
  binary `neg` operator.
  A FLOAT or DOUBLE `>` or `>=` filter could miss a damaged file whose footer overstated its rows.
- A condition on two TIME columns of different units, such as `ms = us`, returned incorrect rows in 0.6.4, which
  compared the stored integers. zpq now compares the times.
- In a query over several files, 0.6.4 could read an integer column with the first file's sign. With the UINT8 value `1`
  in the first file and the INT8 value `-1` in the second, `sum(k)` gave 4294967296 instead of 0, `GROUP BY k` had a
  group 4294967295, and `WHERE k < 0` found no rows. zpq now keeps the numbers of both files as they are.
- If a column was BOOLEAN in the first file and an integer in the second, 0.6.4 grouped the integers as BOOLEAN: `0` to
  `3` gave one group `false` and three groups `true`. If the integers came first, `true` and `false` became `1` and `0`.
  zpq now refuses to read such a column across the files (`SchemaMismatch`) and says how to combine them.
- If files store a TIMESTAMP or TIME column in different units, 0.6.4 mixed the numbers: after a file in milliseconds, a
  date of 2025 in microseconds was taken for one in the year 56973. So `min`, `max`, groups and `WHERE` could be
  incorrect. A query that uses such a column is now refused with a message that names the files.
- An Arrow stream from libzpq could hang the program in 0.6.4: if an exception left `with zpq.Zpq() as z:` while a
  stream was open, if DuckDB joined two streams of one context, or if a stream was released while it waited for memory.
  Now streams share their context's memory, and closing the context ends them. A request that would wait for a stream
  that nobody reads fails with `StreamsHoldMemory` after 30 s.
- An Arrow stream from libzpq now takes only ordinary queries. A request with an `operation` or a `plan`, which are for
  workers and their coordinator, is refused with `ArrowOperationConflict`. In 0.6.4 a stream of `capabilities` ended
  without rows or an explanation.
- In 0.6.4, opening a second libzpq context replaced a SIGPIPE or SIGIO handler that the program had installed after
  opening the first.
- Fixed a hang on threaded WebAssembly reads of Snappy data and a failure in libzpq on macOS
  caller threads with 4 MiB of free stack.

### Known limits

- With a coordinator of zpq 0.6, `min` and `max` of a TIMESTAMP or TIME can be incorrect if some files store it in
  milliseconds and others in microseconds or nanoseconds: the workers' answers are compared as bare numbers. 0.6.4's own
  workers do the same. A coordinator of 0.7.0 refuses such a query with `SchemaMismatch`. Query the files of each unit
  separately.
- A subselect with a large `LIMIT` holds the rows that it lets through if it also has a `WHERE` or an `OFFSET`. 0.6.4
  passed them on. Only the columns that the query uses count: two BIGINT columns take about 18 MB for a million rows. So
  `SELECT k, sum(v) FROM (SELECT * FROM t WHERE v > 0 LIMIT 10000000) GROUP BY k` over 4 million rows needs 65 MB, where
  0.6.4 needed 2. With less it's refused with `ExceededMemoryBudget`. Raise `--max-memory`, or leave out a `LIMIT` that
  keeps every row anyway.
- Some Parquet files are no longer copied as they are: those with a DECIMAL stored as `BYTE_ARRAY` or in more than 16
  bytes, and those with a column of the NULL type that isn't stored as `INT32`. It makes no difference whether you ask
  for that column. The values are the same, but INT96 is written as a TIMESTAMP in nanoseconds, which refuses years
  before 1677 and after 2262, and FLOAT16 next to an INT96 is written as DOUBLE. Lists, maps, and a DECIMAL with more
  than 38 digits or in more than 16 bytes are refused. Name the columns without them (`--columns a,b`). If you need the
  lists or maps, first write the file again with another tool, so that each DECIMAL has at most 38 digits and is stored
  as `INT32`, `INT64` or up to 16 bytes, and the NULL column as `INT32`. DuckDB and PyArrow do that for most files, but
  DuckDB turns a DECIMAL with more than 38 digits into a DOUBLE.
- `UNION`, `UNION ALL`, `INTERSECT` and `EXCEPT` refuse an INT96 column beside a TIMESTAMP in nanoseconds. 0.6.4
  answered them. Write `epoch_ns(t)` in every SELECT to combine the exact nanoseconds as a BIGINT.
  `CAST(t AS TIMESTAMP)` in every SELECT gives a TIMESTAMP in microseconds. It cuts INT96 but rounds the other type, so
  the same moment can come out one microsecond apart and count as two.
- `regexp_extract` and `regexp_replace` can take a longer match than DuckDB for a repeated group that can match nothing
  and has another choice after that, such as `(|a)+`. 0.6.4 did the same.
  [docs/capabilities.md](docs/capabilities.md) has examples.

## 0.6.4 — 2026-12-13

Bug fixes for zpq 0.6. For what 0.6 introduced, see 0.6.0 below.

**Incorrect answers fixed:**

- A `WHERE` that combined `IS NOT NULL` with an expression, a join or an `IN (SELECT ...)` on the same column could return wrong counts, sums and groups. For example, `count(*)` with `WHERE v IS NOT NULL AND v % 5 = 3` could return 0. It affected 0.6.0 to 0.6.3 on files with page indexes, which includes files written by zpq. With `--trust-stats`, a range such as `v >= 0` in place of `IS NOT NULL` had the same effect.
- A `GROUP BY` with `count(*)` over a dictionary-coded key with a constant-false `WHERE` (such as `WHERE 1 = 2` or `WHERE 1 = 0`) could return every group with its full count instead of 0 rows, and `SELECT DISTINCT` over a dictionary-coded key with a constant-false `WHERE` could return every key instead of 0 rows.
- A `GROUP BY` with `count(DISTINCT ...)` and an `ORDER BY` term not in the `SELECT` list (such as `ORDER BY count(*) DESC` or `ORDER BY k` when `k` is omitted) could print and write an extra unnamed column.
- A scalar aggregate of a decimal or whole-number literal (such as `sum(1.50)`, `avg(-0.10)`, `sum(2)` or `min(1)`) alongside `HAVING` or a `DOUBLE` expression aggregate could return a wrong number or fail with a decimal overflow.

**Crashes and hangs fixed:**

- A join with two conditions, at least one of them on a text column (such as `f.v = d.k AND f.s = d.sk`), could crash when the `WHERE` also compared that column with an empty string (such as `f.s <> ''`) and the column was not dictionary-coded. It affected 0.6.0 to 0.6.3.
- Writing a CSV aggregate whose integer `sum()` exceeds 64 bits to Parquet (`-o out.parquet`) could crash or hang instead of returning `AggIntTooWide`; it now exits cleanly with that error, leaves no new output file behind, and leaves any existing output file untouched.
- A SQL join that returns, groups by, aggregates, or filters on a column of a joined table when the main input is read in pieces (such as an S3 input larger than 64 MiB) read past the end of the main file's column list while sizing its decode probe buffer, risking a crash from reading past mapped memory; joined columns have no chunk in the main file and are now skipped.

## 0.6.3 — 2026-11-29

Faster queries over many files and over AWS Cost and Usage Report (CUR) exports, and date functions on INT96 timestamps, for zpq 0.6. For what 0.6 introduced, see 0.6.0 below.

**Faster:**

- Aggregate queries can filter and group dictionary-encoded INT96 timestamps by code while preserving exact epoch nanoseconds.

- **A query over many local files parses their footers on several threads.** Each footer was parsed in turn on one thread before the scan, so a cold file's two metadata reads (its leading magic and its footer) waited one file at a time. They now wait beside each other on the query's threads (`-j`). On a 181-file cost-report month, a grouped count fell from about 110 to 49 ms cold and from 49 to 31 ms hot. Answers, error messages and exit codes are unchanged: a bad file is still named as the first one in input order. `ZPQ_FOOTER_PARSE=serial` parses on one thread, as before.

- **A GROUP BY of one dictionary-encoded string key with a float SUM or AVG runs about a third faster**, such as the top 20 parent resources by cost behind `IS NOT NULL`. It now groups by dictionary code when a row group holds more than 4096 keys, reads the summed DOUBLE columns (and a string argument) as dictionary codes when the filter is on the key itself, and uses the key's codes directly when the filter leaves no NULL key. Answers, including the bits of every float sum, are unchanged at every `-j`.

- **A GROUP BY with a DOUBLE sum or average over millions of groups merges its partial results on several threads.** To keep a float sum's bits the same at every `-j`, such a query folds fixed blocks of the input into tables of their own and merges them in input order. That merge ran on one thread into one table, and with millions of groups the other threads waited on it for most of the query. The merged groups are now split by key hash into parts, each merging the blocks in input order on whichever thread is free, so every group still adds its partial sums in the same order. Ranking 2.2 million resources by cost over a 181-file cost-report month fell from about 9.5 to 6.2 s. Answers are unchanged, and so is the memory a query needs: a scan the parts make too big for `--max-memory` runs again on one table, and an input that cannot be read twice (a windowed S3 read) keeps the one table. `ZPQ_ORDERED_PARTS=0` merges into one table, as before.

- **A GROUP BY of `date_trunc`, `CAST AS DATE` or `EXTRACT`/`date_part` of a dictionary-encoded INT96 timestamp groups by dictionary entry**, such as the daily cost trend `GROUP BY date_trunc('day', line_item_usage_start_date)`, with or without a filter on another column. The calendar function is evaluated once per dictionary entry instead of once per row, and entries that share a value (the hours of one day) share one group, so rows fold by dictionary code as a GROUP BY of the timestamp itself does. A row group whose dictionary holds an entry the function cannot read, or one it makes NULL (`TRY_CAST`), is evaluated per row, as are other functions of the column (`strftime`, arithmetic), a calendar key beside a computed key that is not one of these, calendar expressions in a WHERE, and INT64 TIMESTAMP and DATE columns. Answers, including the bits of every float sum, are unchanged at every `-j`. `ZPQ_ENCODED=0` evaluates per row.

- **`count(DISTINCT)` of a DECIMAL column keeps a value that fits 64 bits as a 64-bit key**, as it does an integer, however wide the column is stored. A GROUP BY's groups then keep a few values inline instead of each holding a set of 128-bit keys: `count(DISTINCT)` of a DECIMAL by a 10,000-value key runs about 20% faster than in 0.6.2, and INT96 timestamps, now read exactly, as fast as before. Values past 64 bits still count exactly beside the rest. Answers are unchanged. Known limitation: a `count(DISTINCT)` set holding values wider than 64 bits (wide DECIMALs, INT96 instants far from today) in a few large groups is up to about 40% slower than in 0.6.2.

**Queries that now answer:**

- **Calendar expressions accept Parquet INT96 timestamps.** Use `date_trunc`, `CAST AS DATE`, `CAST AS TIMESTAMP`,
  `EXTRACT`, `date_part` and `strftime` to filter, group, sort or aggregate INT96 data. Calendar operations keep the last
  nanosecond of a day on that day. Direct comparisons and min/max retain nanosecond precision. Unsupported forms
  name the function and INT96 in the diagnostic.

- Conditional expressions, grouping, CTEs, set operations and windows preserve INT96 nanoseconds.
  Whole-file copies preserve the original INT96 bytes. Re-encoded timestamp columns write TIMESTAMP_NS
  and report out-of-range instants. CASE rejects
  numeric branches mixed with INT96. An out-of-range INT96 becomes NULL under TRY_CAST to text.
  DATE and TIMESTAMP literals can appear on either side of a comparison with an INT96 column.

**Changed:**

- sum and avg over INT96 timestamp columns are refused by name. zpq 0.6.2 answered them as raw nanosecond numbers.

## 0.6.2 — 2026-11-27

Bug fixes and one performance improvement for zpq 0.6. For what 0.6 introduced, see 0.6.0 below.

**Incorrect answers fixed:**

- **A bare `avg()` of a DECIMAL column compares its exact average in QUALIFY too, and a window function reads it as a DOUBLE.** `QUALIFY avg(x) = 0.333333` no longer keeps a group whose average is 1/3, whether the average is written out or named by its alias; before, QUALIFY compared the mean rounded to the printed scale. The same DOUBLE is read where a bare `avg()` sits beside a window function, as in `avg(x) + row_number() OVER (...)`, and where it is a window function's argument, as in `min(avg(x)) OVER ()` or `lag(avg(x)) OVER (ORDER BY g)`, as in DuckDB. `sum(avg(x))` and `avg(avg(x))` over a window are refused by name, as a window SUM or AVG of any DOUBLE is; before, they added the rounded means. What a bare `avg()` prints is unchanged.

- **Date parts of an infinite DATE or TIMESTAMP are NULL, and `date_trunc` of one keeps the infinity.** `year(t)` of an infinite TIMESTAMP was 294247 (or -290308), so `max(year(t))`, `count(year(t))`, `GROUP BY year(t)` and `WHERE year(t) > 2000` counted the infinite rows as years; they are now NULL, as in DuckDB. This covers every part (`year` through `microsecond`, `dayofweek`, `isodow`, `dayofyear`, `date_part` and `EXTRACT`) and every TIMESTAMP unit, with or without a time zone. A date part of an infinite DATE and `date_trunc` of an infinite DATE or TIMESTAMP answer instead of failing. With `-o`, a date-part column is now written as nullable (OPTIONAL) in every file, as `epoch` already is, because an infinite DATE or TIMESTAMP gives NULL.

- **`--format csv` prints an infinite DATE or TIMESTAMP as `infinity` or `-infinity`, as DuckDB does.** Before, it printed the stored value as a calendar date, such as `294247-01-10 04:00:54.775807`. JSON output is unchanged: it prints the stored integer.

- **On arm64 (Linux and Apple Silicon), an AVG of a DECIMAL wider than 4 digits gives the same DOUBLE as on x86_64.** The grouped, filtered and window AVG follows DuckDB's x87 `long double` division, which zpq now computes exactly in integers on every target. Before, the software 80-bit divide used outside x86 could miss its last bit. In a few cases that changed the double, so the mean of three 2.505s at DECIMAL(38,37) rounded to 2.51 where x86_64 and DuckDB give 2.5.

- **A DOUBLE or FLOAT `%` with no answer is `-nan` on every host.** `inf % 1.0`, `x % 0.0` and `x % -0.0` are the negative NaN DuckDB prints on x86_64 Linux; before, ARM builds printed `nan` there while x86 builds printed `-nan`. A NaN operand still keeps its sign, and nothing else about float formatting changes.

**Queries that now answer:**

- **An integer column compares exactly with a number that has a fraction or lies past its type.** `WHERE i8 > 5.5`, `WHERE i8 > CAST('5.5' AS DECIMAL(5,1))`, `WHERE i64 < 9223372036854775808` and `WHERE i32 < 3000000000` were refused as an invalid value in the filter; they answer as DuckDB does (`i8 > 5.5` is `i8 > 5`, and `i32 < 3000000000` holds for every row), in WHERE, HAVING and `--filter`, for signed and unsigned columns. A literal written as an exponent is a DOUBLE and is still refused.

- **`%` and `//` in a SQL WHERE run and match DuckDB.** Earlier notes and docs said a WHERE predicate refuses them; only the `--filter` flag does, and over aggregates they are still refused by name.

- **In a join, `WHERE d.flag = TRUE` (or `FALSE`) on a BOOLEAN column works.** The join planner read `TRUE` and `FALSE` as column names, so the query was refused as naming an unknown column; `WHERE d.flag` was unaffected.

**Crashes:**

- **A very long chain of operators in a query (`a OR b OR …`, `1 + 1 + …`, `s COLLATE c COLLATE c …`) no longer crashes zpq where it used to.** The parser builds such a chain at any length, but two steps after it walked the chain one stack frame per operator. Debug builds crashed from about 775 operators on Apple Silicon and 2,400 on x86_64, and optimized builds from about 60,000 (a 120 KB query). Debug builds now read chains of about 30,000 operators, and optimized builds several times longer than before; on Linux that is past the longest query a command line can hold. Other steps still take a little stack per operator, so on macOS, whose command line holds about 1 MB, a SELECT-list `+` chain of roughly 170,000 terms or more can still crash an optimized build. Results are unchanged, and no query that ran before is refused.

**Faster:**

- **A join's top rows by an integer, DATE or TIMESTAMP column of its probe table read only the row groups that can hold them.** `SELECT f.id, d.name FROM f JOIN d ON ... ORDER BY f.id LIMIT 20` first ranks the joined rows by `f.id` alone, which shows the key the 20th row has, then reads and groups only the rows no later than it, skipping every row group whose statistics put it after. On a 3-million-row probe in 25 row groups that joins by a composite string key, that is one row group read instead of all of them. The rows and their order are unchanged, ties and duplicates included. `ZPQ_JOIN_TOPK=0` turns it off.

**Clearer refusals:**

- **A `lag` or `lead` default outside an 8- or 16-bit column's range, or a negative one for an unsigned column, is refused by name.** `lag(i8, 1, 200)` over a TINYINT column failed as a decode error on zpq's own scratch file, and `lag(u32, 1, -1)` over an unsigned 32- or 64-bit column answered the type's maximum; both are now the `WindowDefaultType` refusal, where DuckDB raises a conversion error too.

- **`IGNORE NULLS` on a window function, QUALIFY beside ROLLUP, CUBE or GROUPING SETS, and a join over a CSV input are refused with a message that names them.** Each was documented as refused by name but printed "invalid SQL; check the syntax shown above" with nothing shown, or that the CSV was not a valid Parquet file.

- **The UPDATE refusal message says what UPDATE refuses.** It listed the options UPDATE accepts as if no others were allowed; it now names the ones it refuses: `--format`, `--limit`, `--explain`, `--codec`, `--bloom-filter`, `--profile` and `--profile-summary`.

**Documentation:**

- **The documentation says that an alias on a `COLUMNS(...)` item that expands to several columns is refused.** The alias names each of the columns, which makes duplicate output names, and zpq's output columns have distinct names.

## 0.6.1 — 2026-11-26

Bug fixes for zpq 0.6. For what 0.6 introduced, see 0.6.0 below.

- **A bare `avg()` of a DECIMAL column compares its exact average in HAVING, ORDER BY, the LIMIT cut, window PARTITION BY/ORDER BY and QUALIFY.** In those clauses (including ORDER BY expressions, aliases and positions), zpq compares the DOUBLE from the exact sum and count, as documented, and `ORDER BY avg_state(x)` over a DECIMAL ranks by the same value; before, it compared the mean rounded to the printed scale, so `HAVING avg(x) = 0.005` kept a group whose average was 1/201. What a bare `avg()` prints is unchanged, and an outer query that reads an average column from a CTE or subquery still sees the printed DECIMAL.

- **`round(x, n)` of a DOUBLE rounds the double's exact value at a halfway, half away from zero.** `round(CAST(2.675 AS DOUBLE), 2)` is 2.67 because that double is just below 2.675 (a DECIMAL literal such as `round(2.675, 2)` is exact and gives 2.68); before, zpq scaled and rounded, which could round in the incorrect direction at a halfway.

- **`date_part` and `epoch_us` of a TIMESTAMP_NS truncate to the microsecond instead of rounding.** The year of `1969-12-31 23:59:59.999999999` is 1969. Casts are unchanged.

- **The remainder of an integer type's minimum by -1 is 0 instead of an overflow error.** For example, `CAST(-128 AS TINYINT) % -1` is 0. Integer division `//` of the minimum by -1 is still an overflow error.

- **A timestamp earlier than about 290,309 BC prints and converts instead of being refused.** Values such as `290309-12-21 (BC) 23:59:59.999` print and convert.

- **DATE and TIMESTAMP literals and `CAST('…' AS DATE)` work as values in SQL expressions, and `DATE - DATE` is a BIGINT count of days.** They work in projections and aggregates, for example `SELECT date_diff('day', DATE '2024-01-01', day)`. A type error in an expression names the expression and its types instead of a bare "type mismatch in expression".

- **`zpq --help` describes CSV input accurately.** The help text states that aggregates read a CSV directly, instead of implying they need Parquet.

- **macOS: the zpq binary no longer exports weak symbols, so macOS no longer re-binds them on every launch.** On Apple Silicon, `zpq --version` goes from about 3.0 ms to 1.3 ms, and a short query is about 2 ms faster per run. The macOS builds of the TLS library (BoringSSL) are rebuilt with hidden symbols and no embedded build paths.

- **Builds: the build declares each optimized compile's memory per architecture, and the wasm32 build compiles again.** arm64 builds stay within a memory cap instead of being killed.

- **Development: the test suite checks answers against DuckDB 2.0.1 and runs natively on macOS.** The fanout and Lambda test servers use portable socket calls.

## 0.6.0 — 2026-11-21

- **Performance against 0.5.2 and the other engines.** On the release benchmark, geometric mean wall time is 0.97× zpq 0.5.2 cold and 0.98× hot, with no confirmed regressions, and every write case beats DuckDB 2.0.0 and Polars 2.1.0 in both lanes. Against DuckDB 2.0.0 on AWS S3, Cloudflare R2 and Backblaze B2, geometric mean wall time is 0.72×, 0.70× and 0.69×, with every timed answer verified. On the joins suite against DuckDB 2.0.0, geometric mean wall time is 0.44× cold and 0.41× hot locally, and 0.56× over S3 (RustFS).

- **Joins return rows, join on several key columns, and keep same-named columns apart.** A join without an aggregate answers its rows as DuckDB does, duplicates included, with ORDER BY, LIMIT and OFFSET; FLOAT and DOUBLE row items are refused by name for now. A join on two or more key columns binds them together, and falls back to its first key when the packed key would not fit in 63 bits. Two tables' same-named columns stay apart by their qualifiers. An ORDER BY name that is both a select alias and a qualified column sorts by the column, as DuckDB does, in joins and on single tables.

- **Joins accept more of the queries people write.** A glob or several files can be a join's probe table, EXTRACT works inside a join, USING joins two tables on one column, and a build side that isn't unique on its key no longer refuses when the other side is. Every join refusal now names the feature it lacks.

- **Joins carry DECIMAL dimension columns.** A DECIMAL column from a join's dimension side keeps its scale through filters, GROUP BY, aggregates and comparisons.

- **Joins carry dimension strings to the result cut, compare numeric dictionary codes across files, and probe dense keys in one pass.** Only the rows that survive LIMIT fetch their dimension strings, a numeric comparison reads each side's own dictionary, and a dense INNER or SEMI probe captures slots and narrows the selection together. An expression over two copies of a self-joined table's same-named column is refused by name.

- **Joins read NULLs in a dimension's columns, and join on string keys.** A build-side column holding NULLs answers as DuckDB does, and a join on a VARCHAR key matches by bytes. A fetched DATE or TIMESTAMP key keeps its type in CSV and Parquet output.

- **EXISTS and NOT EXISTS subqueries run as joins.** A correlated EXISTS becomes a semi join and NOT EXISTS an anti join, with SQL's NULL rules: NOT EXISTS ignores NULL keys where NOT IN does not.

- **Joins spend less CPU per row.** A small dimension table keeps its columns dictionary-coded, composite-key probes prefetch their hash slots, and DECIMAL columns compare with each other in 128-bit integers. On TPC-DS SF10, ds19 runs in 62 ms instead of 162 and ds23 in 83 ms instead of 153.

- **Joins keep a plain key plain.** A numeric build-side column stored PLAIN is no longer run through a dictionary just because the build's filter reads it.

- **Joins fetch later.** A dependent column is fetched as the scan reads it, and a fetched GROUP BY value waits for the LIMIT cut, so fewer rows are copied.

- **A join skips probe row groups its dimension's keys cannot match.** An inner or semi join on one integer or DATE key compares each probe row group's corroborated statistics with the range of keys the filtered dimension kept, and skips the groups wholly outside it. The TPC-DS inventory join reads 217 of 1,084 row groups instead of all of them, and over S3 sends 149 requests instead of 733. `--scan-all` turns it off.

- **Joins run over S3.** Tables on S3, or a mix of local and S3 tables, join as local ones do, with the same answers. A build side larger than the query's memory budget is refused by name.

- **Joins over S3 start sooner.** zpq reads each remote footer with one request, fetches a join's footers together and lists each glob once, so a small S3 join makes about half as many requests before it starts. The joins suite runs 9% faster over S3.

- **S3 joins start sooner and never mix object versions.** zpq reuses the footers and file tails its binder already read and checks every later read's ETag against them. A join over many small S3 files makes about half the requests, and an object replaced mid-query makes the join bind again once or fail with a named error. Stores that reject If-Match fall back to plain reads that are still checked.

- **Joins over S3 read about a third fewer bytes.** Outside Lambda, zpq sizes the gap it bridges between column chunks from the link's bandwidth shared across its requests in flight, so large S3 joins read about what DuckDB reads, and the joins suite runs 17% faster over S3. Lambda keeps its previous gap.

- **An S3 query keeps its connections for its whole run.** Binding, the join's lookup and probe, a re-planned join and CTE stages now share one set of S3 connections instead of each opening its own, so a query pays for each handshake once (a small Lahman join over S3: six connections to two, 15% faster).

- **Every S3 read checks the object's version.** A Parquet object replaced while zpq reads it now fails with a named error (`InputChanged`) instead of returning a mix of old and new data. This covers every query shape, including fan-out and Lambda, where workers must agree on each object's ETag before their results are merged. A store or proxy that drops the ETag from range responses now fails the query instead of risking a mixed answer.

- **S3 Express One Zone: directory buckets on zonal endpoints, CreateSession session credentials with one shared refresh, reads, writes and multipart with CRC32, and unsorted directory listings handled.**

- **S3 Express: a failed refresh thread no longer fails requests.** If the background session refresh can't start a thread, zpq keeps serving the still-valid cached session instead of failing the request.

- **S3 errors name the operation, bucket and key, report S3's own code and message with credentials redacted, and tell a missing multipart upload apart from a missing bucket.**

- **A small S3 read that fails reports the store's error.** A ranged GET whose error response was larger than the requested range reported BodyTooLarge. zpq now reads up to 1 MiB of the error document and names the store's code, message and object path, an endless error stream fails within about 2 MiB, and a SlowDown on a small read backs off and retries.

- **S3 globs read keys with `&`, `<` or `>`.** zpq decodes the XML escapes in S3 listings, so such a key no longer fails the glob with a 404, and a listing of more than 1,000 keys pages on when its continuation token holds such a character.

- **An S3 glob no longer reads files in subdirectories.** `*` stops at `/`, as it does for local files. Before, `s3://b/dir/p*.parquet` also read `dir/sub/p1.parquet` and counted its rows.

- **zpq builds for the browser again.** The wasm32-wasi build that runs the site's Playground now comes from mainline zpq, single-threaded or with a shared-memory thread pool. Native builds are unchanged.

- **Fan-out is native: `zpq fanout` and the Lambda coordinator mode plan, invoke and merge in Zig, replacing the Python coordinator.** Joins fan out too, by aligned key ranges from footer statistics or with a replicated small side. Invoke retries transient failures.

- **Lambda cold starts read less of the binary.** The Lambda build links the code a cold start runs first, in the order it runs, so a cold start touches about half as many blocks of the binary. Init falls by about 7 ms on arm64 and 16 ms on x86_64.

- **Fan-out and footer-only S3 queries no longer crash on large footers.** A footer-only S3 open kept its plan bound to a footer it had already freed. A Lambda fan-out over files with large footers could crash its workers, and `--explain` or `LIMIT 0` over S3 could crash or print freed memory. The footer cache also hands out copies now, so a concurrent update can't free an entry still in use.

- **A cold scan reads its first row groups ahead.** The first claim now asks the kernel for the opening row groups up front instead of leaving the first workers to fault them in one read at a time, so short cold aggregates no longer depend on a lucky startup stall, as they did in 0.5.2: about 15% faster where the device reads ahead little (128 KiB), about 5% where it reads ahead 1 MiB.

- **Scans count and group faster, and footers parse in place.** Histogram columns fold their entries once and count codes in cache-sized lanes, a lone GROUP BY key is filtered once per dictionary entry, and a footer parses in place into one block. On a Ryzen 9 9950X desktop, ClickBench q7 runs 39% faster hot and 28% cold, q2 25% and 17%, and q29 23% and 14%.

- **A GROUP BY scan no longer pays for code it doesn't run.** The lone-key dictionary filter is compiled only into the scans that use it, which brings the long-string COUNT(DISTINCT) cells back to 0.5.2's speed while keeping 0.6.0's gains on filtered lone-key counts.

- **An unordered GROUP BY … LIMIT builds only the groups it returns.** Without ORDER BY or HAVING, a dense GROUP BY with LIMIT n [OFFSET m] keeps the first n+m groups in first-appearance order straight from its lanes instead of building them all.

- **q06-style composite GROUP BY with SUM is faster: dense keys sum straight into lanes.**

- **Joins decode in L2-sized slices, and cold scans no longer stall on memory mapping.**

- **Fewer memory-map calls in hot loops, so cold scans don't stall behind their own reads.**

- **Local reads share one admission budget per device, so spinning and unknown storage read in order. Outputs sync their directory after the atomic rename. A failing disk ends a query with a clear error naming the file and offset.**

- **Re-encoding writes of wide rows are faster again.** A write with more columns than encode workers used to encode only a quarter of the workers' row groups at a time, so most turns sat idle behind each group's slowest column. It now encodes one row group per worker, within the same memory share. Output bytes don't change. On a 16-thread placement, bench100 W4 (14 columns, filter, zstd) went from 218 to 173 ms, and an SF10 lineitem re-encode from 6.2 to 4.5 s (zstd).

- **Compaction keeps merged row groups within the row and byte targets, and copies a group that can't merge as it stands.** Rewriting DuckDB's 122,880-row groups no longer pairs them into 245,760-row groups.

- **Compaction coalesces small row groups by merging their pages, without re-encoding: DuckDB-like row groups at 2-4x DuckDB's speed.** Row groups already near the target are still byte-copied.

- **Copy and compaction no longer add Bloom filters nobody asked for.**

- **`SELECT *` beside other items is refused instead of answered incorrectly.** `SELECT *, a + 1 AS one` silently dropped `one` (since 0.5.1); zpq now refuses it by name. List the columns instead.

- **Fixed: statistics for variable-width BYTE_ARRAY DECIMAL were compared in the wrong byte order, which could make readers skip matching rows.** zpq now ignores BYTE_ARRAY DECIMAL statistics written by zpq before 0.6.0, on read, copy and recompression.

- **UPDATE reports RollbackFailed and InputChanged correctly.**

- **A parallel top-k cut that runs out of memory retries on one worker instead of refusing.**

- **zpq-check no longer crashes printing errors in fresh-case runs.**

- **Release archives ship every guide the manual references.**

- **A WHERE comparing two columns no longer fails when the output is Parquet and either column is dictionary-encoded.**

- **macOS: CSV reads no longer hit SIGSYS.**

- **Native Windows x86_64: the CLI, Parquet reads and writes, S3 and TLS with system certificates, Unicode and verbatim (`\\?\`) paths, and a release zip.**

- **zpq reads CSV.** A local `.csv`, `.tsv` or `.txt` file (or any file with `--input-format csv`) is parsed in parallel
  chunks. It can be written to Parquet whole or with `--columns`, `--filter`, `--select` and SQL `SELECT ... WHERE`, or
  aggregated with `GROUP BY`, `HAVING`, `FILTER (WHERE ...)` and `DISTINCT` as the file is parsed. The answer is the
  same one the query gives over the Parquet it writes, at every `-j`.
  - A column's type holds every value exactly, or the column is text: BIGINT, DECIMAL up to 38 digits, DOUBLE only
    where its text round-trips, DATE, TIMESTAMP (with time zone), BOOLEAN. `02134` stays text and a decimal stays
    DECIMAL. When a value past the sample doesn't fit its column's type, the column widens and the query starts again;
    `--csv-strict` and `--csv-types` refuse instead.
  - RFC 4180 quoting, LF or CRLF, a BOM, and a sniffed `,` tab `;` `|` delimiter and header (`--csv-delimiter`,
    `--csv-header`, `--csv-null`). A malformed field, a record with the wrong number of fields, UTF-16 and backslash
    escapes are refused with the line, byte and column.
  - `ORDER BY`, `LIMIT`, `OFFSET`, joins, more than one input and S3 CSV input are refused by name; write the Parquet
    first. Everything a CSV query holds is drawn from `--max-memory`.

- **Faster CSV aggregates.** A CSV aggregate's chunks parse into pooled per-worker arenas, fold without copies and drop their pages behind them, and a one-byte string's dictionary code is its byte.

- **SQL: non-recursive `WITH` CTEs and subqueries in FROM (derived tables), with column lists, nesting and joins.** A `SELECT *` filter of one file is inlined into the query that reads it; anything else read runs once into a scratch Parquet file. `WITH RECURSIVE`, `LATERAL` and circular or duplicate CTEs are refused by name.

- **`percent_rank`, `cume_dist` and RANGE frames with an offset.** `percent_rank()` and `cume_dist()` answer with DuckDB's
  formulas (the rows before the row's peers over the partition's other rows; the rows up to the last peer over all of them), and a
  `RANGE BETWEEN n PRECEDING / FOLLOWING` frame reaches by its ORDER BY key: a whole number or a decimal on an integer, DECIMAL,
  DOUBLE or DATE key, an `INTERVAL` on a DATE or TIMESTAMP key, added in the key's type as DuckDB adds it (a TINYINT key is a
  `WindowRangeOverflow` at 127, `200 PRECEDING` on it adds in INTEGER, a decimal offset with more decimals than the key's 38
  digits leave is rounded as DuckDB rounds it), a NULL key framing its own peers. DuckDB's limits hold:
  a DECIMAL key's bound and an integer key's fractional offset are checked against its 38 digits (`WindowRangeOverflow`,
  `WindowRangeCast`), and a DATE's offset is an INTEGER whose day delta stays within the days a DATE holds (`WindowRangeKey`,
  `WindowRangeOverflow`). Checked against DuckDB 2.0.0 on 2,150 fuzzed queries, 0 differences, and in
  `tools/check/cases/sql_windows.json`.

- **Review fixes for the SQL scalar functions.** Integer overflow checks (`+ - * % //` at the SQL type DuckDB resolves)
  now apply in a GROUP BY key and under a function or `coalesce` too, as they do in a bare expression. The remainder
  or quotient of DECIMALs that falls back to DOUBLE converts each DECIMAL to the nearest double, so equal values stay
  equal (`0.100 % 0.1000000000000000000000000000000000000` was 0.1, it is 0). `make_date(2020, m, d)` over nullable
  columns no longer writes an unreadable Parquet column. `CAST(t AS DATE)` of a TIMESTAMP_MS past the range of
  microseconds is a conversion error instead of a wrapped date, as is a TIMESTAMP_MS before 290309-12-22 (BC) cast to a
  TIMESTAMP. TIMESTAMP_NS reaches microseconds to the nearest in `date_trunc` and `date_part` as in a cast; a UTC-adjusted
  TIMESTAMP_NS casts to a DATE from its nanosecond. **Now refused by name** (they answered wrongly or in a type DuckDB
  does not have): `coalesce` of times of different kinds, `date_trunc`, `date_part`, `date_diff` and a cast to TIMESTAMP
  of a UTC-adjusted TIMESTAMP_NS, and `date_diff` between UTC-adjusted microseconds, nanoseconds and UTC-adjusted
  nanoseconds. Nested block comments are read whole, and an unterminated one is a parse error.

- **WHERE compares two expressions in SQL.** `l_commitdate < l_receiptdate`, `l_extendedprice * (1 - l_discount) >
  50000`, `abs(a - 25) < z`, `30 < a + b`, and the same under AND, OR and NOT, in a single-table query, a join's probe
  or build side, a LEFT JOIN's ON and an `IN (SELECT ...)`, now run and match DuckDB (PDS-H q12 among them).
  - Numbers compare exactly unless one side is DOUBLE, strings byte by byte, and times only with times in the same
    unit.
  - A string against a number, or a DATE against a TIMESTAMP, is refused as a type mismatch.
  - A side of FLOAT arithmetic (`f + i`, `round(f)`) is refused by name: SQL rounds each step to FLOAT, and zpq
    computes in DOUBLE. A FLOAT column, and abs, coalesce, least, greatest, floor, ceil or CASE of FLOATs alone,
    compare as FLOAT.
  - Each side is evaluated over the rows earlier conjuncts kept.
  - No statistic prunes such a comparison yet.
  - LIKE, IN and BETWEEN, FILTER clauses and CASE conditions still take literals on their value side.

- **Row-level math and date parts in SQL.** `floor`, `ceil`, `sqrt`, `round(x, n)`, `least` and `greatest` over a column or
  expression, and `year`, `month`, `day`, `hour`, `minute`, `second`, `quarter`, `week`, `dayofweek`, `isodow` and
  `dayofyear` of a date or timestamp, in a SELECT, an aggregate argument or a GROUP BY key, match DuckDB (a DECIMAL keeps
  DECIMAL(p, 0) after `floor`, an integer floors to a DOUBLE, `least` skips NULLs, `sqrt` of a negative is NaN).

- **Aggregate review fixes.** `approx_count_distinct` of a TIMESTAMP_MS column hashes it as the microsecond timestamp DuckDB
  reads it as (it hashed the raw milliseconds: 978 where DuckDB answers 991). Grouped `arg_max` and `arg_min` merge their
  partials in input order, so the first row of a tie wins at every `-j` (a later row won at `-j4` and up). A computed
  argument over a dictionary-coded column (`arg_max(coalesce(s, s), id)`) no longer aborts. A FLOAT computed from a
  column (`quantile_cont(coalesce(fl, fl), q)`, `arg_max(fl + fl, id)`), which would answer DOUBLE where DuckDB's is
  FLOAT, is refused by name.

- **`arg_max` and `arg_min` in SQL.** `arg_max(arg, val)`, `arg_min(arg, val)` and their aliases `max_by`, `min_by`,
  `argmax`, `argmin` over integers, dates and times, DOUBLEs, FLOATs and text (ordered by those or a DECIMAL), scalar or
  per group, with a FILTER, answer in the type of `arg` what DuckDB does, with the first row of the scan winning a tie
  (the same at every `-j`; DuckDB's own tie varies with its threads). A DECIMAL `arg`, a BOOLEAN, an unsigned 64-bit
  `arg`, the three-argument list form and `DISTINCT` are refused by name.

- **`string_agg` in SQL.** `string_agg(text [, sep])` (and `group_concat`, `listagg`) over a text column or expression,
  scalar or per group, with a FILTER, answers the texts of the group in the order of the file (the same at every `-j`),
  joined by a constant separator; NULL over none. A non-text argument, a non-constant separator and `DISTINCT` are
  refused by name.

- **`median` and `quantile_cont` in SQL.** `median(x)` and `quantile_cont(x, q)` over an integer or DOUBLE column or
  expression, scalar or per group, with a FILTER, in a SELECT, HAVING or ORDER BY, answer the DOUBLE DuckDB does, bit for
  bit (NaN sorts last, infinities interpolate, NULLs are skipped), the same at every `-j`; equal to DuckDB on four
  columns of the 100-million-row ClickBench table. A FLOAT, DECIMAL, date, BOOLEAN or text argument, a negative,
  over-1 or non-constant quantile, and `quantile_disc` / `quantile` are refused by name. The values live in memory (8
  bytes each) against `--max-memory`.

- **`approx_count_distinct` in SQL.** `approx_count_distinct(col)` over a bare column, scalar or per group, with a FILTER,
  in a SELECT, HAVING or ORDER BY, answers the number DuckDB does: the same HyperLogLog (1024 registers, DuckDB's hash
  of each type) and estimator, merged by register maximum, so it does not depend on `-j` (identical to DuckDB on all of
  ClickBench's hits for eight columns of seven types). An expression argument and TIME, UUID, INTERVAL and INT96 columns
  are refused by name. A grouped sketch is 1 KB per group and counts against `--max-memory`.

- **`var_samp`, `var_pop`, `stddev_samp` and their aliases `variance` and `stddev` in SQL.** Over an integer, float or
  DECIMAL column or expression, scalar or per group, with a FILTER, in a SELECT, HAVING or ORDER BY. They fold Welford's
  running mean as DuckDB 2.0 does (bit for bit within a row group) and combine row groups in file order, so the answer
  is the same at every `-j`; across row groups DuckDB's own digits vary with its threads. `DISTINCT` and date, BOOLEAN
  and text arguments are refused by name.

- **`bool_or` and `bool_and` in SQL.** Over a BOOLEAN column, in a SELECT, with a FILTER or per group, they match DuckDB
  (NULL over no values); any other argument is refused by name.

- **`strftime` in SQL.** `strftime(t, format)` of a DATE or TIMESTAMP (a constant format of DuckDB's specifiers) runs in a
  SELECT, an aggregate argument or a GROUP BY key and matches DuckDB, including its year padding, week fields and
  `infinity`. An unknown specifier, an empty format and a TIMESTAMP_NS argument are refused by name.

- **Three-argument `make_date` and `date_diff` in SQL.** `make_date(year, month, day)` and `date_diff(part, start, end)`
  (also `datediff`) run over dates and timestamps of any unit, in a SELECT, an aggregate argument or a GROUP BY key, and
  match DuckDB, including its boundary counting (a month between 01-31 and 02-01), its weeks and its error for a date
  that is not one.

- **`split_part` and `regexp_extract` in SQL.** `split_part(s, sep, n)` and `regexp_extract(s, pattern [, group [,
  options]])` run over a text column or expression, in a SELECT, an aggregate or a GROUP BY key, and match DuckDB, each
  distinct text once. The separator, pattern, group and options are constants; the group-name list form is refused.

- **`%`, `//` and integer arithmetic typed as DuckDB types it.** `a % b` and `a // b` (DuckDB's integer division) run
  over integers, DOUBLEs and DECIMALs in a SELECT, an aggregate argument or a GROUP BY key and match DuckDB. Integer `+`,
  `-`, `*`, `%` and `//` now take the SQL type DuckDB resolves for the pair and raise its overflow error where the
  result leaves it (`SMALLINT 32767 + TINYINT 127` was answered as 32894). **Changed answer:** `/` between integers is a
  DOUBLE division, as in DuckDB (`7 / 2` is 3.5, where it was truncated to 3); write `//` for the integer division.
  `%` or `//` in a WHERE predicate or over aggregates, and of a date or text, are still refused by name.

- **Date and timestamp casts, and typed computed times.** `CAST(t AS DATE)` and `CAST(x AS TIMESTAMP)` (also `::` and
  `DATETIME`) convert between a DATE and a TIMESTAMP in any unit, in a SELECT, an aggregate argument or a GROUP BY key,
  and match DuckDB (a day is the floor, before 1970 too; TIMESTAMP_NS reaches microseconds to the nearest; a DATE past the
  TIMESTAMP range is a conversion error). A computed `date_trunc`, `epoch_ms`, cast or `coalesce` of timestamps used to
  leave as a plain INT64 in Parquet; it is now the TIMESTAMP it is (its unit, UTC-adjusted or not) in a row, a group key
  and a `min` or `max`, as a computed DATE already was.

- **`TRY_CAST`, and text read as a number, in SQL.** `TRY_CAST(x AS type)` (any cast zpq makes) is NULL where `CAST` would
  stop the query, in a SELECT, an aggregate argument or a GROUP BY key. `CAST` and `TRY_CAST` of a text to TINYINT,
  SMALLINT, INTEGER, BIGINT or DOUBLE read it as DuckDB 2.0 does (whitespace, `+`, `0x`/`0b`, `_` between digits, `1.5`
  and `1e3` as integers rounded half away from zero, `inf`/`nan`), checked against DuckDB on 64,000 generated strings;
  a text that is no number is a `ConversionInvalid` error for `CAST`. A text to DECIMAL, DATE or TIMESTAMP is still
  refused by name.

- **More scalar functions in SQL.** `t.g` for the query's one table (it failed as an unknown column); `epoch`, `epoch_ms`,
  `epoch_us`, `epoch_ns` and `EXTRACT(epoch FROM ...)` of a DATE or TIMESTAMP (the TIMESTAMP WITH TIME ZONE double differs
  from a TIMESTAMP's, as DuckDB's does); `cbrt`, `asin`, `acos`, `atan`, `sinh`, `cosh`, `tanh`, `degrees`, `radians`, `atan2`, `sign`
  and `trunc` (fuzzed against DuckDB on 140,000 rows each); `starts_with`, `ends_with`, `contains` and `regexp_matches` as
  BOOLEANs, in WHERE too; `dayname`, `monthname`, `last_day`, `weekofyear`, `strpos`, `concat_ws` and `mod`; `ascii`, `chr`,
  `repeat` and `position(needle IN s)`. `ln`, `exp`, `pow`,
  `sin` and their kin stay refused: DuckDB's math library differs from a current one's in the last digit for many inputs.

- **QUALIFY, `SELECT *` beside window calls, `ntile`, `first_value`, `last_value` and `nth_value`.** The usual `row_number() OVER (PARTITION
  BY g ORDER BY x) <= N` shape runs, with the aliases of select items usable in it, as DuckDB binds them (a column of the table first, then the
  last item of that alias; in a call or a window's argument too); `SELECT *` (and `* EXCLUDE (..)`) expands to
  the table's columns. Checked against DuckDB 2.0.0 on ~900 fuzzed queries.

- **Window functions in SQL.** `row_number()`, `rank()`, `dense_rank()`, `lag` / `lead`, and `sum`, `count`, `avg`, `min`, `max`
  `OVER (PARTITION BY .. ORDER BY .. [ROWS BETWEEN ..])` (the default frame and `ROWS` frames), over rows or over a GROUP BY's
  output, in expressions, with ORDER BY / LIMIT, match DuckDB 2.0.0 (fuzzed on ~1,000 queries). The query runs as stages, as set
  operations do: the rows sorted by the window's keys into a scratch Parquet file, a pass that adds the window columns, and the query
  over the result. Each pass sorts a view of the rows itself and writes them back in input order, so a query with no ORDER BY returns
  its rows as its input had them; the intermediate is held in memory, drawn on a ledger against `--max-memory`. `sum` / `avg` of a DOUBLE and the other frame
  shapes (`GROUPS`, `EXCLUDE`) are refused by name.

- **Unaliased computed columns are named as DuckDB names them.** `SELECT id, id + 1, upper(s) FROM t ORDER BY id` was refused
  as `missing --output or --aggregate`; its columns are now `id`, `(id + 1)` and `upper(s)`. Names were checked against DuckDB on
  over 500 generated expressions. What zpq rewrites before it reads, or prints differently from DuckDB (`CASE`, `//`, `EXTRACT`,
  `POSITION`, `TRY_CAST`, a qualified column), is refused as `SelectAliasRequired` until it has an alias.

- **`COLUMNS('regex')`, `COLUMNS(*)` and `COLUMNS(* EXCLUDE (...))` in SQL**: `SELECT max(COLUMNS('^l_.*date')) FROM lineitem`
  runs, each matching column an output named after it, as DuckDB's.

- **`ROLLUP`, `CUBE`, `GROUPING SETS` and `GROUPING()` in SQL** (`zpq query --query`): `GROUP BY ROLLUP (a, b)`, `CUBE (a, b)`,
  `GROUPING SETS ((a), (b), ())` and their products with plain keys match DuckDB, including the NULL a key takes in a set
  that leaves it out (in the key's own type), `GROUPING` / `GROUPING_ID`, HAVING per set and the grand-total row over no
  input. Each set is one GROUP BY query and the sets are combined as a UNION ALL, so an input is scanned once per set.
  It was `ColumnMustBeGrouped` (ROLLUP, CUBE) or a parse error (GROUPING SETS).

- **`UNION [ALL]`, `INTERSECT` and `EXCEPT` in SQL** (`zpq query --query`), of any SELECTs zpq runs alone, with DuckDB's
  precedence, parentheses, NULL, NaN and zero semantics and one ORDER BY / LIMIT / OFFSET for the whole result. Each SELECT
  runs to a scratch Parquet file and the operator is a query over those files; column types must be equal, integers of
  any width, or an integer with a DOUBLE, and anything else is refused by name (`SetOperationTypes`, `-Columns`,
  `-Nullability`, `-All`, `-ByName`, `-Order`, `-Nesting`). The result may not overwrite a file a branch reads (as for a plain
  query), each branch releases its tables before the next, and a trailing `OFFSET` may stand without a `LIMIT` or precede
  it. It was `UnsupportedStatement`. See docs/capabilities.md.

- **`CAST(x AS VARCHAR)` of a number, BOOLEAN, DECIMAL, DATE or TIMESTAMP in SQL** (also `TEXT`, `STRING`, `VARCHAR(n)`,
  `x::VARCHAR` and `TRY_CAST`), in a SELECT, an aggregate argument (`min`, `max`, `count(DISTINCT ...)`) or a GROUP BY key,
  prints the value as DuckDB 2.0 does: a DOUBLE by its shortest digits (`1e+16`, `5e-324`, `nan`, `-0.0`), a DECIMAL at its
  scale, a year before 1 as `(BC)`, a fraction cut of trailing zeros, `+00` after a UTC-adjusted time. A FLOAT column prints
  as DuckDB's own formatter does, which settles on non-shortest digits for ties such as `-521345.625`; zpq ports that
  formatter step for step. Checked against DuckDB on 300,000 generated DOUBLEs, 300,000 FLOATs and 24,000
  values of each other type. A cast of an expression computed from a FLOAT (DuckDB computes it in single precision) and of an INT96 timestamp
  is refused by name. It was `type mismatch in expression` for every non-text argument. A NaN prints with its sign
  (`-nan` for `inf - inf`, `sqrt(-1)` and the text `-nan`, as DuckDB does). `-x` of a DOUBLE now flips the sign bit as
  DuckDB's does (it gave 0.0 for 0.0, and left a NaN's sign alone). A TIMESTAMP_MS whose microseconds overflow, and a
  TIMESTAMP that is not UTC-adjusted below 290309-12-22 (BC), are conversion errors in text, as in DuckDB (a UTC-adjusted
  one prints; the infinite millisecond counts are `infinity`); `approx_count_distinct` of the infinite millisecond counts
  hashes them as the infinite microsecond timestamps instead of failing. A `TRY_CAST` inside another (`TRY_CAST(TRY_CAST(s AS INTEGER) AS DOUBLE)`) was left as an unknown function.

- **Numeric casts in SQL.** `CAST(x AS TINYINT | SMALLINT | INTEGER | BIGINT | DOUBLE | DECIMAL(p, s))` and `x::TYPE`
  over a number, in a SELECT, an aggregate argument or a GROUP BY key, match DuckDB, including its rounding (a DECIMAL
  half away from zero, a DOUBLE to an integer half to even) and its conversion error for a value that does not fit.
  `CAST(... AS FLOAT | TIMESTAMPTZ)` and a text cast to a number are still refused by name.

- **String functions in SQL.** `length`, `substring` / `substr`, `left`, `right`, `upper` / `lower`, `trim` / `ltrim` /
  `rtrim`, `replace` and `lpad` / `rpad` run over a text column or expression, in a SELECT, an aggregate or a GROUP BY
  key, and match DuckDB (characters are code points; a negative `substring` length reads backwards; `upper` and `lower`
  map one code point to one with DuckDB's table, generated by `tools/gen_case_map.py`). `concat(a, b, ...)` (NULL as
  empty text), `ifnull(a, b)`, `substring(x FROM a FOR b)` and `coalesce(double_col, 0.0)` work too. Each distinct text is computed once, and
  a dictionary-coded column once per entry. Arguments after the text must be constants.

- **`nullif` and `abs` in SQL.** `nullif(col, literal)` and `abs(x)` of an integer, DOUBLE or DECIMAL expression (in a
  SELECT, inside an aggregate or as a GROUP BY key) and `nullif(x, y)` and `abs(x)` over aggregates
  (`sum(a) / nullif(sum(b), 0)`) now run and match DuckDB, including its overflow error for the minimum of an integer
  type. A non-column or non-literal in `nullif`, and `abs` of text, are refused by name.

- **Expressions over aggregates in SQL.** `sum(a) / sum(b)`, `100 * sum(CASE ...) / sum(...)`, `round(avg(x), 2)`,
  `sum(a) + sum(b)` and their kin now run as a SELECT item, in `HAVING` (`sum(a) > avg(a) * 1000`, also a result
  against another result) and in `ORDER BY` (`ORDER BY sum(a) / count(*) DESC`), with or without GROUP BY. Each is computed
  once per group from the group's aggregates, typed as DuckDB types it (exact `+ - *` over integers and DECIMALs, `/` in
  DOUBLE, `round` half away from zero) and matches DuckDB. Integer results are checked in the SQL type DuckDB gives
  the operation (`count(*) + 9223372036854775807` and `max(int32_col) + 2147483647` overflow, as there), an AVG is
  computed from the exact sum and count in the DOUBLE DuckDB's own plan gives (grouped or filtered: its `long double`
  finalizer; otherwise the sum cast to a double, then divided), `round` keeps an infinity or NaN, and a DECIMAL `round`
  that leaves the result's precision (`round(sum(d), -1)` of 38 nines) is an overflow error. A scan strategy that cuts groups early stands aside for such
  a query. `%`, `||`, other functions and CASE inside the expression are refused by name.

- **SELECT sugar in SQL.** `SELECT DISTINCT a, b` (one group per distinct row, NULLs together), `GROUP BY ALL`, `ORDER BY ... NULLS FIRST
  | LAST` (on aggregate results and on plain rows with a `LIMIT`; a row group whose statistics cannot bound its NULLs is
  read), `ORDER BY` an expression of the GROUP BY keys, the simple `CASE c WHEN v THEN ...` over a column and literals, and
  `[NOT] ILIKE` with an ASCII pattern now run and match DuckDB. `DISTINCT` with an aggregate, `*` or a GROUP BY, and
  `DISTINCT ON`, are refused by name.

- **Typed literals and constant folding in SQL.** `DATE '1998-09-02'`, `TIMESTAMP '..'`, `CAST('..' AS date | timestamp |
  decimal)`, `'..'::DATE`, `DATE '1998-12-01' - INTERVAL '90' DAY` and constant arithmetic such as `.06 - 0.01` now fold at
  parse time into the literal a filter already takes, so row-group pruning is as before. TPC-H Q1 and Q6 in standard
  SQL (DuckDB's text and the specification's) run and match DuckDB. A typed literal against a column of another kind, an
  INTERVAL anywhere else and a fraction of a whole-number unit are refused by name, never answered. Constants keep DuckDB's
  types and ranges: an integer takes the narrowest type that holds it after its sign, an INTERVAL component its field's width,
  a TIMESTAMP its year-294247 limit, a decimal its 38 digits, and what DuckDB refuses is refused, never wrapped or aborted on.

- **Zig 0.17.1: the pins name it.** `build.zig.zon`'s minimum, `.zig-version`, the CI and release workflows, `just bootstrap` and the docs move from 0.17.0, and bootstrap now checks the tarball against ziglang.org's published sha256 before unpacking it. Any 0.17.x release from 0.17.1 on builds zpq.

- **Tests honor ZPQ_TEST_PARQUET_DIR: every place zpq's tests write Parquet scratch goes under it.**

## 0.5.2 — 2026-11-11

- **Performance against 0.5.1 and the other engines.** On the release benchmark (464 queries: ClickBench, PDS-H and
  390 synthetic aggregation cases, a fresh process per query, three repetitions, Ryzen 9 9950X), with 0.5.1, DuckDB
  2.0.0 and Polars 2.0.0 timed in the same sessions, 0.5.2's geometric mean is 0.980× 0.5.1's time hot and 0.964×
  cold. Hot, zpq 0.5.2 is faster than DuckDB 2.0.0 on 461 of the 464 queries and faster than Polars 2.0.0 on 450 of
  the 455 where Polars' answer validated, and never more than 1.5× behind either. Two queries are slower than in
  0.5.1, both accepted for this release: the study's `card10/q08_cd_k` cold, 9.7 to 10.3 ms (+6.3%), and the
  `bench100/W4_filter_all_zstd` write hot, 170.6 to 192.9 ms (+13.1%).
  **Correction (December 2026).** The DuckDB times in this comparison included about 6 to 8 ms per query for the
  Python script that started DuckDB. Without that startup time, we estimate that zpq was faster on 458 of the 464
  queries.
- **Two-key GROUP BY counts and sums are faster at the default thread count.** An exact `GROUP BY a, b` with
  `count(*)` or an integer `sum` now runs on one worker per L2 cache when more workers would push it off the dense plan,
  and the merge of the workers' tables runs in parallel. `--threads N` keeps the plan it had.
- **`LIKE` filters with a `MIN`, `MAX` or `COUNT(DISTINCT)` of the same string column read it once.** When a cheaper
  condition runs first, zpq now keeps the strings it already decoded for the rows that pass and replays them for the
  aggregate instead of reading those pages again. In the release benchmark (hot, a fresh process per query), ClickBench
  Q21 went from 574 to 320 ms and Q22 from 784 to 441 ms against 0.5.1.
- **Re-encoded files read faster than the original.** Dictionary data pages are sized by their packed index bytes
  rather than a fixed row count, and integer pages choose PLAIN or DELTA_BINARY_PACKED by compressing a sample of the
  first page both ways. For strings, the v2 writer used to send a column to a dictionary only while the dictionary
  stayed within 1 MiB, so wide columns such as ClickBench's URL and Title, whose values repeat just as often, fell to
  DELTA_BYTE_ARRAY, which the readers we measured decode slower than PLAIN. A dictionary may now hold up to a quarter
  of the values' bytes (still 1 MiB at least, never more than one dictionary page holds, and still a quarter or fewer
  distinct values), and the other strings are PLAIN unless DELTA_BYTE_ARRAY or DELTA_LENGTH_BYTE_ARRAY saves bytes
  after the codec (half for DELTA_BYTE_ARRAY, any for DELTA_LENGTH_BYTE_ARRAY), judged on the chunk's first page. In
  the release read-back benchmark (full-column reads, hot, 16 threads), DuckDB 2.0.0 reads the default v2 Snappy
  re-encode of the ClickBench `hits_0` shard 2.78× faster than the original and 1.28× faster than 0.5.1's re-encode,
  and Polars 2.1.0 1.82× and 1.18×. On TPC-H SF1 lineitem, DuckDB reads it 1.39× faster than the original; Polars
  reads it at about the original's speed (1.09× at 16 threads, 0.99× on one). Values don't change; file bytes do.
- **Writes take one pass for column statistics.** A column chunk's statistics are merged from its pages' instead of
  read from a second scan of the values: the same statistics, with less CPU per write.
- **String filters read dictionaries, not rows.** A filter on a dictionary-encoded string column (`=`, `<>`, `IN`) now
  compares each dictionary entry once and selects rows by code, whether or not the file has a page index.
- **`LIKE '%text%'` is faster.** The substring search's tail now runs in vectors too. With the replay above, ClickBench
  Q20 went from 343 to 252 ms in the release benchmark (hot).
- **zpq builds with any Zig 0.17.x patch release,** not only 0.17.0, so 0.17.1 can be adopted when it ships.
- **The Lambda fan-out coordinator makes no call before its workers start, and invokes on a kept connection.** Each
  worker now prepares the aggregate itself and answers its share with a fingerprint of its inputs' schema and a digest
  of its plan, through a new worker operation, `partial_aggregate` (docs/lambda_requests.md). The coordinator
  (`tools/serverless/fanout.py`) merges only when every worker agrees on both, and refuses the query naming the inputs
  that differ; it no longer asks for capabilities or reads any footer first. Row-group ranges can be fractions of an
  input that each worker resolves against its own footer (`[start, end, of]`), so row-group counts a caller supplies
  only balance the work: an incorrect count no longer fails the query or loses rows. The coordinator signs each invoke
  itself and reuses the connection, and it no longer asks Lambda for the log tail after the worker returns; at 128
  workers that tail, and boto3's time under the GIL, were the whole gap past the slowest worker. A warm coordinator
  Lambda also keeps its Lambda client, and so its connections, across queries, where it used to build a new one per
  query, and reuses its thread pool. Inputs given as `*` patterns keep the previous protocol, which caches the
  capability answer for a published worker version. This changes the worker binary: a 0.5.1 or older worker refuses
  the new requests, and the coordinator says so.
- **Nullable columns decode faster.** For a nullable column that isn't nested, zpq now decodes the definition levels
  straight into a validity bitmap and places the values from it (an AVX2 lookup table in the default x86_64 build,
  a NEON table lookup on aarch64, and a portable word-at-a-time kernel in `-compat` and the x86_64 Lambda), where it
  used to expand one 32-bit level per value. Pages without nulls take the same path as before, and the Arrow C
  stream export of nullable columns uses the same bitmap.
- **Smaller definition levels in written files.** zpq wrote the few values left over before a run as one-value runs;
  it now packs them, so a re-encoded nullable file's definition levels are smaller. Written bytes change; the values
  don't.
- **zpq sizes its work from the real caches on macOS.** It found no cache sizes on a Mac before (it read them only
  from Linux sysfs), so cache-sized strategies fell back to guesses. It now asks `sysctl`, taking the smallest
  per-worker share across Apple Silicon's core types, reads the cache line from the CPU on aarch64 Linux, and uses a
  per-architecture default wherever a size can't be found. Linux is unchanged.
- **`EXPLAIN` no longer calls local files "remote input" off Linux.**
- **The Mac archives run on macOS 11.0 and later.** They used to declare the build runner's macOS 15.0.
- **`REGEXP_REPLACE` and selective `HAVING` are faster.** Anchored patterns made of literals, optional literals, one
  character-class run and a final `.*$` (the URL-host shape) now compile to a linear matcher instead of the general
  regex engine; other patterns run as before. A GROUP BY with a selective `HAVING` now drops the failing groups
  before building their rows, where it used to build every group's row first. In the release benchmark, ClickBench
  Q28 went from 2.85 to 1.98 s hot and from 3.05 to 2.15 s cold against 0.5.1 (DuckDB 2.0.0: 4.72 s hot; Polars
  2.0.0: 4.32 s).
- **Grouped `COUNT(DISTINCT)` is faster.** When the group key and the distinct argument are both integers, zpq now
  folds (group, value) pairs as compact records, admitted only when each batch's values fit and checked as they
  arrive, and drops exact repeats before scattering them. A `COUNT(DISTINCT)` with `SUM`/`COUNT`/`AVG` beside it and
  a `LIMIT` now takes the same path. These folds size their workers from the CPU's cache-sharing topology. In the
  release benchmark, a skewed `GROUP BY k` with `count(DISTINCT x)` (the study's zipf11 and nullszipf `q09_grp_cd`)
  went from 302–304 to 222–230 ms hot against 0.5.1.
- **Exact DECIMAL `SUM` and `AVG` are faster.** zpq now decodes their columns a cache-sized tile at a time, reads
  dictionary codes where it can, and sums each tile in 64-bit integers when a bound computed from the values it read
  proves that can't overflow; any tile without that proof takes the full-width path as before, so answers and
  overflow errors are unchanged. Filters also run a tile at a time. With the filter change below, PDS-H Q1 on the
  60 M-row DECIMAL lineitem (SF10) went from 175 to 75 ms hot and from 198 to 110 ms cold in the release benchmark,
  and Q6 from 82 to 44 ms hot; DOUBLE columns are unchanged.
- **Top-k over long string keys is faster.** `GROUP BY k ORDER BY count(*)` (or a `SUM`/`MAX` of a column) `LIMIT n`
  over a long, mostly PLAIN string key now ranks its groups in the shared string table that full `GROUP BY` already
  uses, instead of a separate cut; dictionary-coded keys and selective filters keep their existing plans. Under a
  filter, it decodes the keys in windows sized from their width, so the surviving keys stay in cache. A single ordered
  `BIGINT` key with `SUM`/`AVG`/`MIN`/`MAX` beside the count now takes the packed top-k path. In the release
  benchmark, top-count queries over 1 M distinct URL-like keys (the study's lstr1m `q01_topc`, `q04_topc_pay`,
  `q14_topsum`) went from 796, 967 and 891 ms to 513, 658 and 684 ms hot against 0.5.1, and the ordered-key case
  (sorted10m `q04_topc_pay`) from 272 to 198 ms; ClickBench is unchanged.
- **Filtered DECIMAL sums are faster, and a corrupt page in rows the filter rejected no longer depends on the decode
  path.** Every decode path (whole row group, sliced, tiled, row subgroups) now evaluates a filter's AND conditions
  through one plan: a later condition is tested only on rows the earlier ones kept, reading dictionary codes where it
  can, and a page none of whose rows survive is never opened on any path. Dictionary codes now stream straight into
  exact DECIMAL sums, and a sliced row group keeps its scratch memory for the next one.
- **Writing selected columns of a file that isn't cached is faster.** A write that copies column chunks unchanged used
  to read an uncached input one page fault at a time on one thread. Writes now plan their reads the way queries do:
  an uncached input is read in parallel, and a cached one stays memory-mapped. The copy also builds its Bloom
  filters on worker threads. Output bytes don't change. In the release benchmark, copying three columns of a 175 MB
  file went from 82 to 29 ms uncached and from 48 to 26 ms cached, and four columns of TPC-H SF1 lineitem from 98 to
  34 ms uncached. Under a
  tight `--max-memory`, a write whose row groups would not fit its workers' share reads through the mapping, and
  one the parallel reader runs out of memory on is run again mapped, so a write's result never depends on whether
  its input was cached.
- **Re-encoding writes reuse their scratch memory.** A write that re-encodes rows (a filter, a projection that
  can't copy chunks, or a codec change) now keeps each worker's encode scratch between jobs, still charged to
  `--max-memory`, instead of mapping fresh pages for every job, so page faults drop. Output bytes don't change.
- **Re-encoding writes share the CPU between reading and encoding.** Their producers and encoders now take turns from
  one budget of independent cores, so neither side starves the other. Output bytes don't change. Turns are capped by
  the independent cores the process may run on and by its cgroup CPU quota, for an explicit `-j` too, and a `-j 1`
  re-encode stays inside `--max-memory`.
- **Uncached scans read ahead of their workers.** When a query reads a file that isn't in the page cache through
  its memory mapping, zpq now asks the kernel for each worker's next planned chunks just before they are needed,
  within a window bounded by `--max-memory` and one device queue. For a column behind a filter, it asks only for the
  pages the filter keeps. Cached files are left alone.
- **Uncached reads under a small `--max-memory` keep their speed.** The local reader now sizes its read window from
  what the memory budget has free when it starts, not from the whole budget, so a small budget no longer slows an
  uncached scan down. A query whose other work already holds most of the budget now reads
  its input when uncached instead of refusing, so it answers the same with the file cached or not.
- **Grouped `COUNT(DISTINCT)` is faster again.** Grouping on the distinct pairs now uses a partition count sized to
  each worker's share of L2, instead of one sized from the input's row count. A `COUNT(DISTINCT)` beside a count cut
  (`ORDER BY count(*) DESC LIMIT n`) now runs its distinct pass on per-group sets merged in parallel when one group the
  cut keeps holds more than a worker's share of their rows, keeps the grouped bitmap when the pass qualifies for it,
  and reads ahead the dictionaries it plans from. With the grouped `COUNT(DISTINCT)` change above, ClickBench Q08
  went from 354 to 215 ms hot and from 384 to 234 ms cold in the release benchmark, and Q09 from 440 to 370 ms cold
  (flat hot); other `COUNT(DISTINCT)` queries are unchanged.

## 0.5.1 — 2026-10-31

0.5.1 brings Arrow to libzpq: answers come back as Arrow C Data streams, with typed columns, exact DECIMALs and no
JSON in between, and a Spark DataSource V2 uses them to run Parquet scans and partial aggregates inside zpq. Files
zpq writes now default to Parquet's version 2 encodings, with `--parquet-version v1` for older readers.
`--max-memory` now counts the memory that aggregation, DISTINCT and strings actually use. Six kinds of query are
faster, the largest source files are split into small modules, and two bugs are fixed.

### What to do

- **Written Parquet files change bytes.** `zpq query -o` now writes `--parquet-version v2` by default: the DELTA
  encodings where they fit and RLE_DICTIONARY, with a version 2 footer. The values and their order are unchanged,
  and DuckDB, PyArrow and Polars read every v1 and v2 output the same way. A pipeline whose readers only understand
  version 1 files adds `--parquet-version v1` (PLAIN / PLAIN_DICTIONARY and a version 1 footer). Row groups and
  pages copied untouched from the input keep their own encodings either way.
- **`--max-memory` budgets are tighter.** A budget now covers aggregation state, DISTINCT sets and string arenas, so
  a query that fit under a small budget in 0.5.0 by not counting them may now refuse, with exit 1 and a message. Give
  it a larger budget, or leave `--max-memory` unset.

- **`make_date(x)` is a DATE wherever it leaves**, as `min`/`max(make_date(col))` already was: Arrow `date32`,
  Parquet `-o` INT32 DATE, and CSV ISO text (`2024-01-02` where it printed `19724`). JSON still prints the stored
  days.

Nothing else changes for scripts: `zpq query` prints the same rows, types and errors as 0.5.0 (every row output on
the benchmark matrix is byte-identical), and libzpq's existing functions and status codes keep their meanings.

### Highlights

- **Arrow C Data results from libzpq (experimental).** `zpq_run_arrow()` returns an answer as an
  [Arrow C stream](https://arrow.apache.org/docs/format/CStreamInterface.html) instead of JSON: the same SQL or
  structured requests, the same projection, filters, ordering, limits and aggregates, with typed columns. DECIMAL up
  to 38 digits is `decimal128` and exact; DATE, TIMESTAMP, TIME, booleans, strings and binary map to their Arrow
  types; nested types and DECIMALs wider than 38 digits are refused with an explicit error. Batches are owned by
  the caller and may outlive the stream and the context. `max_result_bytes` caps the exported buffers. It is an
  additive symbol in `LIBZPQ_1`, and neither Arrow C++ nor Arrow Java is linked into libzpq. With PyArrow
  installed, `python/zpq_arrow.py` reads the stream as a `RecordBatchReader`; the reader speaks the Arrow
  PyCapsule stream protocol, so `duckdb.register("t", reader)`, DataFusion and `pl.DataFrame(reader)` take it
  directly. A computed string (`regexp_replace`, `||`, CASE, coalesce, a text cast) is `utf8` as a GROUP BY key or
  `min`/`max` too, not only as a row. The full contract and type table are in `docs/libzpq.md`.
- **Aggregate `-o` writes a computed string as STRING.** A GROUP BY key or `min`/`max` that the query computes
  (`regexp_replace`, `||`, CASE, coalesce, a text cast) was written as unannotated bytes, which DuckDB reads as BLOB
  and PyArrow and Polars as binary; it is now STRING (UTF8), as the same expression written as a row already was. A
  key or `min`/`max` of a column keeps that column's type.
- **`CAST(s AS VARCHAR)`** (also `TEXT`, `STRING` and `VARCHAR(n)`) of a string. A cast of a number or date to text
  is refused (`type mismatch in expression`); a cast to another type is still `unknown scalar function`.
- **A Spark DataSource V2 (experimental).** `spark.read.format("zpq")`, in `integrations/spark/`, runs Parquet
  scans, filter and column pushdown, and partial `COUNT`, `SUM`, `MIN`, `MAX`, `AVG` and `GROUP BY` aggregates in
  libzpq through Java's Foreign Function & Memory API, and takes rows back as Arrow batches (`rowMode=arrow`, the
  default). Column names and paths are escaped in the SQL it builds. Its correctness suite runs 15 queries (13
  ClickBench queries, plus exact DATE and DECIMAL ones) through both `spark.read.parquet` and the zpq source and
  compares every cell. It needs Java 22 or later and Spark 4 (tested with Spark 4.2.1 and Arrow Java 19.0.0).
- **`--parquet-version v1|v2`**, v2 by default (see What to do). JSON requests to libzpq and the Lambda take
  `"parquet_version": "v1"` or `"v2"`. Writes are as fast as 0.5.0's on the benchmark machine.

### Performance

Measured against 0.5.0 on the same Zen 5 desktop as 0.5.0's benchmarks, a fresh process for every query:

- **Queries that print rows use every core.** 0.5.0 decoded, filtered and printed row output on one thread. Row
  groups now decode, filter and format in parallel and print in input order, so the bytes are the same at every `-j`.
  On ClickBench, `SELECT SearchPhrase, URL … WHERE URL LIKE '%google%'` went from 4.0 s to 0.68 s (−83%), and a
  2.1 GB `WHERE SearchPhrase <> ''` from 8.8 s to 1.3 s (−86%). It covers NDJSON, JSON, CSV, libzpq JSON and Arrow
  results. Without `--max-memory` each worker keeps its decode buffers, so peak memory on that LIKE query roughly
  doubles (2.9 to 5.9 GiB, including the mapped file); with a budget, the workers share half of it.
- **ClickBench q9** (the top 10 regions by count, each with `COUNT(DISTINCT UserID)`) ranks the regions by count
  first, then counts distinct users for the 10 winners only: 18.6% faster cold, 27.5% faster hot.
- **High-cardinality integer `GROUP BY … SUM` top-k** pre-aggregates each worker's rows into radix partitions before
  the merge: 32–40% faster on the study's zipf11 and nullszipf q14.
- **ClickBench q39 and its neighbours** split large row groups into subgroups that several workers read ahead in
  parallel: q39 is 48% faster cold and 62% faster hot, and q36 and q37 gained 43–52% in a smaller run. Small or
  highly filtered work stays in one piece, so q38 is unchanged.
- **Grouped integer `COUNT(DISTINCT)`** uses exact, bounded bitmaps when the groups and values are known from the
  input's dictionaries: 6.5–7.3× faster on the study's grouped DISTINCT cells (card10 and card1k q09).
- **Scalar `COUNT(DISTINCT)` over strings** works on dictionary codes and compares only the distinct strings:
  ClickBench q5 (`COUNT(DISTINCT SearchPhrase)`) is 17–20% faster.
- **Top-k by `COUNT` over sorted integer keys** streams each worker's runs instead of building a full group table:
  2.3–2.5× faster on the study's sorted10m q01.

Across all 464 benchmark queries, hot-fresh, 0.5.1 is 1.6% faster than 0.5.0 by geometric mean (measured on the
release candidate; the 48 queries its last fixes could touch were re-timed on the release build). Against the other
engines, hot-fresh, zpq is faster than DuckDB 2.0.0 on 446 of the 464 queries and faster than Polars 2.1.0 on 456
of the 461 it answered correctly (its answers to 3 were incorrect), and it is never more than 1.5× behind the faster
of the two. Every answer is unchanged: the same rows in the same
order at every `-j` and memory budget.

### Memory: `--max-memory`

`--max-memory` now charges aggregation state, DISTINCT sets (including the capacity of their string arenas) and
string storage against the budget, where 0.5.0 left them out. In the accounting work's test, a query with a 256 MiB
budget that peaked at 574 MiB now peaks at about 284 MiB, or refuses cleanly. It is still a working budget, not a
hard cap: the binary, thread stacks and mapped input pages sit outside it, so for a hard ceiling run zpq under a
cgroup `memory.max` or `ulimit -v`. Honouring a budget costs time: queries with an explicit budget are 5.7–8% slower
on the benchmark cells, and queries without `--max-memory` are as fast as before or faster.

### Fixed

- **A grouped `COUNT(DISTINCT)` could answer one row for many groups.** For a structured request (libzpq, the
  Lambda or the fan-out coordinator), the planner decided "is this grouped, is it filtered" from SQL text, which
  structured requests do not have. One case built a
  single-row answer for a query with 40,000 groups. The planner now reads these from the bound query plan. SQL
  through the CLI was not affected.
- When an allocation was refused while zpq built an answer's typed columns (by `--max-memory` or by the system),
  the clean-up after the refusal could free memory the column did not own. Each column is now valid before it is
  published, so the query refuses cleanly.

### Tests and release tooling

- Flaky tests fixed: the benchmark tool's deadline test (now 20 of 20 under load, from 3 failures in 15), the
  multipart-upload tests' race with the fake server's clock (50 of 50 under load), and the allocation-failure
  sweep's four-worker determinism check (20 consecutive green sweeps).
- An opt-in allocation-failure sweep (`ZPQ_OOM_SWEEP=1`) runs representative library queries with an allocator that
  fails on a schedule, and checks every refusal's clean-up and every answer against stable results.
- The release workflow resolves its checkers from the invocation directory and names a failed spawn, gives macOS
  runs GNU `timeout`, exercises the Intel macOS archive on a native runner, has a configurable build timeout, and
  can rehearse a release without publishing it.
- The two failures in 0.5.0's release matrix are fixed: the `units-core` fixture crash on one Linux test machine,
  and the OS-contract checks on Python 3.14.

### Internal

- The four largest source files are split into directories of small modules: `src/core/scan/` (from 26,800 lines),
  `src/engine/` (13,900), `src/core/consumer/` (11,800) and `src/core/expr/aggregate/` (8,300); each old file is now
  a root of 85–240 lines. No behaviour changes.

### Known

Three small queries are slower than in 0.5.0, each by under 3 ms (fastest of five runs each); they are kept for
0.5.2:

- the study's sorted100k q03, cold: about +10% (21.8 → 24.1 ms);
- the study's clust100k q05, hot: about +9% (6.8 → 7.5 ms);
- PDS-H SF1 (publisher) q1, hot: about +6% (26.7 → 28.4 ms).

## 0.5.0 — 2026-10-28

**Read "What to do" first if you script zpq or rely on its answers.** 0.5.0 changes what `zpq query` prints, fixes
answers that 0.4.1 got incorrect without an error, and turns `--max-memory` into a real ceiling. It adds a C library
(libzpq) with a Python binding, `zpq inspect`, a much larger SQL surface, Bloom filters, profiling, and Homebrew,
shell-completion and man-page packaging.

Parquet answers to an aggregate or GROUP BY are written like any other zpq output: row groups of 131,072 rows and
pages of 20,000 rows. A large answer file therefore has different bytes than in earlier releases, with the same
values in the same order, and its bytes still never depend on `-j` or the memory budget.

Top-count and top-sum GROUP BY queries over string and integer keys run on new, faster exact paths, with or without
`--unordered`. Their answers do not change: NULL groups, full key bytes and first-appearance ties are kept, and the
output is the same at every `-j`, memory budget and cache size.

### What to do

1. **Scripts that parse `zpq query` output must change.** Every query now prints its answer as NDJSON rows on stdout,
   and nothing else. The `{"ok":true,...,"agg":...}` summary that 0.4.1 printed is gone from stdout; take the rows
   instead, or add `--summary=json` to get a typed summary line on **stderr**. `docs/output-format.md` (shipped in
   the release archive) is the contract for the shapes and for how each type prints.
2. **BREAKING: `avg(x)` is now a plain number, in every format.** 0.4.1 answered it as a `{"sum":..,"count":..}`
   object in JSON (a DECIMAL one with an `"avg"` field too) and as `<name>__sum` / `<name>__count` columns in CSV and
   Parquet; the Lambda, libzpq and Python answers carried the same object. It is now one value, NULL over no values:
   - a DOUBLE for integer and floating `x`, the sum divided once by the count;
   - for DECIMAL(p, s), DECIMAL(q, s + q - p) with q = min(38, p + 4): the exact mean rounded half away from zero,
     with up to four more fractional digits and never fewer integer digits (DECIMAL(15,2) gives DECIMAL(19,6),
     DECIMAL(36,35) gives DECIMAL(38,37), and p = 38 keeps the input type, as Trino does). It never overflows.

   If you merge averages across files or Lambda fan-out, ask for **`avg_state(x)`** instead: it answers exactly what
   `avg(x)` answered in 0.4.1 (minus the DECIMAL `"avg"` field), and `sum(<name>__sum) / sum(<name>__count)` over its
   per-file results is the exact overall average. A query that keeps `avg(x)` and parses `__sum` / `__count` or the
   object breaks.
3. **If you read zpq's CSV, check dates and empty strings.** `--format csv` works as in 0.4.1, but DATE, TIME and
   TIMESTAMP now print as ISO text (0.4.1 printed integers), and an empty string prints as `""` so it differs from
   NULL (0.4.1 printed both as an empty field). Aggregate and GROUP BY answers can now be CSV too.
4. **Re-run the queries listed under "Answers that changed"** if you relied on their 0.4.1 results: DECIMAL sums and
   filters, UUID filters, `NOT IN` lists containing `NULL`, `LIKE NULL` and `LIKE` with `_`, `coalesce`, integer
   arithmetic near the 64-bit limit, INT96 timestamps, float filters and min/max over columns that hold NaN, BOOLEAN
   GROUP BY keys, and any Parquet
   file 0.4.1 **rewrote** from a fixed-width binary (UUID), FLOAT16 or BYTE_ARRAY DECIMAL column, or from inputs with
   different DECIMAL scales.
5. **Check `--max-memory` values you pass.** It used to bound GROUP BY entries only; it now bounds everything an
   aggregate or a write holds. A query that answered at a given value can now refuse instead, with
   `the query needs more memory than --max-memory allows` (exit 1). Raise the value, or leave it unset.
6. **Expect GROUP BY rows in a different order.** Groups now come in the order they first appear in the input, at
   every `-j`; 0.4.1 sorted them by their serialized key bytes. Add `ORDER BY` if you need an order.
7. **Invalid queries exit 2, not 1.** Read, decode and write failures stay 1; a closed stdout pipe is 141. An
   aggregate or a GROUP BY key over a list's elements (a repeated leaf) is now refused while planning, exit 2, with a
   sentence naming the column (`aggregate argument column `l.list.element` is repeated`), as a filter on one already
   was.
8. **BREAKING for summary readers: `rows_kept` is gone.** It meant rows in the row groups read for an aggregate, but
   rows written for a write, so a filtered aggregate reported every row of the row groups it read as kept. The
   `--summary=json` line, and the Lambda's and libzpq's responses, now carry `rows_in` (every input row),
   `rows_scanned` (rows in the row groups read) and `rows_matched` (rows the filter kept: what an aggregate folds, a
   write writes, a row output prints before ORDER BY and LIMIT), beside `rows` (rows in the answer). The Lambda write
   response's `rows_kept` is `rows_matched`. A row output's `rows_in` now counts every input row, not just the row
   groups reached before a LIMIT.
9. **BREAKING for summary readers: `phase` is now `wall_ms` and `worker_ms`.** `wall_ms` holds wall-clock phases
   (`open`, `parse`, `scan`, `footer`; a Lambda write adds `mp_await`, `mp_complete`), which run one after another.
   `worker_ms` holds each scan step summed over every worker (`decode`, `filter`, `fold` for aggregates, `encode` for
   writes, `sink`), so with N workers one can reach N times `wall_ms.scan`. `wall_ms.scan` is now measured for
   writes and row output too. The field names lost their `_ms` suffix inside the objects. `docs/output-format.md` defines every field.
10. **Expect a different layout in files zpq re-encodes** (any filter, `--select` or computed column). Output row
    groups no longer follow the input's: they hold up to 131,072 rows or 64 MiB of uncompressed values
    (`--row-group-size`, `--row-group-bytes`), so a selective filter over many small row groups writes a few large
    ones. Chunks are split into data pages of at most 1 MiB or 20,000 rows, with a page index. The bytes written depend
    only on the input and the options, never on `-j` or the machine's memory; an explicit `--max-memory` caps row
    groups at a sixteenth of it. Plain copies keep their input's row groups.
11. **On an older x86-64 CPU, take the `-compat` archive.** The default Linux x86_64 archive (and the `.deb`, `.rpm`
    and Homebrew packages built from it) targets x86-64-v3, which needs AVX2. On a CPU without one of its features it
    prints `zpq: this CPU lacks <feature>, which this x86-64-v3 build needs; use the x86_64-linux-musl-compat
    archive, which runs on any x86-64` and exits 3 before doing any work.

### Highlights

- **Answers on stdout, ready for Unix tools.** NDJSON rows by default for every query kind, `--format json` for an
  array, CSV, Parquet to a file or to stdout. Local outputs are published atomically.
- **Exact by default.** DECIMAL computes in scaled 128-bit integers, integer arithmetic fails instead of wrapping, and
  every aggregate (float sums included) gives the same bits at every `-j` and on every run. Floats compare in one
  total order on every path, filters and pruning included, so NaN rows are never dropped. From Python, DECIMAL values
  arrive as `decimal.Decimal`.
- **A memory ceiling that holds.** `--max-memory` is one budget per query that tables, decoding, read-ahead, Top-N, the
  merge, the answer and write buffers all draw from; a query that does not fit is retried on narrower paths and
  otherwise refused, never killed.
- **Faster GROUP BY**, from compact group state, cached group lookups, private partition runs for high-cardinality
  keys, one shared table for long string keys, and parallel finishes.
- **Filters that decode less**: an AND runs its cheapest conditions first, and a later condition's column is decoded
  only where the earlier ones kept rows.
- **libzpq**: the engine as a C library with a Python binding (`python/zpq.py`) and an HTTP service. SQL through it is
  EXPERIMENTAL.
- **All 43 ClickBench queries run**, with `make_date`, `epoch_ms`, `date_trunc`, `date_part`/`EXTRACT` and
  `regexp_replace`.
- **SQL**: `ORDER BY`, `LIMIT`/`OFFSET`, `HAVING`, `count(DISTINCT ...)`, `CASE`, `strlen`, GROUP BY by expression,
  position or alias, BOOLEAN columns as predicates, and parenthesized filters with `NOT`.
- **`zpq inspect`** reports footer metadata without decoding data pages.
- **Lossless JSON** for binary, UUID, INTERVAL, BSON and GEOMETRY values, and typed BOOLEAN answers.
- **Bloom filters** read, written and used to prune `=` and `IN`.
- **Profiling** with `--profile` (a Perfetto trace) and `--profile-summary`.

### Platforms

- CLI release builds: Linux x86_64 and arm64 (static musl), macOS arm64 and x86_64 (macOS 15 or later).
- Linux x86_64 builds target x86-64-v3 (AVX2); the -compat archive runs on any x86-64. On a CPU without a v3
  feature the default build names it and the compat archive, and exits 3, instead of dying with SIGILL.
- Lambda: `zpq-lambda` for `provided.al2023`, arm64 and x86_64. The Lambda build has no SQL; a SQL request answers
  `SqlNotCompiledIn`.
- libzpq: Linux x86_64 and arm64 (glibc 2.28 or later, or musl) and macOS arm64 and x86_64; the macOS libraries are
  cross-built and not run. Windows is not built.
- snappy's NEON paths are enabled on arm64.
- Release binaries are stripped, which makes them much smaller, and they carry no paths from the machine that built
  them. A build is reproducible: the same commit and flags give the same bytes, whatever directory they were built
  in. The Lambda zip is written the same way every time.
  - The x86_64 Linux CLI is 8.1 MB.
  - The Lambda bootstraps are 6.0 MB (arm64) and 7.3 MB (x86_64), against 44.8 and 47.2 MB unstripped.
  - Local builds keep their symbols unless built with `-Dstrip=true`.
- macOS: the macOS build carries no Linux-only system calls, and its fetch workers wait through libSystem.
- Building from source requires Zig 0.17.0 exactly.

### Known limits

- **`--max-memory` can be exceeded in high-cardinality GROUP BY and `count(DISTINCT)`.** Hash-table growth and buffer
  replacement there can go past the budget by up to about 2x near the limit. The answer stays exact, or the query
  refuses cleanly. For a hard ceiling, run zpq under a cgroup `memory.max` or `ulimit -v`. A fix is planned for 0.5.1.
- **Near a `--max-memory` limit with several workers, the same query can answer or refuse.** Whether it answers or
  refuses with `ExceededMemoryBudget` can depend on how row groups land on workers. It is never an incorrect answer.
- **SQL shapes still refused:**
  - `coalesce` over BOOLEAN columns (`type mismatch in expression`, exit 1, after a CSV header);
  - `TRUE`/`FALSE` literals inside expressions, and comparisons as values (`SELECT x > 5`);
  - a quoted alias used as a GROUP BY key;
  - a fractional literal against an integer column (`x > 1.5`).
- A DOUBLE that holds an integral value prints without a fraction (`1`), so a JSON reader may take it as an integer.
- JSON prints DATE, TIME and TIMESTAMP (INT96 included) as their stored integers (days, or the column's unit since
  midnight or the epoch; INT96 as nanoseconds), where CSV prints ISO text.
- **`--max-memory` does not yet cover** the following:
  - grouped string `min`/`max` winners inside group tables;
  - the candidate and count structures of top-N GROUP BY plans;
  - the S3 fetch window, which has its own share of the budget;
  - the plain row-printing path;
  - the row-to-column copy of an ordered GROUP BY answer written to Parquet;
  - the recompressing byte copy.

  Fixed-width group tables are charged a little below what they hold at their peak, so a few large GROUP BYs answer
  slightly over the budget. libzpq leaves its host's C heap settings alone, so freed blocks can stay resident in a
  libzpq host.
- A high-cardinality GROUP BY just inside a cgroup's default budget can take many times longer than with headroom.
  It retries narrower paths before the one that fits.
- A filtered or limited Parquet write refuses nested leaves and INT96 (`INT96 re-encoding is not supported yet`); a
  plain copy keeps both.

### Performance

**How these were measured.** zpq 0.5.0 (build 8323391; on Linux x86_64 the shipped x86-64-v3 musl
binary) against DuckDB 2.0 and Polars 2.0. Every query starts a fresh process of each engine, in two lanes: cold, as a
user meets a file the first time (before each of 3 repetitions the input's pages are evicted from the page cache and
the eviction is verified), and hot-fresh (the input already in the page cache, in a new process). A case's time is the
median of its repetitions whose answer matched pinned truth and whose environment check passed. Times include process
start. An engine's error counts as a loss for that engine. Every cell is on the site's scorecard.

| | |
|---|---|
| Judging machine | AMD Ryzen 9 9950X (16 cores, 32 threads), dual-channel DDR5 |
| Also run on | an Intel Core i7-13700HX and an Intel Core i5-11500B, on subsets of the queries (indicative) |
| Engines | zpq 0.5.0 (build 83233913f190), DuckDB v2.0.0 (Cyanoptera) d54cbbe3df, Polars 2.0.0 |
| Cells | 464 per lane: ClickBench 43, synthetic 390, local reads 14, writes 8, votes 1, PDS-H 8 |

**On the judging machine:**

| Lane | Faster than DuckDB 2.0 | Faster than Polars 2.0 | Behind the faster rival | Behind by more than 1.2× | Geometric mean vs the faster rival |
|---|---|---|---|---|---|
| Cold | 94.4% | 98.9% | 5.6% | 0.9% | 0.564× |
| Hot-fresh | 95.0% | 98.5% | 5.4% | 1.3% | 0.484× |

- **ClickBench, 100M rows (one 14.8 GB file).**
  - zpq runs all 43 queries, with date literals compared with hits' unannotated integer day column,
    `extract`/`date_part`, `date_trunc`, `make_date`, `epoch_ms` and `regexp_replace`.
  - Cold, zpq is faster than both rivals on 35 of 43, at a geometric mean of 0.598× the faster rival's time.
- **26 synthetic datasets × 15 query shapes, 390 cases.** Cold, zpq is faster than both rivals on 374 of 390, at a
  geometric mean of 0.567×; 0 are more than 1.5× behind, the worst 1.41×.
- **Local reads** (TPC-H SF1 lineitem in snappy and zstd, and a 2.1M-row synthetic table): faster on 14 of 14,
  at a geometric mean of 0.342×.
- **Writes** (outputs to tmpfs for every engine): faster on 8 of 8, at a geometric mean of 0.527×.
- **DuckDB's votes test** (228M rows, local file): 94 ms, against 130 ms for the faster rival.
- **PDS-H Q1 and Q6** (SF1 to SF30): faster on 6 of 8, at a geometric mean of 0.771×.
- **Other machines** (cold, faster than DuckDB 2.0 / Polars 2.0): on an Intel Core i7-13700HX (457 of the 464
  queries), 423 of 457 / 448 of 455; on an Intel Core i5-11500B (150 of the 464 queries), 130 of 150 / 136 of 144.

Every query, and the machines above, are on the site's Numbers page (https://zpq.chicagobuss.dev/numbers.html); the
known limits are under "Known limits" above.

**Against zpq 0.4.1: writes and peak memory.** An earlier 0.5.0 build (from before the memory work) against the
released 0.4.1, on the same machine in the same session.
Each run was a fresh process, median of 3, with zstd level 3 output.
- Across eight rewrite jobs, 0.5.0 takes 0.33× 0.4.1's time (geometric mean). The range is 0.89× for a full zstd
  rewrite of the 2.1M-row table to 0.13× for a gzip-to-zstd rewrite of NYC taxi.
- Output sizes differ by at most 1.1%.
- At the default budget, peak memory is higher on 6 of the 8 jobs, because 0.5.0 encodes several row groups at once
  in its window (for example 176 → 571 MiB for that full rewrite). It is lower on 2 (1631 → 1155 MiB and
  1054 → 728 MiB).

**AWS Lambda, cold starts.**

How these were measured:
- **Builds:** zpq's final stripped Lambda builds against native builds of the other engines, in the same session on
  the same architecture.
- **Setup:** us-west-2, 3008 MB, default network quota.
- **Engines:** DataFusion 55.2.0 (Rust; 32 partitions, page index and pushdown off), Polars 2.0.0 (native) and DuckDB
  1.5.6 (native container image; 16 threads, file cache on).
- **Scenarios:** the same 11 as earlier runs, with answers checked against reference results. Six read a 174.8 MB
  synthetic file, four read TPC-H SF1 lineitem (207.1 MB), and one filters the Overture places file and writes the
  result to S3. The Overture outputs were read back with PyArrow and DuckDB.
- **Metric:** each cell is 5 forced cold starts (the function's configuration is changed before each round). The
  figure compared is the median Init + median Duration per call.

Results:
- **arm64 (Graviton):** zpq is faster than DataFusion in 11 of 11 scenarios, Polars in 10 of 11 and DuckDB in 11 of
  11. The loss is the full scan of the 174.8 MB file (B1): 777 ms against Polars' 729 ms.
- **x86_64:** zpq is faster than all three in 11 of 11 scenarios.
- **Init:** median 30.8 ms on arm64 and 40.3 ms on x86_64, which includes the S3 pre-connect. DataFusion's Init is
  149.8 ms, Polars' 74.5 ms and DuckDB's 218.7 ms on arm64.
- **B1, the trade-off:** zpq holds a bounded window there: on arm64 777 ms at a 114 MB peak, on x86_64 771 ms at
  129 MB.

On an earlier 0.5.0 build, Bloom-filter point lookups on Lambda were 2.2–4.6× faster than zpq 0.4.0.

What changed underneath:

- Aggregates run over dictionary codes where they can; `IN` lists bind once to a set suited to their values; filters
  compare 64 rows at a time.
- A rule-based planner picks among grouping strategies from footer and dictionary facts only, and `--explain` shows
  the facts, the candidates and the rule that decided. The strategies are plain tables, shared partitions, exact count
  cuts for `ORDER BY count(*) DESC LIMIT n`, and a dense fold over a dictionary domain. Every strategy is exact.
- GROUP BY removes integer expression keys fixed by retained bare keys when schema ranges prove every operation
  fault-free, reconstructing their outputs per group. NULLs, output types and float reduction order are preserved;
  potentially faulting expressions keep per-row evaluation.
- GROUP BY state is stored at the width each reduction needs, and group lookups cache their hashes. A count over
  long, near-unique composite keys can move each worker's groups to private partition runs, funded from the query's
  memory budget, instead of one shared table.
- Long string GROUP BY keys and scalar `count(DISTINCT)` share one query-wide string table: each key is hashed once
  and stored once.
- A top-N GROUP BY with a payload column appends groups to their owners in batches, and stores a group seen only once
  in a compact 24-byte record.
- A filtered GROUP BY that ranks by count and also sums or averages integer columns (ClickBench Q30) stays on the
  packed per-group records the count-only query uses, instead of falling back to a general group table. Keys without a
  complete dictionary, and several SUM or AVG columns at once, are now admitted.
- A top-level AND runs its conditions cheapest first (null and length tests and fixed-width compares, then string
  compares and `IN` lists, then anchored `LIKE`, then `LIKE '%x%'`); `--explain` lists them in the order they run. A
  later condition's column is decoded only at the rows the earlier ones kept, so a page none of them keeps is never
  decompressed.
- A filtered GROUP BY reads a dictionary-encoded key as codes whenever the grouping works on codes, or when, after the
  filter, codes for every row cost no more than the surviving rows' values would; otherwise it decodes only the
  survivors.
- A top-k by count over a composite key with a short string (ClickBench Q18's UserID, minute and SearchPhrase) counts
  its candidate groups exactly during the first pass instead of in a second full pass, and decides whether it still
  needs that count from every worker's merged counts. The answer is unchanged.
- An exact full GROUP BY over skewed integer keys sums into a per-worker exact partial table sized from the cache,
  maps its large merge arrays fresh with huge pages instead of clearing them on one thread, and folds the largest
  partitions first. The answer is unchanged.
- `ORDER BY ... LIMIT n` over plain rows ranks by its keys in parallel and reads only the winners' rows, skipping row
  groups that cannot win.
- Local reads on Linux read only the column chunks a query needs. When most of those ranges are already in the page
  cache, zpq maps the file. When they are cold and the largest row group fits the reader, it reads them with
  `O_DIRECT` io_uring, which leaves the page cache alone; if the file system refuses `O_DIRECT`, that file is read
  through the page cache instead. Otherwise it reads through the page cache with io_uring or `pread`. `--explain`
  names the choice, and `--profile-summary` reports what each file used.
- GZIP pages inflate with libdeflate; LZ4_RAW pages are written with liblz4; zstd's literal Huffman coding uses
  AVX-512 where the CPU has it, writing the same bytes.
- Writes filter first, then decode and encode one column at a time. They re-encode dictionary columns from their codes
  and recompress pages in parallel.

### Answers that changed: incorrect in 0.4.1, fixed in 0.5.0

Each of these returned an incorrect answer in 0.4.1 with exit 0 and no error. Where the "run" note says so, the 0.4.1
answer below was reproduced with the 0.4.1 binary.

| What was incorrect in 0.4.1 | Queries affected | What to do |
|---|---|---|
| DECIMAL `sum`/`avg`/`min`/`max` and DECIMAL arithmetic were computed in 64-bit floating point, so large sums could be off in the last digits (a TPC-H Q1 sum was a cent off at SF30). | Aggregates or `--select` arithmetic over DECIMAL columns | Re-run them. Results now print every digit of the scale (`3.00`, where 0.4.1 printed `3`). |
| A DECIMAL filter compared through a double, so values past about 15 significant digits matched their neighbours: `d = 9007199254740993` also matched `...992`. | Filters on DECIMAL columns with more than 15 digits | Re-run them. |
| A UUID literal never matched a UUID column: `u = '00010203-...'` returned no rows. | Filters on UUID columns | Re-run them. |
| `s NOT IN ('a', NULL)` in `--filter` compared with the text `'NULL'` and kept rows that SQL keeps none of. | `--filter` with `NULL` in an `IN` / `NOT IN` list (0.4.1's SQL refused it) | Re-run them. |
| `s LIKE NULL` in `--filter` matched rows holding the text `'NULL'`, and `s NOT LIKE NULL` every other non-NULL row; both now keep no row, as in SQL. | `--filter` with `LIKE NULL` | Re-run them. |
| A `--filter` string comparison whose right side was a column (`s = t`) compared with the text `t`. It is now refused (exit 2). | `--filter` comparing two columns | Compare columns in SQL `--select`/`CASE`, or filter on literals. |
| `LIKE` `_` matched one byte, not one character, so `'_'` missed `'é'`; and `%` facing a literal `%` in the value stopped matching (`'a%b' LIKE 'a%_b'` was false). | `LIKE` patterns with `_` over non-ASCII text, or over values containing `%` | Re-run them. |
| `coalesce(a, b)` gave 0 (or `""`) where both were NULL, so `count`, `min`, `avg` and GROUP BY saw a phantom value; and a UINT32 of 2^31 or more came out negative. | `coalesce` over nullable columns or UINT32 columns | Re-run them. |
| Integer `+ - * /` wrapped silently on overflow: `sum(a * 4)` with `a = 2^62` answered 4. It now fails with `integer overflow in *` (exit 1). | Integer arithmetic near the 64-bit limit | Cast to DECIMAL, or check the inputs' range. |
| Float `min`/`max` over a column of only NaN answered `Infinity`/`-Infinity`. | Float min/max | See also the NaN ordering change under "Behaviour changes". |
| `--trust-stats` float `min`/`max` of a chunk holding zero took its sign from the statistics: `min` of `[0.0, 5.0]` answered `-0`. | `--trust-stats` with float columns | Re-run them. |
| Float filters dropped NaN rows. `x > 5` and `x >= 5` left NaN out, though ORDER BY and `max` already put NaN above every number. `NOT (x < 5)` was rewritten to `x >= 5`, and so dropped NaN rows under either reading. `x = nan` matched nothing, and `IN (nan, ...)` ignored its NaN member. On files with no NaN counts, `x >= c` also skipped row groups whose max was below `c`, along with the NaN rows they held. | Filters and SQL `WHERE`/`FILTER`/`CASE WHEN` on float columns that hold NaN | Re-run them; see "Floats in filters" below. |
| A FLOAT literal past the 32-bit float range rounded to infinity: `f > 3.5e38` missed a stored `+inf`, and `f = 3.5e38` matched it. | Filters on FLOAT (32-bit) columns with very large literals | Re-run them. |
| A BOOLEAN GROUP BY key, and `min`/`max` of a BOOLEAN, printed `0`/`1` where rows print `false`/`true`. | GROUP BY or min/max over BOOLEAN columns, read as JSON | Compare with `true`/`false`. Parquet output was already BOOLEAN. |
| INT96 timestamps outside 1677-2262 wrapped into another instant: the 9999-12-31 sentinel read as a negative number. They now print the exact count of nanoseconds since the epoch. | INT96 columns with far-past or far-future values | Re-run them. |
| A legacy REPEATED field without a LIST or MAP annotation printed one row per stored value. Row output and filters now refuse it, naming the column (exit 2). | Row output from files with legacy repeated fields | Copies (`-o` without a filter) still keep them. |
| Binary values that are not UTF-8 printed with U+FFFD for each such byte, so distinct values printed alike (two different GROUP BY keys looked the same); UUIDs printed their raw bytes. See "JSON output". | Rows, GROUP BY keys and min/max of binary and UUID columns | Read the new forms. |
| Two inputs whose DECIMAL scales differed were read as one schema: rows and copies took the second file at the first file's scale (`1.00` became `0.0100`). Such inputs are now refused as a schema mismatch. | Multi-file row output and copies over files with different DECIMAL scales | Rewrite those copies; query such files separately. |
| A DECIMAL carrying only the logical annotation printed in rows without its scale (`1.25` as `125`). | Row output of such columns | Re-run them. |
| `count(col)` answered from statistics trusted a negative `null_count` in a corrupt footer and counted more rows than exist. | `count(col)` over files with corrupt statistics | None; such a count now decodes the column. |
| Statistics that contradict themselves were acted on. A row group whose min is above its max was skipped (`k = 130` found no row); a null count of every row beside min/max, or of none on a chunk with no min/max, answered `IS NULL`/`IS NOT NULL` from the footer; and aggregates skipped or misread pages of a page index with a page's min above its max or its page locations out of order. | Filters over files with corrupt statistics or page indexes | None; such statistics are now ignored and the data decoded. `--trust-stats` takes null counts the bounds fail to back at their word, never impossible claims. |
| **Rewritten files:** a fixed-width binary column (UUID, `fixed_size_binary`) re-encoded with a dictionary got a 4-byte length before each entry, so other readers returned incorrect values with no error. | Files 0.4.1 wrote with a filter, `--select` or `--codec` from inputs with such columns | **Rewrite those files with 0.5.0** from their sources. |
| **Rewritten files:** a BYTE_ARRAY DECIMAL column was re-encoded as DOUBLE, losing exactness and changing the schema. It is now written as a DECIMAL (FIXED_LEN_BYTE_ARRAY). | Files 0.4.1 rewrote from BYTE_ARRAY DECIMAL inputs | Rewrite them with 0.5.0. |
| **Rewritten files:** when the first input of a multi-file filtered write had no row groups, a LIST column was re-encoded without its repetition levels, and a FLOAT16 column was copied under a DOUBLE footer, both with exit 0. Other readers cannot read those files. | Multi-file writes whose first file is empty | Rewrite those files. |
| **Rewritten files:** float statistics wrote NaN as min and max when a chunk's first value was NaN, so readers could never prune the chunk; `total_byte_size` held the compressed size. | Files 0.4.1 wrote from float columns with NaN | Answers were not affected; rewrite to restore pruning. |
| **Rewritten files:** GEOMETRY, GEOGRAPHY and other annotations 0.4.1 did not interpret were written as a Null logical type, even in a plain copy. They are now kept. | Copies of geospatial or other annotated files | Rewrite them with 0.5.0. |
| **Encrypted Parquet** with a plaintext footer was copied with exit 0 into a file no key could decrypt. Every path now refuses encrypted input, naming the file (exit 1). | Copies of encrypted files | zpq does not decrypt. |
| A corrupted GZIP page whose deflate stream still decoded to the right length was accepted: the gzip member's CRC-32 and length were never checked. | GZIP-compressed inputs | None; a corrupted page is now an error. |

Fixed during the 0.5.0 cycle and never released, so not listed: `c IS NOT NULL AND (c = 2 OR b = 1)` dropping rows
(0.4.1 refused that shape), several grouped-aggregate paths over dictionary codes that are new in 0.5.0, a UINT64
min/max lost to a compiler miscompile in optimized builds, aliased columns re-typed on write (0.4.1 refused those
writes), and a float `sum` over no rows answering 0 instead of NULL on the dictionary-code path.

### Behaviour changes

**Contracts**
- Statistics from writer versions with known statistics bugs (parquet-cpp and parquet-mr releases, including pre-1.8
  parquet-mr binary statistics and CDH backports) are not used for pruning or metadata answers, even under
  `--trust-stats`. A copy or recompression strips those statistics from the footer, page index and page headers. See
  [writer statistics](docs/writer-statistics.md).
- A query validates the data its answer depends on. Corruption in columns it does not read, or in pages a filter
  proves it does not need, may go unreported; which pages are skipped depends only on the input and the query, never
  on `-j` or the memory budget, and skipped pages' headers are still checked. Statistics are checked for consistency,
  not against the values: consistent but false bounds can change the default answer, and `--scan-all` ignores them.
- A decode failure is reported the same way at every `-j` and memory budget: the first failure in input, row-group,
  row and column order. Checking for that costs nothing on valid input, and the extra decoding it needs is charged to
  the query's memory budget; if the budget cannot cover it, the earliest failure confirmed is reported.

**Errors**
- A page or column chunk that fails to decode names where, on every query kind and at every `-j`:
  `cannot decode input file data/b.parquet` / `row group 0, column `z`, page 1:` / `the page's encoded data is
  invalid (UnexpectedPage)`. The error's name stays last and is still the
  `code` of `--summary=json`'s error line. Pages count from 0 in the column chunk, a dictionary page included.

**Output**
- Every query prints only its answer: NDJSON rows on stdout, one object per line, scalar aggregates as one row.
  - The summary is opt-in with `--summary=json`, on stderr. That flag also types errors (`{"type":"error",...}`) and
    JSON profiles. Row output and writes report `row_groups_pruned` there too, as aggregates do.
  - `jsonl` remains an alias of `ndjson`.
  - `--format json` prints an array.
  - `--format parquet` writes Parquet to stdout and refuses a terminal.
- `--format csv` is RFC 4180 with a header row, now for aggregate and GROUP BY answers too (0.4.1 refused `--format`
  with `--aggregate`).
  - NULL is an empty unquoted field and the empty string is `""`.
  - BOOLEAN prints `true`/`false`, and DECIMAL every digit of its scale.
  - DATE, TIME and TIMESTAMP (INT96 included) print as ISO text with the column's own fractional digits, plus `Z`
    when adjusted to UTC.
  - Bytes follow the JSON rules, and an object (non-UTF-8 bytes, INTERVAL) is its JSON text in a quoted field.
  - An average is `<name>__sum` and `<name>__count`.
- A query with no `-o` and no aggregate prints rows; 0.4.1 required `--output`.
- A named `-o FILE` writes Parquet whatever its extension and leaves stdout empty; `-o -` writes stdout (NDJSON by
  default).
  - Local outputs go to a sibling temporary file that is renamed into place, so a failure leaves the old file.
  - An output that is also an input (hard links included) is refused.
  - Overwrites keep the file's mode, and a symlink at the destination is replaced itself.
- `--limit` and SQL `LIMIT` cap the final rows for every format and destination; giving both is an error. `LIMIT 0`
  checks the query and schema without decoding pages. A CSV header row does not count.
- An output column is named by its alias's text: `AS "n m"` names it `n m` and `AS "a""b"` names it `a"b`, with
  surrounding spaces kept.
- Exit codes: 0 success, 1 read/decode/write failure, 2 invalid or unsupported query or option (0.4.1: 1), 141 when
  the reader of stdout closes it. A disk-full flush is 1.

**Answers**
- GROUP BY lists groups in first-appearance order (files as given, then row groups, then rows) at every `-j`; 0.4.1
  used the byte order of their serialized keys. `--unordered` (Lambda: `"ordered": false`) gives up the order, and
  bit-identical float sums, for speed.
- Float sums and averages are summed in one fixed order, so they are the same at every `-j`, budget and decoder; their
  last bits can differ from 0.4.1's.
- Float `min`/`max` order NaN above every number: `max` is NaN if any value is NaN (0.4.1 skipped NaN: `max` of
  `[1, NaN, 2]` was 2, now NaN), `min` skips NaN unless every value is NaN. Of `-0` and `+0`, which compare equal,
  `min` returns `-0` and `max` `+0`.
- DECIMAL results are DECIMAL, with fixed result-type rules:
  - `+`/`-` take the larger scale and one more digit, and `*` adds scales;
  - `sum` is DECIMAL(38, s), `min`/`max` keep the column's type, and `avg` widens it by up to four fractional digits
    (see "What to do"), rounding half away from zero;
  - numeric literals with a decimal point are DECIMAL, and `/` is DOUBLE;
  - a result past 38 digits is an error.

  `-o` writes DECIMAL columns where 0.4.1 wrote DOUBLE, `avg_state`'s `__sum` included.
- BOOLEAN answers are BOOLEAN everywhere (`true`/`false` in JSON and CSV, BOOLEAN in Parquet). That covers keys,
  min/max, `SELECT b AS k` and `CASE ... THEN b END`.
- `SELECT c AS k` writes the same column, renamed: same type, same nullability.
- Integer overflow in `+ - * /` fails the query (`integer overflow in *`, exit 1) instead of wrapping, but only on a
  row the query consumes.
- Arithmetic over a NULL is NULL, as in SQL. `x * 2` over a nullable column gives NULL where `x` is NULL, and the
  output column is nullable. 0.4.1 refused such queries with `nullable values are not supported` (exit 1), and could
  do so after rows had already streamed. NULL rows never raise an overflow or a division by zero. Arithmetic over
  nested columns, and over UINT64, stays refused.
- A count past 2^63 across files is an error (`RowCountTooLarge`), where 0.4.1's unchecked add wrapped.

**Floats in filters**

Every path compares floats in one total order. NaN equals NaN and sorts above every number, `+inf` included, and `-0`
equals `+0`. So `x > c` and `x >= c` keep NaN rows, `x < c` does not, `NOT` is the exact complement, and `x = nan`
and `IN (nan, ...)` match NaN rows. ORDER BY, `min`/`max`, GROUP BY and `count(DISTINCT)` already used this order.

Parquet's float min and max leave NaN out. A row group whose max is below `c` can therefore still hold rows with
`x > c`, and only the chunk's NaN count can rule them out. zpq is exact by default: it skips a float row group or page
for `>`/`>=` only when it is proven free of NaN, by one of these:
- a NaN count of zero, in the chunk's statistics or in the page index (a file written with IEEE_754_TOTAL_ORDER always
  has one);
- a dictionary that holds no NaN;
- zpq's NaN probe, which reads the chunk's values first. It runs for row output, writes and S3 inputs, and for
  uncompressed chunks in aggregates.

On files with no NaN counts (most PyArrow- and DuckDB-written files), such filters can therefore skip fewer row
groups than in 0.4.1. Files zpq writes carry the counts and prune as before. `--trust-stats` now also reads a missing
NaN count as zero, which restores 0.4.1's pruning, and its dropped NaN rows, on request.

The NaN page ({{URL: published nan.html}}) shows the problem on a real file and why zpq stays exact by default. On
the same file, DuckDB 1.5.5 and DataFusion drop the NaN rows when they prune.

A FLOAT literal outside the 32-bit range compares exactly against a FLOAT column (`f > 3.5e38` matches `+inf`). A
literal inside the range is first rounded to 32 bits, as a cast would be, so `f = 0.1` matches the stored 32-bit 0.1.

**Python (libzpq).** `Zpq.query()` rows and `Zpq.run()`'s `agg` give DECIMAL
columns as `decimal.Decimal`, every digit and the scale kept, a scale-0 DECIMAL included. Other numbers are as JSON
reads them. Pass `decimal=False` to get floats. SQL and structured-aggregate responses carry `"decimal": [names]`, so a
client of the C ABI can do the same.

**Refusals that were answers** (each names the column or file)
- Row output and filters refuse repeated columns (LIST, MAP, legacy REPEATED), exit 2; filters refuse them when the
  query is parsed. Copies keep them.
- A `--filter` string comparison must have a quoted literal (or a bare word that names no column) on its right.
- A STRING, ENUM or JSON value that is not UTF-8 is an error (exit 1); the file is invalid.
- Encrypted Parquet, on every path (exit 1).
- Inputs whose DECIMAL scales differ.
- A FIFO or a directory given as an input.
- Files that break the format:
  - an RLE run value wider than its bit width;
  - a FIXED_LEN_BYTE_ARRAY of no length, or a DELTA_BYTE_ARRAY value of another length than its FLBA column;
  - an INT32 past its 8- or 16-bit integer type;
  - a level past its column's maximum, or a level run claiming bytes past its stream;
  - a second dictionary page in a chunk.
- A local input truncated while a query reads it is an error (`InputChanged`), not a crash.

**Accepted now**
- Inputs from different writers whose column annotations mean the same thing (a legacy `UTF8` beside a STRING
  annotation, Thrift fields in another order) copy and re-encode together; 0.4.1 refused them with
  `schema mismatch across inputs`. Different types are still refused.
- INT96 values in any year.
- Float bounds under the IEEE_754_TOTAL_ORDER column order are read and used for pruning. 0.4.1, like 0.4.0, turned
  pruning off for a column order it did not know.
- `-o` of `min`/`max` over a UINT64 column holding 2^63 or more writes UINT64; 0.4.1 refused it with `AggIntTooWide`.
- A page whose V2 header miscounts its nulls is read by its levels, as other readers do.

**Writes**
- A re-encoding write (any filter, `--select` or computed column) cuts its output into row groups by a target, not
  by the input's row groups: a row group closes once it holds 131,072 rows or its values take 64 MiB at their PLAIN
  size (a fixed-width value its width, a byte array 4 bytes plus its length, NULLs nothing). `--row-group-size` and
  `--row-group-bytes` (the requests' `row_group_size` and `row_group_bytes`) set them. Rows from several input row
  groups and files fill one output row group, and one input row group can span two. 0.4.1 wrote one output row group
  per input row group (400 tiny row groups for a 1% filter over 400 inputs). The defaults are near DuckDB's 122,880
  rows: readers that split a file by row group (DuckDB, Polars) read 1M rows held in one row group several times
  slower than in eight.
  Row groups byte-copied whole by a filter that statistics prove matches them still go as they came, closing the
  re-encoded row group before them. A Parquet answer with `--limit`, `OFFSET` or `ORDER BY` is cut the same way; it
  was one row group per batch read.
- The written bytes depend only on the input and the options: the same file at every `-j`, on every machine, at any
  default budget. An explicit `--max-memory` (or a request's `max_memory`) caps re-encoded row groups at a sixteenth
  of it, so the file may depend on that value, never on `-j`. In 0.4.1, a row group too big for its worker was
  written one output row group per slice, sliced by `-j` and by the machine's memory.
- Every re-encoded column chunk is split into data pages that close at 1 MiB of PLAIN values or 20,000 rows (the
  pyarrow and parquet-mr defaults), and gets a page index: per page, its offset and first row (OffsetIndex) and its
  bounds, null count, NaN count and boundary order (ColumnIndex), written after the row groups column by column.
  0.4.1 wrote one data page per chunk and no page index on a filtered write. A dictionary chunk keeps one dictionary
  page.
- Computed `--select` columns are evaluated only for the rows the filter keeps. They used to be computed for every
  row of the row group and then filtered.
- A budget shortfall while decoding a large row group retries smaller slices, down to one row, before the write is
  refused. `-j 1` used to refuse budgets that `-j 16` met (a row group sliced by the size of its first 64 rows), and
  SNAPPY and GZIP reported the refusal as `CompressionFailed`, which skipped every retry.
- Written float statistics leave NaN out of min/max and write zero bounds as `-0.0`/`+0.0`. Every FLOAT and DOUBLE
  chunk zpq encodes gets a `nan_count`, and its page index gets per-page `nan_counts`, so readers can prune it
  exactly. `total_byte_size` is the uncompressed size. Byte-copied chunks keep their source's statistics, and no NaN
  count is invented for them.
- A file whose column data zpq encodes (any filter, `--select`, computed columns, row output or an aggregate written as
  Parquet) is `created_by` `zpq version 0.5.0`. 0.4.1 kept the first input's string, as plain copies and codec-only
  recompressions still do. In such a file, a byte-copied chunk drops a deprecated min/max pair that disagrees with its
  `min_value`/`max_value`, because readers key workarounds for that pair on `created_by`.
- Re-encoded strings choose dictionary (a quarter or fewer distinct and within 1 MiB), DELTA_BYTE_ARRAY (long shared
  prefixes) or DELTA_LENGTH_BYTE_ARRAY; FIXED_LEN_BYTE_ARRAY falls back to PLAIN.
- `--compress-priority size|speed`; `size` (level 3) is the default everywhere.

**Lambda and S3**
- Every S3 wait has a deadline, and a stalled request is retried on a new connection. 0.4.0 and 0.4.1 could hang
  until the Lambda timed out. The defaults are below; the `ZPQ_S3_*_TIMEOUT_MS` variables override them.
  - connect 5 s, TLS handshake 5 s, first byte 10 s, idle 10 s;
  - a request in all 30 s;
  - CompleteMultipartUpload 15 min.
- A CreateMultipartUpload or CompleteMultipartUpload that could not connect is retried. A control-plane failure names
  the request, the point it failed, the attempts and the S3 error code (`"s3"` in the Lambda's error JSON).
- An inline answer (SQL rows, GROUP BY rows) is capped by the request's `max_result_bytes`: by default the larger of the
  query's budget and 1 GiB, and just under the 6 MB Lambda limit on Lambda. Past it the response is a
  `result_too_large` error naming the cap.
- The Lambda stops S3 work a second before its invocation deadline and reports through `/error` instead of being
  killed.
- The Lambda pre-connects to the regional S3 endpoint during init and fetches a footer with one suffix GET.
- Request strictness: a NUL byte in a path, header-breaking bytes in an S3 URL, an unknown `output_codec`, a size of
  `0MB` and a `max_memory` of 0 are refused.
- On Lambda, 8 S3 data requests are kept in flight on arm64 (Graviton) and 16 on x86_64. Each connection's TLS
  stream costs CPU, and a 3008 MB Graviton sandbox has two vCPUs: there, 16 at once finished cold scans later. Only
  that memory size was measured, so the default goes by architecture, not by vCPU count; `ZPQ_S3_IN_FLIGHT`
  overrides it.
- S3 fetch workers waiting for a slot sleep until one frees instead of polling, and an aggregate whose input is
  fetched through the read-ahead window takes full batches from its first fetch. Only a read that may stop early (a
  print with `--limit`) still starts small.
- On macOS, a pooled S3 connection the server has reset is retried at once on a fresh connection, without backoff or
  charging the retry budget, as on Linux. Before, macOS counted it as a failed read.

### Memory ceiling: `--max-memory`

`--max-memory` (the Lambda's and libzpq's `max_memory`) is one budget per query, and it does not depend on `-j`.
Give it as bytes, or as a number (fractions allowed) followed by `K`, `M`, `G` or `T`, with or without a `B`, in any
case, in powers of 1024: `--max-memory 2GB`, `1.5g`, `1073741824`. A space, an exponent or a `MiB` spelling is
refused (exit 2). It is now in the help's usage synopsis, with its syntax, default and an example.
Everything an aggregate, a Top-N or a write holds at once draws from it **before** allocating:
- GROUP BY tables and `count(DISTINCT)` sets, which draw in proportion to their size;
- each worker's decoded row groups, sliced string dictionaries, and a local reader's read-ahead;
- the S3 footer;
- a Top-N's heaps, kept rows, gather and ranking decode;
- the merge, the answer and its encoding;
- scalar string `min`/`max` winners;
- a write's encoded output in flight.

In 0.4.1 it bounded GROUP BY entries only.

**Outside the budget** is a fixed slack: the binary, thread stacks, the mapped input, allocator bookkeeping, each scan
worker's first 2 MiB of decode memory, 16 MiB for a GROUP BY's merge and answer past its tables, and 32 MiB for one
decode (the last retry below, or a write's row group sliced on its writer).

**Default:**
- On Linux, 80% of the memory reported available, but no more than three quarters of a cgroup v2 `memory.max`.
- On Lambda, three quarters of the function's memory size.
- On macOS, half of physical memory.
- 512 MB where none of these can be read.

Under a cgroup limit, the default answers the queries it answered before 0.5.0's ceiling, and some that the cgroup
used to kill.

**When a query does not fit**, a GROUP BY or aggregate scan is run again from the start, each time on a narrower path,
and the answer is the same whichever path answers:
1. the plan the planner chose;
2. without private partition runs, if the refused scan used them;
3. without each fast path the refused scan used (dense fold, spill, count(DISTINCT) pairs, cost-chosen shared
   partitions); a plain grouping chosen in place of an exact count cut gives way to that cut;
4. where several workers' tables were refused and shared partitions can fit: forced shared partitions, folding a
   partition's groups at a time;
5. on one worker, where one worker may fit, or where decode or merge memory was refused;
6. on one worker, with decoding on its own 32 MiB budget (row groups past half of it are decoded in slices), where
   decode memory was refused;
7. otherwise the query fails, exit 1, with:

   ```
   zpq query: the query needs more memory than --max-memory allows
   ```

   (`--summary=json`: `{"type":"error","ok":false,"code":"ExceededMemoryBudget",...}`). At most seven scans run.

A parallel Top-N that does not fit runs on the serial path, which holds its kept rows and decode in the same budget.

**Slicing large row groups.** A row group too big for a worker's share is decoded, filtered and aggregated, printed or
written a slice of rows at a time. One that cannot be sliced (a nested column) is refused with `RowGroupTooLarge`
before it decodes. A write whose row group does not fit beside its producers hands it to the writer, which slices it;
the slices never show in the output, whose row groups are cut from the rows alone. A slice the budget refuses is
decoded again at half its rows. A re-encoding write also holds the rows of one output row group, decoded, until it
is encoded, so a budget below about four times `--row-group-bytes` can refuse it unless `--max-memory` is given
explicitly (which shrinks the row groups to fit).

**S3 read-ahead.** S3 inputs are fetched just ahead of the readers and released behind them (Linux), in a window of a
quarter of the budget, clamped to 64 MiB–1 GiB (at most 128 MiB on Lambda; `ZPQ_S3_WINDOW_KIB` overrides it).

`--profile-summary` reports the budget's peak.

A query close to its budget can now take noticeably longer: it pays for a refused parallel scan before the narrower
rerun.

### JSON output for binary, UUID, INTERVAL, BSON, GEOMETRY and BOOLEAN

Every value printed as JSON round-trips to its stored bytes, and no two distinct values print alike:

| Column | JSON value |
|---|---|
| STRING / UTF8, ENUM, JSON | a string; a value that is not UTF-8 is an error naming the column (exit 1) |
| no annotation (BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY) | a string when the bytes are UTF-8, else `{"base64":"..."}` |
| BSON, GEOMETRY, GEOGRAPHY | always `{"base64":"..."}` |
| UUID | lowercase `8-4-4-4-12` text |
| legacy INTERVAL | `{"months":m,"days":d,"millis":ms}` |
| BOOLEAN | `true` / `false`, as a row, a GROUP BY key or a min/max |

Base64 is the standard alphabet, padded. A string never equals an object, so `{"base64":"/w=="}` (the byte `ff`) and
the text `"/w=="` stay distinct. This applies to rows, GROUP BY keys, `min`/`max`, libzpq SQL NDJSON and the Lambda's
`agg`. Filters, ordering and `min`/`max` compare the stored bytes, unsigned. A computed string (`CASE`, `||`) is text.
DECIMAL and FLOAT16 over FIXED_LEN_BYTE_ARRAY are numbers. `-o` Parquet output is unaffected.

### New SQL surface

- `ORDER BY` over aggregate results, keys, and terms the SELECT list lacks; `LIMIT` and `OFFSET`.
- `ORDER BY` over plain rows, with or without `LIMIT` (ties by input position).
- `HAVING`, comparing aggregates or keys with literals.
- `count(DISTINCT x)`, exact.
- `avg_state(x)` (also in `--aggregate`), the mergeable `{sum, count}` form of `avg(x)` for fan-out.
- GROUP BY keys as expressions (bound by value), SELECT positions or aliases; ORDER BY and HAVING on a quoted alias.
- Searched `CASE WHEN ... THEN ... [ELSE ...] END` (a branch is evaluated only on rows that take it) and
  `strlen(s)` (bytes; NULL for NULL).
- `coalesce` takes any number of arguments of any kind: columns, literals or expressions (`coalesce(x * 2, y, 0)`).
  Each argument is evaluated only on the rows every earlier one left NULL, so a fault in it counts only where it is
  the answer.
- Filters (SQL `WHERE`, `FILTER (WHERE ...)` and `--filter`):
  - grouping parentheses, and `NOT` over a group (three-valued), nested at most 32 deep;
  - `NOT BETWEEN`, `<>`, and quoted text containing keywords, with `''` for a quote;
  - a BOOLEAN column alone as a predicate (`WHERE b`, `WHERE NOT b`, `CASE WHEN b`), read as `b = true`;
  - `NULL` in an `IN` list, as a `LIKE` pattern or as a `BETWEEN` bound, read as SQL's NULL:
    `x NOT BETWEEN NULL AND 5` keeps the rows past 5.
- STRUCT and LIST columns by name:
  - in rows, `SELECT st` is refused (exit 2), naming a leaf to select instead (`st.a`);
  - with `-o`, a SELECT of bare columns in the file's order keeps a STRUCT, LIST or MAP whole, as `--columns` does.
- DECIMAL literals and exact DECIMAL arithmetic (see Behaviour changes).
- `--explain` prints the aggregate plan as JSON without reading data pages.
- Date and time functions over DATE, TIMESTAMP and integer columns (UTC, no time zones):
  - `make_date(days)` reads an integer count of days as a DATE; in a filter it still prunes by the column's
    statistics;
  - `epoch_ms(ms)` reads integer milliseconds since the epoch as a TIMESTAMP;
  - `date_trunc(part, x)` and `date_part(part, x)` (also `datepart`), with `EXTRACT(part FROM x)` read as
    `date_part`. Parts: `microsecond`, `millisecond`, `second`, `minute`, `hour`, `day`, `dow`, `isodow`, `doy`,
    `week` (ISO), `month`, `quarter`, `year`. Another part is refused (`unsupported part for date_trunc/date_part`).
  - A value outside the type's range is an error, raised only for rows that are present and wanted.
- A DATE column compared with an untyped date-time literal (`d = '2013-07-01 12:00:00'`) compares as that day: the
  literal's time of day is dropped. Typed literals (`TIMESTAMP '...'`) are still refused.
- `regexp_replace(s, pattern, replacement [, options])` with RE2 syntax, on an engine whose time is linear in the
  text. Options: `g` (every match), `i`/`c` (case), `s`/`m`/`n`/`p` (whether `.` matches a newline), `l` (literal
  pattern). `\p` classes, `\C`, `\Q..\E`, backreferences and case-insensitive non-ASCII text are refused.

Not supported: `%` (refused as `operator % is not supported`), the simple `CASE x WHEN` form, joins.

### libzpq and Python (SQL is EXPERIMENTAL)

- `libzpq` exposes the Lambda's JSON request handler through seven C functions (`include/zpq.h`, ABI version 1):
  - local paths and `s3://` URLs;
  - aggregates and writes;
  - shared S3 connections and footers per context;
  - a context memory ceiling, shared by its queries in arrival order.

  Build it with `zig build libzpq -Doptimize=ReleaseFast`.
- `python/zpq.py` binds it with ctypes (no compiled extension); `python/zpq_service.py` is a small HTTP service.
- **SQL requests are EXPERIMENTAL in 0.5.0**, and their request and response shapes may change.
  - Send `{"sql": "...", "parallelism": n}`, or call `Zpq.query()` (rows as dicts) or `Zpq.query_raw()` (NDJSON
    identical to the CLI's stdout).
  - The binding has no Arrow export.
  - A SQL request cannot write a file (`output_url` is excluded); use a structured request with `output_url` to write
    Parquet.
- DECIMAL values come back from `query()` and `run()` as `decimal.Decimal` by default (`decimal=False` for floats),
  using the response's `"decimal"` list of column names.
- Also experimental: the response's `pool` and `profile` members, the Python API and the HTTP service.
- libzpq never raises or resets SIGPIPE in its host, and runs each request on a stack of its own when the caller's
  stack is short. A local input truncated while libzpq reads it raises SIGBUS in the host; write a new file and
  rename it instead.

### `zpq inspect`, completions, man page

- `zpq inspect FILE... [--format json] [--detail]` reports each file without decoding data.
  - It covers the footer, the schema, the row groups and each column chunk: codecs, encodings, sizes, statistics with
    their exactness, each float chunk's NaN count, and whether a page index or Bloom filter is present.
  - The JSON has `schema_version: 1`. Values are strings, so 64-bit and DECIMAL bounds do not round.
  - `--detail` reads bounded page, index and Bloom metadata (8 MiB).
  - A file that fails is reported in place, and the command exits 1.
- Bash, zsh and fish completions and a man page are in `packaging/`, generated from the CLI's help text. The man page
  is regenerated for the release, including `--trust-stats` and missing NaN counts.
- `zpq --version` prints the version and build revision. A pre-release build carries its tag
  (`zpq 0.5.0-rc2 (<rev>)`), and the same version is in the `created_by` of files it writes, its archive names and
  `release.json`. `tools/package_release.py --tag v0.5.0-rc2` (or `zig build -Dprerelease=rc2`) builds one, and
  refuses a tag that does not name `build.zig.zon`'s version.
- Release archives are self-contained. Beside the binary, man page, completions and `share/zpq/tiny.parquet`, they
  ship `share/doc/zpq/`: `getting-started.md` (a filtered read, a GROUP BY with `avg`, and a computed Parquet write,
  each with its exact output against `tiny.parquet`), `output-format.md` and `binary-output.md`. Help names these
  guides, and no longer points at the README, which the archive does not carry. Packaging fails if a shipped doc
  names a file the archive lacks. The Homebrew formula installs the guides.

### Homebrew

A formula is staged in `packaging/homebrew/zpq.rb` for macOS on Apple silicon and Linux (arm64 and x86_64, static
musl). It installs the binary, completions, man page and a test fixture. It is not a published tap yet.
{{BREW: tap name and install command, once published}}

### Also new

- Split-block Bloom filters: `=` and `IN` prune row groups by a chunk's Bloom filter, or by its dictionary when the
  chunk is fully dictionary-encoded; `--bloom-filter COL[:FPP]` (Lambda: `bloom_filters`) writes them; byte copies
  carry them.
- `--profile TRACE.json` (Perfetto) and `--profile-summary[=text|json]`; the Lambda takes `"profile"` and
  `"profile_url"`.
- `--unordered`.
- `--compress-priority size|speed`.
- Explicit local reads on Linux (`ZPQ_IO_PROFILE`, `ZPQ_IO_WINDOW_MIB`, `ZPQ_IO_THREADS`).
- The summary reports `total_us` beside `total_ms`.
- `--cache` (libzpq `"cache": true`) reads local inputs through the page cache, never `O_DIRECT`, so the next query on
  the file runs warm.

## 0.4.1 — 2026-10-14

**Fixes incorrect results from 0.4.0. Upgrade if you use `zpq query --query` with `NOT`.**

zpq 0.4.0 could return incorrect results, with no error, for a SQL `WHERE` clause (or an aggregate `FILTER (WHERE ...)`)
that applies `NOT` to a parenthesized `AND`/`OR`. For example, `WHERE NOT (x > 5 AND y < 3)` was evaluated as
`WHERE (NOT x > 5) AND y < 3`. The `--filter` flag was not affected, and neither was SQL without `NOT` over a group.

What to do: upgrade to 0.4.1, and re-run any 0.4.0 `--query` whose `WHERE` or `FILTER` applies `NOT` to a parenthesized
group. Until you can upgrade, rewrite such a predicate without the outer `NOT` (`NOT (a AND b)` is `NOT a OR NOT b`;
`NOT (a OR b)` is `NOT a AND NOT b`).

In 0.4.1, `NOT` is pushed down to the comparisons, keeping SQL's NULL semantics. Since the filter grammar is a flat OR
of ANDs, a predicate that still needs grouping after that (e.g. `NOT ((a AND b) OR c)`) is refused with an error
instead of evaluated differently.

0.4.1 also refuses SQL conditions that 0.4.0 misread and could answer incorrectly. Each condition must now be
`column op literal`, `LIKE` (without `ESCAPE`), `IS [NOT] NULL`, or `IN`/`BETWEEN` over literals. Refused are: `NULL`
as a value (0.4.0 compared against the string `'NULL'`, so `s NOT IN ('a', NULL)` returned rows where SQL returns
none), another column, an expression, `CAST` or `COLLATE` as a value (0.4.0 compared against their text), and a string
literal or column name containing a quote, ` AND `, ` OR ` or ` BETWEEN ` (or a comma, inside an `IN` list).
`x NOT BETWEEN lo AND hi` now works in SQL, and `a OR (b OR c)` is accepted instead of refused.
