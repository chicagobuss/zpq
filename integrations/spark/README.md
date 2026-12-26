# zpq Spark DataSource V2 (`spark.read.format("zpq")`)

A `libzpq`-backed Apache Spark DataSource V2 (`org.apache.spark.sql.connector.catalog.TableProvider` + `DataSourceRegister`) that uses Java 22+ Foreign Function & Memory (`java.lang.foreign`) to run Parquet scans, filters, projections, and partial aggregations natively inside `libzpq`.

## Architecture

- **`ZpqDataSource` / `ZpqTable` (`TableProvider`, `SupportsRead`)**
  - Registers short name `"zpq"` via `META-INF/services/org.apache.spark.sql.sources.DataSourceRegister`.
  - Infers the Spark `StructType` from the first input Parquet file's footer using `ParquetFileReader` and `ParquetToSparkSchemaConverter` (respecting `spark.sql.parquet.binaryAsString`), caching file footers and row-group counts per JVM.
- **`ZpqNative` (One `zpq_ctx` per executor JVM)**
  - Lazily opens a process-wide `zpq_ctx` singleton via `zpq_open` using `java.lang.foreign.Linker.nativeLinker()` and registers a JVM shutdown hook that performs the two-phase `zpq_shutdown` + `zpq_close` sequence once in-flight calls drain.
  - Because `libzpq` reserves the full context memory ceiling, or for an Arrow stream half of what is left of it, when a request omits `"max_memory"`, each Spark task passes `"max_memory": "1GB"` (configurable via `.option("zpq.task.max_memory", ...)`) against a `"16GB"` context ceiling (`.option("zpq.context.max_memory", ...)`), allowing all 16 `local[16]` Spark tasks to execute concurrently on one shared `zpq_ctx`.
  - `.option("zpq.scan_all", true)` ignores the files' statistics, Bloom filters and dictionaries and tests every row, like `zpq query --scan-all`. Use it for files whose statistics you don't trust. It is off by default.
- **`ZpqScanBuilder` & `ZpqFilterTranslator` (Pushdown)**
  - `SupportsPushDownRequiredColumns`: prunes unreferenced columns before building the `libzpq` request.
  - `SupportsPushDownFilters`: translates Spark `Filter` trees (`EqualTo`, `<`, `<=`, `>`, `>=`, `In`, `IsNull`, `IsNotNull`, `StringStartsWith`, `StringEndsWith`, `StringContains`, `And`, `Or`, `Not`) into `libzpq` filter syntax.
  - `SupportsPushDownAggregates`: pushes `COUNT(*)`, `COUNT(col)`, `SUM(col)`, `MIN(col)`, `MAX(col)`, `AVG(col)` (via Spark's partial `SUM` + `COUNT` rewrite on non-overflowing types), and `GROUP BY` columns into `libzpq` structured requests (`"group_by"`, `"aggregate"`). Spark merges the per-split partial aggregates.
- **`ZpqScan` & `ZpqPartitionReader` (Row-Group Splitting & Handoff)**
  - Structured aggregate and empty-schema count scans split input files into row-group slices using `ZpqPaths.splitRowGroups` and pass `"row_groups": [[startRg, endRg]]` to `libzpq`.
  - By default (`rowMode=arrow`), row-returning scans import `libzpq`'s Arrow C stream using Arrow Java 19.0.0's `Data.importArrayStream`, wrap the vectors as Spark `ColumnarBatch` objects, and split row scans by row group. Each imported batch stays alive until the next pull or reader close. Spark's unsigned Parquet widening and `binaryAsString` policy are applied by column accessors. `rowMode=ndjson` selects the NDJSON SQL reader (`{"sql": "SELECT ... FROM 'file' WHERE ..."}`), and `rowMode=parquet` writes filtered/projected Parquet slices via `"output_url"`.
  - For `rowMode=ndjson` and aggregate scans, `ZpqJson` parses `libzpq`'s JSON/NDJSON responses directly into Spark Catalyst `InternalRow`s, keeping exact `BigDecimal` precision/scale, `DateType` epoch days, `TimestampType` microseconds, and decoding `{"base64":"..."}` binary payloads losslessly.

## Requirements

- `libzpq.so` built from the repository root:
  ```sh
  zig build libzpq -Doptimize=ReleaseFast
  ```
- OpenJDK 25 (`build.sh` compiles with `--release 25`) for `java.lang.foreign` FFM.
- Apache Spark 4.x (tested with Spark 4.2.1).
- Apache Maven artifact `org.apache.arrow:arrow-c-data:19.0.0` (matching Spark 4.2.1's Arrow jars), supplied via `ZPQ_ARROW_C_DATA_JAR`.

## Building

```sh
JAVA_HOME=/path/to/jdk-25 \
SPARK_HOME=/path/to/spark \
ZPQ_ARROW_C_DATA_JAR=/path/to/arrow-c-data-19.0.0.jar \
ZPQ_SPARK_JAR=zig-out/spark/zpq-spark.jar \
./integrations/spark/build.sh
```

`build.sh` requires `ZPQ_ARROW_C_DATA_JAR`, reads `JAVA_HOME`, `SPARK_HOME`, `ZPQ_SPARK_OUT_DIR` (default `zig-out/spark` in the repo), and `ZPQ_SPARK_JAR`, compiles against `$SPARK_HOME/jars/*` and `$ZPQ_ARROW_C_DATA_JAR`, and writes the JAR.

## Usage

```java
Dataset<Row> df = spark.read()
    .format("zpq")
    .option("zpq.lib", "/path/to/zig-out/lib/libzpq.so")
    .load("/path/to/hits_*.parquet");

df.createOrReplaceTempView("hits");
spark.sql("SELECT AdvEngineID, COUNT(*) AS c FROM hits WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY c DESC")
    .show();
```

Run `spark-submit` with `--enable-native-access=ALL-UNNAMED` and include `arrow-c-data-19.0.0.jar` in `--jars`:

```sh
spark-submit \
  --master "local[16]" \
  --conf "spark.driver.extraJavaOptions=--enable-native-access=ALL-UNNAMED" \
  --conf "spark.executor.extraJavaOptions=--enable-native-access=ALL-UNNAMED" \
  --jars /path/to/zpq-spark.jar,/path/to/arrow-c-data-19.0.0.jar \
  ...
```

## Correctness Suite

`integrations/spark/check_correctness.sh` builds the JAR and runs `dev.zpq.spark.ZpqCorrectnessSuite`, executing 15 queries (13 ClickBench queries + 2 exact `DATE` and `DECIMAL` queries) through both `spark.read.parquet` and `spark.read.format("zpq")`. It sorts both result sets canonically, compares every cell (including exact `BigDecimal` value + scale and exact `Date` equality), and exits non-zero on any mismatch:

```sh
JAVA_HOME=/path/to/jdk-25 \
SPARK_HOME=/path/to/spark \
ZPQ_ARROW_C_DATA_JAR=/path/to/arrow-c-data-19.0.0.jar \
./integrations/spark/check_correctness.sh
```

The script also generates a small Parquet fixture with PyArrow and runs 12 quoting regressions through NDJSON,
Parquet staging and Arrow readers. They cover embedded quotes, backslashes, semicolons, spaces and Unicode in
column names and paths, reordered projections, pushed/residual filters, nulls and empty results. Set
`ZPQ_SPARK_PYTHON` to a Python interpreter with PyArrow installed. The two NDJSON SQL requests quote identifiers
and path literals separately before JSON encoding; zpq treats backslashes as literal bytes. The last six checks read a
file whose statistics are false, with and without `zpq.scan_all`.

## Benchmark Suite

`dev.zpq.spark.ZpqBenchSuite` runs informal timings (`local[16]`, median of 3) and the NDJSON-vs-`output_url` handoff measurement, and `dev.zpq.spark.ZpqArrowBench` compares warm Parquet, NDJSON, and Arrow medians of three for pushed queries and unpushed 169K/4M-row scans:

```sh
# Warm in-session timings + NDJSON-vs-columnar breakdown:
spark-submit --master "local[16]" \
  --conf "spark.driver.extraJavaOptions=--enable-native-access=ALL-UNNAMED" \
  --jars /path/to/arrow-c-data-19.0.0.jar \
  --class dev.zpq.spark.ZpqBenchSuite \
  zig-out/spark/zpq-spark.jar warm

# Single cold query execution (engine = parquet | zpq):
spark-submit --master "local[16]" \
  --conf "spark.driver.extraJavaOptions=--enable-native-access=ALL-UNNAMED" \
  --jars /path/to/arrow-c-data-19.0.0.jar \
  --class dev.zpq.spark.ZpqBenchSuite \
  zig-out/spark/zpq-spark.jar single zpq CB_Q20
```

