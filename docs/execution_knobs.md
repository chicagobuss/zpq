# Settings from the environment

zpq decides by itself how a query runs, and there is no switch that picks one way over another. What the environment can
set is listed here. Nothing on this page changes an answer or a byte of a written file. Leave these unset in ordinary use.

| Variable | Default | Meaning |
| --- | --- | --- |
| `ZPQ_S3_IN_FLIGHT` | 64 outside Lambda, 8 on arm64 Lambda and 16 on x86_64 Lambda | Concurrent S3 or Azure read requests, 1 to 64. Without an override the planner may use fewer under a small budget |
| `ZPQ_S3_WINDOW_KIB` | from the memory limit | Remote read-ahead window in KiB, at least 1. See below |
| `ZPQ_S3_FOOTER_PROBE` | `clamp(len / 1024, 64 KiB, 1 MiB)` (or 1 MiB if size unknown) | How many bytes of a file's end are asked for first, 8 to 16777216. A footer that is longer takes a second request |
| `ZPQ_S3_PRECONNECT` | 4 | Warm S3 connections opened during init, up to 8 |
| `ZPQ_AZURE_*` | see `lambda-and-s3.md` | Azure Blob timeout overrides |
| `ZPQ_GZIP_STD` | off | Force the standard-library gzip decoder instead of libdeflate |
| `ZPQ_ZSTD_SCALAR` | off | Force scalar zstd decoding |
| `TMPDIR` | `/tmp` (or `/var/tmp` if tmpfs) | Directory for temporary Parquet staging files written for pipes |
| `ZPQ_SHARE_BLOCKS` | on | `0`: a copied Parquet file doesn't share blocks with its source on file systems that can do that |

For an ordinary remote read, let M be the smaller of the plan's peak allowance and available memory.
The default window is `max(1 MiB, M/4, min(M/2, 64 MiB))`. At 40 MiB that gives 20 MiB. At 512 MiB
it gives 128 MiB. The smallest retry can skip read-ahead altogether. Uploads have their own limits.

More reads at once help most if the bucket is far away. Close to it, 16 can be as fast as 64 with fewer requests: on
arm64 VMs in the bucket's region, with 2 to 8 cores, three queries took 6 to 21% less time at 16 or about the same, and
sent 17 to 26 requests instead of 43 to 62. In a Lambda function leave the default: with 3008 MB on arm64, the same
queries took 2 to 4 times as long at 64 as at 8.

A value of the three `ZPQ_S3_` variables above that isn't a whole number in range ends the query with an error that names
the variable and the range. Timeouts of S3 and Azure: see the Lambda and S3 guide (`lambda-and-s3.md` in the source repository). Cache sizes:
[Hardware-dependent execution](hardware-execution.md). The depth of expressions in the service and the Lambda:
`ZPQ_MAX_EXPRESSION_DEPTH`, see [SQL support](capabilities.md).

Earlier versions had variables that forced or turned off single paths, such as `ZPQ_DIRECT_HASH_FOLD`,
`ZPQ_GROUP_PIPE`, `ZPQ_PARTAGG`, `ZPQ_ROWS_RUN`, `ZPQ_IO_PROFILE` or `ZPQ_HUGEPAGE`. Those paths are gone, and the
variables are no longer read.
