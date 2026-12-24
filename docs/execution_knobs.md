# Settings from the environment

zpq decides by itself how a query runs, and there is no switch that picks one way over another. What the environment can
set is listed here. Nothing on this page changes an answer or a byte of a written file. Leave these unset in ordinary use.

| Variable | Default | Meaning |
| --- | --- | --- |
| `ZPQ_S3_IN_FLIGHT` | up to 64 | How many requests to S3 or Azure are under way together, 1 to 64. Unset, a small memory limit means fewer |
| `ZPQ_S3_WINDOW_KIB` | from the memory limit | How much of remote files may wait in memory, fetched or decoded, in KiB. Unset: half of the limit, but no more than 64 MiB or a quarter of the limit, whichever is larger |
| `ZPQ_S3_FOOTER_PROBE` | set by zpq | How many bytes of a file's end are asked for first, 8 to 16777216. A footer that is longer takes a second request |
| `ZPQ_SHARE_BLOCKS` | on | `0`: a copied Parquet file doesn't share blocks with its source on file systems that can do that |
| `ZPQ_HUGEPAGE` | decided by zpq | `on` or `off`: whether large tables ask Linux for huge pages |

A value of the three `ZPQ_S3_` variables above that isn't a whole number in range ends the query with an error that names
the variable and the range. Timeouts of S3 and Azure: see the Lambda and S3 guide (`lambda-and-s3.md` in the source repository). Cache sizes:
[Hardware-dependent execution](hardware-execution.md). The depth of expressions in the service and the Lambda:
`ZPQ_MAX_EXPRESSION_DEPTH`, see [SQL support](capabilities.md).

Earlier versions had variables that forced or turned off single paths, such as `ZPQ_DIRECT_HASH_FOLD`, `ZPQ_GROUP_PIPE`,
`ZPQ_PARTAGG`, `ZPQ_ROWS_RUN` or `ZPQ_IO_PROFILE`. Those paths are gone from `src/spine/`, and the variables have no effect on it.
