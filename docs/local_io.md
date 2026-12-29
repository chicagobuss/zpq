# Local reads

A local Parquet file is mapped read-only: no reader threads, no io_uring, no `O_DIRECT`, and nothing to choose. On
Windows, zpq copies the column chunks that a row group is sure to need with `ReadFile` if they take 8 MiB or less (less
under a small memory limit), because giving back mapped memory is slow there. What is read stays in the system's page
cache, so the next query on the file finds it there.

On Linux, zpq tells the kernel which parts of a file come next (`posix_fadvise(POSIX_FADV_WILLNEED)`, falling back to
`madvise(MADV_WILLNEED)`), because a file that isn't in memory would otherwise be read by one page fault after another:

- **Column chunks.** A worker that begins a row group tells of the chunks the query needs there, and then of those of the
  row groups after it. How far ahead that goes is limited by what the disk can take at once. Where dictionaries may rule
  out the row group, only those are told of at first, and the rest once they haven't.
- **Columns that a filter decides about** are told of once at least two tiles hold survivors and at least half of seen
  tiles survive, or ahead of time if at least half of the previous row group's tiles had survivors.
- **Footers.** If the footers of many files aren't in memory (detected via `getrusage` major faults), up to 16 threads
  read ahead in the files to come. This runs on all POSIX platforms, including macOS.
- **What isn't told of:** columns the query doesn't need, and row groups that statistics or Bloom filters rule out.

All of this is advice. It changes neither an answer nor an error, and in a file that is already in memory nothing is read
ahead. On non-POSIX systems the pages come in as they are used.

`--cache` is still accepted and changes nothing, since local reads always go through the page cache. `ZPQ_IO_PROFILE`,
`ZPQ_IO_WINDOW_MIB`, `ZPQ_IO_THREADS` and `ZPQ_FOOTER_PARSE`, which 0.6 had, are no longer read.
