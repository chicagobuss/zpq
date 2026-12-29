# Hardware-dependent execution

zpq asks once per process how much L2 cache a worker has to itself (`hw.l2BytesPerWorkerOrDefault()` in
`src/core/hw.zig`). That is the smallest share over all CPUs the process may run on, so it doesn't change when a thread
moves, and it's on the safe side where cores differ. A cache is divided by the logical CPUs that share it, so a sibling
that is idle now keeps its part.

GROUP BY goes by it: it decides how many groups a worker keeps to itself before rows are put aside for a table that all
workers fill, and into how many parts that table is cut. A worker that counts how often each entry of a dictionary
occurs keeps four tables of counters instead of one if they fit, which is faster where one value comes many times in a
row.

A cache size can change how the work is divided and how much memory it takes, but never a result, the order of rows,
which error is reported, or a byte of a written file.

## Where the sizes come from

- **Linux:** sysfs says which CPUs share an L2 cache, and one CPU is read for each. CPUID gives the size where all cores
  of an x86 CPU are alike, and sysfs elsewhere.
- **macOS** has no affinity, so all CPUs count: on Apple Silicon the smallest share of the performance levels
  (`hw.perflevelN.l2cachesize`, divided by `cpusperl2`), elsewhere `hw.l2cachesize`, shared as `hw.cacheconfig` says.
- **Windows:** CPUID gives the size and who shares it, for the CPU that zpq happens to ask on.

On other systems, and if the size isn't known for one of the CPUs, zpq takes 1 MiB per worker on x86, x86_64 and
aarch64, and 256 KiB elsewhere. Linux CPUs with an ID beyond 1,023 count as unknown. Changes after the start, such as a
new affinity, aren't noticed.

## Setting it

On Linux, macOS and Windows, `ZPQ_HW_L2_BYTES` replaces the size of every L2 cache: bytes, or a number with `K` or `M`.
Which CPUs share a cache stays as discovered. 0 means unknown, so that a test can see what happens then, and an invalid
value changes nothing. A unit test sets `hw.test_l2`, a worker's share, for its own thread.

`tools/check/cases/hardware.json` runs queries with several cache sizes and numbers of workers, and requires the same
bytes every time.

The x86 part follows the deterministic cache leaves (4 / 0x8000001d), as documented by the
[Linux cache discovery implementation](https://github.com/torvalds/linux/blob/master/arch/x86/kernel/cpu/cacheinfo.c).
