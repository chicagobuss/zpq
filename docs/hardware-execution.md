# Hardware-dependent execution

`core/hw.zig` discovers cache topology once per process. `hw.current()` and
`hw.forCpu(logical_cpu)` expose L1 data, L2 and L3 sizes and sharing CPU sets
for diagnostics. Execution policies use `hw.l2BytesPerWorker()`: the minimum
per-worker budget across the process affinity mask, captured once. This is
stable across scheduling and conservative on heterogeneous CPUs. Each cache
is divided by its sharing logical CPUs, reserving a share for an idle sibling.
Callers subtract fixed state and choose headroom for all live inputs,
temporaries, selection and group IDs.

CPUID gives sizes and maximum sharing for the executing x86 CPU. Linux sysfs
supplies the other logical CPUs and concrete sharing sets, including separate
L3 domains. On aarch64 Linux, a sysfs without `coherency_line_size` (as in
some VMs) takes the line from `CTR_EL0.DminLine`. macOS has no affinity, so
every logical CPU is allowed and all get the record sysctl describes: on Apple
Silicon, the smallest per-worker share across performance levels
(`hw.perflevelN.l1dcachesize`, `l2cachesize` shared by `cpusperl2` cores), the
affinity minimum for a scheduler that may place a worker on any level; elsewhere, including Intel Macs,
`hw.l1dcachesize`/`l2cachesize`/`l3cachesize` shared as `hw.cacheconfig`
says, with `hw.cachelinesize` for the line. Missing data stays unknown (zero
bytes / an empty set); consumers must use a conservative path. Linux CPU IDs
beyond its fixed 1024-bit affinity mask are unknown. Discovery does not change
affinity and retains no open files. CPU hotplug or affinity changes after
discovery are outside this snapshot. An unknown allowed CPU makes the
execution budget zero, as does a Linux sysfs that lists caches without a
`size`; `hw.l2BytesPerWorkerOrDefault()` supplies the per-architecture fallback
`hw.default_l2_bytes_per_worker` (1 MiB on x86, x86_64 and aarch64; 256 KiB elsewhere), and
`hw.lastLevelBytesPerActiveWorker(workers)` returns the effective last-level share per active worker.

Tests can set the thread-local `hw.test_cpu` fixture without affecting other
threads. Process-wide environment overrides are read at discovery; sizes
accept decimal bytes or uppercase `K` / `M` binary suffixes:

| Setting | Meaning |
| --- | --- |
| `ZPQ_HW_L2_BYTES` | Replace discovered L2 sizes, in bytes |

Which cores share a cache stays as discovered. Zero means unknown, so that a test can see what happens then, and an
invalid value changes nothing. The size of a worker's share of L2 decides how many groups the worker keeps to itself
before rows are put aside for a table that all workers fill. A cache size can change how the work is divided and how
much memory it takes, but never a result, the order of rows, which error is reported, or a byte of a written file.

`tools/check/cases/hardware.json` runs scalar and grouped answers with several sizes and requires the same bytes of each.

The x86 decoding follows the deterministic cache leaves (4 / 0x8000001d), as
documented by the [Linux cache discovery implementation](https://github.com/torvalds/linux/blob/master/arch/x86/kernel/cpu/cacheinfo.c).
