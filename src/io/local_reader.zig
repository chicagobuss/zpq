//! Explicit local reads that feed the scan workers row group by row group (Linux).
//!
//! A local input is otherwise one read-only `mmap` the decode workers page-fault in: one fault per page, taken
//! by the very threads that should be decoding. Here the planned column-chunk ranges of each row group are read
//! explicitly into an anonymous buffer laid out like the file (no offset changes, and pages never planned are never
//! allocated), in row-group order, ahead of the workers. A worker waits on a row group's gate before touching it, and
//! once every work item of a row group is done its pages go back with MADV_DONTNEED, so a scan of a file far bigger
//! than memory holds a bounded window.
//!
//! The file stays mapped read-only beside the buffer: the footer is parsed from the mapping, Bloom filters and
//! dictionaries are probed through it, and `mincore` on it says how much of the file the page cache already holds.
//!
//! Backends (`Mode`): `pread` threads, or one io_uring per reader thread. `Policy.choose` picks one; `ZPQ_IO_PROFILE`
//! overrides it. `auto` maps a planned read that is already mostly cached. A cold one that fits the reader uses
//! `O_DIRECT` io_uring, wide or narrow. Anything in between is buffered, which is also what `--cache` asks for, so
//! the next query finds the file warm. The buffered descriptor stays open beside the direct one. A file system that
//! refuses the open, or a finished read that comes back `EINVAL`, uses that descriptor. Nothing else in flight is
//! retargeted.
const std = @import("std");
const winEnvValue = @import("../core/system.zig").winEnvValue;
const builtin = @import("builtin");
const linux = std.os.linux;
pub const Mode = enum {
    /// The plain mapping, faulted in by the workers.
    mmap,
    /// `threads` reader threads, each a blocking pread(2) of one `block` at a time.
    pread,
    /// `threads` reader threads, each with its own io_uring keeping `qd` reads of `block` in flight.
    /// O_DIRECT only when `Config.direct` is set, and then on a descriptor this reader opened.
    uring,
};

/// How a query reads local files: the mode `ZPQ_IO_PROFILE` names (`mmap`, `pread`, `uring`), or with `auto` (the
/// default) the backend this host and these files suit.
pub const Policy = struct {
    profile: Profile = .auto,
    /// `--cache` and the libzpq `"cache"` field. Read through the page cache, never `O_DIRECT`.
    cache: bool = false,
    /// `ZPQ_IO_WINDOW_MIB`; null sizes the window from the query's budget (`windowFor`).
    window: ?u64 = null,
    threads: usize = 8,

    pub const Profile = enum { auto, mmap, pread, uring };

    pub fn fromEnv(env: std.process.Environ) Policy {
        var p: Policy = .{};
        if (winEnvValue(env, "ZPQ_IO_PROFILE")) |s| p.profile = std.meta.stringToEnum(Profile, s) orelse .auto;
        if (winEnvValue(env, "ZPQ_IO_WINDOW_MIB")) |s| if (std.fmt.parseInt(u64, s, 10)) |m| {
            p.window = @max(1, m) << 20;
        } else |_| {};
        if (winEnvValue(env, "ZPQ_IO_THREADS")) |s| p.threads = @max(1, std.fmt.parseInt(usize, s, 10) catch p.threads);
        // Lambda's file systems are small and warm, and its sandbox may refuse io_uring: always the mapping there.
        if (winEnvValue(env, "AWS_LAMBDA_FUNCTION_NAME") != null and p.profile == .auto) p.profile = .mmap;
        return p;
    }

    /// The share of the files' bytes a query must read before `auto` treats it as a full scan.
    pub const wide_scan: f64 = 0.5;
    /// Below this share of the planned bytes, the read is cold.
    pub const cold_resident: f64 = 0.2;
    /// At or above this share, the planned read stays on the mapping.
    pub const warm_resident: f64 = 0.8;

    /// The mode for a query of which `resident` (0..1) of the planned bytes are in the page cache and `coverage`
    /// (0..1) is the share of the inputs those bytes are. A mostly resident planned read stays on the mapping.
    /// A cold one uses `O_DIRECT` io_uring for both a wide and a narrow read, when the kernel allows a ring and
    /// the row group fits the reader (`Choice.withinReader`). Between those, a wide scan uses buffered io_uring
    /// and a narrow one pread. `cache` is that buffered path even when the read is cold, so the page cache fills.
    pub fn choose(self: Policy, resident: f64, coverage: f64) Choice {
        switch (self.profile) {
            .mmap => return .{ .mode = .mmap, .reason = if (self.cache) .page_cache else .explicit },
            .pread => return .{ .mode = .pread, .reason = if (self.cache) .page_cache else .explicit },
            // An explicit uring that the kernel refuses stays on pread. Without `cache` it is O_DIRECT.
            .uring => return .{
                .mode = if (uringAvailable()) .uring else .pread,
                .reason = if (self.cache) .page_cache else if (uringAvailable()) .explicit else .no_uring,
            },
            .auto => {},
        }
        if (resident >= warm_resident) return .{ .mode = .mmap, .reason = .cached };
        if (builtin.target.os.tag != .linux) return .{ .mode = .mmap, .reason = .not_linux };
        const cold = resident < cold_resident;
        if (cold and !self.cache and uringAvailable()) return .{ .mode = .uring, .reason = .cold_direct };
        const fill = self.cache and cold;
        if (coverage >= wide_scan and uringAvailable()) {
            return .{ .mode = .uring, .reason = if (fill) .page_cache else .cold_buffered };
        }
        if (coverage >= wide_scan) return .{ .mode = .pread, .reason = if (fill) .page_cache else .no_uring };
        return .{ .mode = .pread, .reason = if (fill) .page_cache else .cold_buffered };
    }
};

/// Why `auto` (or an explicit profile) picked a mode. EXPLAIN and the profile summary report it.
pub const Reason = enum(u8) {
    explicit = 0,
    cached = 1,
    cold_buffered = 2,
    no_uring = 3,
    over_budget = 4,
    not_linux = 5,
    remote = 6,
    /// The mapping, because the reader was not in play (descriptors given back, or nothing local to weigh).
    mapping = 7,
    /// Cold planned read, `O_DIRECT` io_uring. Appended so earlier profile traces keep their reason numbers.
    cold_direct = 8,
    /// `--cache` or `"cache": true`: through the page cache, never `O_DIRECT`.
    page_cache = 9,
    /// A write the reader's run refused for memory, run again over the mapping (`write.runWrite`).
    retry_mapped = 10,
    /// A write to a descriptor it cannot restart (stdout, a pipe) under an explicit `--max-memory`.
    unrestartable_output = 11,
    /// A byte copy into a file on its inputs' device: the kernel copies (or shares) the chunks, unread by zpq.
    range_copy = 12,

    pub fn phrase(self: Reason) []const u8 {
        return switch (self) {
            .explicit => "profile asked for this",
            .cached => "cached",
            .cold_buffered => "buffered",
            .no_uring => "io_uring unavailable",
            .over_budget => "row group over the memory budget",
            .not_linux => "not linux",
            .remote => "remote input",
            .mapping => "read through the mapping",
            .cold_direct => "cold, O_DIRECT where the file allows it; --cache reads through the page cache",
            .page_cache => "through the page cache (--cache)",
            .retry_mapped => "the reader's run refused for memory; retried on the mapping",
            .unrestartable_output => "output cannot be restarted under an explicit --max-memory",
            .range_copy => "a byte copy on the inputs' device copies in the kernel, without reading",
        };
    }
};

pub const Choice = struct {
    mode: Mode,
    reason: Reason,

    /// O_DIRECT io_uring: the explicit profile, or a cold planned read. Buffered io_uring is not this.
    pub fn directRead(self: Choice) bool {
        return self.mode == .uring and (self.reason == .explicit or self.reason == .cold_direct);
    }
};

var uring_probe: std.atomic.Value(u8) = .init(0); // 0 unknown, 1 yes, 2 no

/// Whether an io_uring can be set up here: seccomp (containers, sandboxes) or `kernel.io_uring_disabled` can refuse it.
pub fn uringAvailable() bool {
    if (builtin.target.os.tag != .linux) return false;
    switch (uring_probe.load(.monotonic)) {
        1 => return true,
        2 => return false,
        else => {},
    }
    // The reader opens rings of `Config.qd` entries (32). A 2-entry probe can succeed where that ring will not,
    // and EXPLAIN would then name a backend execute does not use.
    var ring = linux.IoUring.init(32, 0) catch {
        uring_probe.store(2, .monotonic);
        return false;
    };
    ring.deinit();
    uring_probe.store(1, .monotonic);
    return true;
}

// Not `linux.clock_gettime`: its vDSO path does not compile for a target that is not Linux, and this file is reached
// there (the engine plans a reader, then chooses `mmap`).
