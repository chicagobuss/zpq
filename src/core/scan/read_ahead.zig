//! Linux page-cache residency and read-ahead advice (`cachestat`/`fadvise` via fd, else `mincore`/`madvise`).
const std = @import("std");
/// Whether every page of the `len` bytes at file offset `off` (mapped at page-aligned `addr`) is in the page cache:
/// `cachestat` through `fd`, else `mincore` on the mapping (no descriptor, or a kernel before 6.5).
pub fn cached(fd: i32, off: usize, addr: usize, len: usize, page: usize) bool {
    if (fd >= 0) {
        const linux = std.os.linux;
        const range: linux.cache_stat_range = .{ .off = off, .len = len };
        var cs: linux.cache_stat = undefined;
        if (linux.errno(linux.cachestat(fd, &range, &cs, 0)) == .SUCCESS) return cs.cache * page >= len;
    }
    return allResident(addr, len, page);
}

/// Advise the `len` bytes at file offset `off` (mapped at `addr`): `fadvise` through `fd`, else `madvise`. Advisory
/// only: a refusal keeps the ordinary fault path.
pub fn willNeed(fd: i32, off: usize, addr: usize, len: usize) void {
    const linux = std.os.linux;
    if (fd >= 0 and linux.errno(linux.fadvise(fd, @intCast(off), @intCast(len), linux.POSIX_FADV.WILLNEED)) == .SUCCESS)
        return;
    _ = linux.madvise(@ptrFromInt(addr), len, linux.MADV.WILLNEED);
}

/// Whether every page of the `len` bytes at `addr` (page-aligned) is in the page cache. A failed `mincore` says no.
fn allResident(addr: usize, len: usize, page: usize) bool {
    var vec: [256]u8 = undefined;
    var at = addr;
    const end = addr + len;
    while (at < end) {
        const n = @min(vec.len, (end - at + page - 1) / page);
        const rc = std.os.linux.mincore(@ptrFromInt(at), n * page, &vec);
        if (std.os.linux.errno(rc) != .SUCCESS) return false;
        for (vec[0..n]) |v| if (v & 1 == 0) return false;
        at += n * page;
    }
    return true;
}
