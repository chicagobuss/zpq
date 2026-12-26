//! Reads a mapped scan's planned column chunks ahead of its workers.
//!
//! A scan over the plain mapping (the cut-steered shapes, which make several passes over the same pages, or any
//! input the local-I/O choice leaves mapped) otherwise reads each chunk when a worker decodes it: one synchronous
//! fault and its read-around at a time per worker, so a cold scan runs at a queue depth of about its worker count
//! and decoders wait on the disk. Here a worker that claims a work item advises the chunks the next items of the
//! same pass will decode (`POSIX_FADV_WILLNEED` through the file's descriptor), so their pages arrive while it
//! decodes.
//!
//! Bounded on every side, from run-time facts only:
//! - what: the chunks of the columns this pass decodes for each item, nothing between them but the pages a chunk's
//!   first and last bytes share with its neighbours (advice is page-granular, and a fault there reads the same page).
//!   A column the decode reads behind the filter's gate (`gated`: a payload column, or a filter column read only at
//!   the survivors of the conjuncts before it) follows what those conjuncts keep: its own reader advises just the
//!   pages its gate keeps, once that gate is decided (`consumer/plan.zig` `adviseGated`), and here it is advised whole
//!   only while the latest such reader found its gate keeping every page (`kept`). A gated column whose pages are
//!   skipped is never advised ahead of the survivors that skip them;
//! - how far: a few items per worker ahead of the latest claim, paced by the claims (each moves the cursor by about
//!   one item; a pass's first advance instead covers its first claims at once, one item per worker and one, see
//!   "when"),
//!   and a hard cap on the bytes advised and not yet claimed: the caller's window (`Config`: within what
//!   one of the device's hardware queues holds), or what the query's ledger has free when it is less, whichever is
//!   smaller each time it advances. The cap holds within an item too: a cursor advises an item block by block and
//!   stops at the cap mid-chunk, the rest left to the next claim or to demand faults. A cap below one page advises
//!   nothing. Advice never waits for room: it is optional, and a fault reads what it declined;
//! - how: in blocks of the device's read-ahead (`Config.block`): one advice call reads no more than that;
//! - who: one caller at a time (the others go on decoding): several advising callers contend on the page cache;
//! - when: only once workers run, from their claims, and only for pages not already resident (`cachestat`): a hot
//!   scan issues no reads and makes no advice, and pages a worker's fault already has in flight count as resident.
//!   Nothing is advised before the workers start: a serial walk over the first items ahead of them delayed every
//!   worker's start (by about 10 ms at 32 workers). The pass's first claim instead advises from its first item, the
//!   claimed ones too, through the items the workers' first claims take (one each, and one), within the cap, while
//!   the other workers start; the claimed items' bytes are given back at the next advance. Left to their own faults,
//!   the first claims read their items one read-around at a time: on a cold 29-row-group scan with 16 workers and a
//!   128 KiB device read-ahead, majflt rose from about 220-280 to about 366 and the scan took about 15% longer.
//!   (0.5.2 reached the fast case only some of the time: a 0.5.2-era build with its THP gate's file reads turned off,
//!   `ZPQ_HUGEPAGE=off`, ran slow every time. The likely mechanism, not measured directly, is that the gate's stall
//!   let this advice get ahead of the decoders.) The burst stops at those first claims, not at the lookahead: it runs
//!   before any gated reader has said whether its gate keeps every page (`kept`), so it advises only the ungated
//!   columns, and items it passes are never revisited. Run through the lookahead, a selective filter's scan (29 row
//!   groups, 16 workers) had the filter column of every row group advised and its payload, which the gate then kept
//!   whole, read for the second wave only as each worker claimed it: about 10-15% slower cold.
//!
//! Residency and advice go through each file's descriptor (`Config.fds`): `cachestat` and `fadvise`, where the
//! mapping's `mincore` and `madvise` also take the address space's lock, which the workers' region maps write. That
//! lock cost 4-6% of a 3 GB cold scan on a many-core host; per call, the two cost about the same. A mapping kept
//! without a descriptor uses the mapping's calls.
//!
//! What a claim releases: the bytes advised for every item up to it, which a worker is decoding or has decoded.
//! Advice changes when pages arrive, never what is decoded: answers and refusals are those of the mapping.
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
