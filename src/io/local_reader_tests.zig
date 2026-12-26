const std = @import("std");
const builtin = @import("builtin");
const ac = @import("local_reader.zig");
const Mode = ac.Mode;
const Policy = ac.Policy;
const testing = std.testing;
const uringAvailable = ac.uringAvailable;
const Reason = ac.Reason;
const Choice = ac.Choice;
test "auto maps a warm file, buffers a partly warm one, and reads a cold one direct" {
    const auto: Policy = .{};
    const pinned: Policy = .{ .profile = .pread };
    try testing.expectEqual(Mode.pread, pinned.choose(0, 1).mode);
    try testing.expectEqual(Reason.explicit, pinned.choose(0, 1).reason);
    const asked: Policy = .{ .profile = .uring };
    if (uringAvailable()) {
        const direct = asked.choose(0, 0.1);
        try testing.expectEqual(Mode.uring, direct.mode);
        try testing.expect(direct.directRead());
    }
    const hot = auto.choose(Policy.warm_resident, 1);
    try testing.expectEqual(Mode.mmap, hot.mode);
    try testing.expectEqual(Reason.cached, hot.reason);
    try testing.expect(!hot.directRead());
    if (builtin.target.os.tag != .linux) return;
    if (uringAvailable()) {
        const cold_wide = auto.choose(0, 0.9);
        try testing.expectEqual(Mode.uring, cold_wide.mode);
        try testing.expectEqual(Reason.cold_direct, cold_wide.reason);
        try testing.expect(cold_wide.directRead());
        try testing.expectEqualStrings(
            "cold, O_DIRECT where the file allows it; --cache reads through the page cache",
            cold_wide.reason.phrase(),
        );
        const cold_narrow = auto.choose(Policy.cold_resident - 0.01, 0.1);
        try testing.expectEqual(Mode.uring, cold_narrow.mode);
        try testing.expect(cold_narrow.directRead());
        const warm_wide = auto.choose(0.5, 0.9);
        try testing.expectEqual(Mode.uring, warm_wide.mode);
        try testing.expectEqual(Reason.cold_buffered, warm_wide.reason);
        try testing.expect(!warm_wide.directRead());
    } else {
        try testing.expectEqual(Mode.pread, auto.choose(0, 0.9).mode);
        try testing.expectEqual(Reason.no_uring, auto.choose(0, 0.9).reason);
        try testing.expect(!auto.choose(0, 0.9).directRead());
    }
    const warm_narrow = auto.choose(Policy.cold_resident, 0.2);
    try testing.expectEqual(Mode.pread, warm_narrow.mode);
    try testing.expectEqual(Reason.cold_buffered, warm_narrow.reason);
    try testing.expect(!warm_narrow.directRead());
}

test "--cache reads through the page cache and never O_DIRECT" {
    const cache: Policy = .{ .cache = true };
    const wide = cache.choose(0, 0.9);
    const narrow = cache.choose(0, 0.1);
    try testing.expect(!wide.directRead());
    try testing.expect(!narrow.directRead());
    try testing.expectEqualStrings("through the page cache (--cache)", Reason.page_cache.phrase());
    if (builtin.target.os.tag == .linux) {
        try testing.expectEqual(Reason.page_cache, wide.reason);
        try testing.expectEqual(Reason.page_cache, narrow.reason);
        try testing.expectEqual(if (uringAvailable()) Mode.uring else Mode.pread, wide.mode);
        try testing.expectEqual(Mode.pread, narrow.mode);
    } else {
        // Off Linux `auto` always maps, and a mapping reads through the page cache.
        for ([_]Choice{ wide, narrow }) |choice| try testing.expectEqual(Choice{ .mode = .mmap, .reason = .not_linux }, choice);
    }
    const hot = cache.choose(Policy.warm_resident, 1);
    try testing.expectEqual(Mode.mmap, hot.mode);
    try testing.expectEqual(Reason.cached, hot.reason);
    const asked: Policy = .{ .profile = .uring, .cache = true };
    try testing.expect(!asked.choose(0, 1).directRead());
    try testing.expectEqual(Reason.page_cache, asked.choose(0, 1).reason);
}
