const std = @import("std");

const Step = union(enum) {
    lit: []const u8,
    opt: []const u8,
    save: u32,
    /// `stop`: the one byte the class excludes, when it excludes exactly one (`[^/]`), searched for by vector.
    run: struct { member: *const [256]bool, min: u32, stop: ?u8 },
    /// `.*` up to `$`.
    rest: struct { dot_nl: bool },
    end,
};

/// Each optional literal can be there or not, so a text is walked through at most 16 times. More of them are left to
/// the general engine.
const max_optional = 4;

/// Anchored literals and greedy optional literals, one byte-compatible class run, and a final `.*$`.
/// It finds what the general engine finds, with the same groups.
pub const Plan = struct {
    steps: []const Step,

    pub fn compile(arena: std.mem.Allocator, re: anytype) !?Plan {
        if (!re.anchored) return null;
        const insts = re.insts;
        var steps: std.ArrayList(Step) = .empty;
        var lit: std.ArrayList(u8) = .empty;
        var pc: usize = 0;
        var saw_end = false;
        var saw_rest = false;
        var saw_run = false;
        var optional: usize = 0;
        while (pc < insts.len) {
            const inst = insts[pc];
            if (saw_end and inst != .save and inst != .match) return null;
            if (saw_rest and inst != .save and inst != .assert and inst != .match) return null;
            switch (inst) {
                .char => |cp| {
                    var b: [4]u8 = undefined;
                    const n = std.unicode.utf8Encode(cp, &b) catch return null;
                    try lit.appendSlice(arena, b[0..n]);
                    pc += 1;
                    continue;
                },
                else => {},
            }
            if (lit.items.len > 0) {
                try steps.append(arena, .{ .lit = try arena.dupe(u8, lit.items) });
                lit.clearRetainingCapacity();
            }
            switch (inst) {
                .char => unreachable,
                .save => |s| {
                    try steps.append(arena, .{ .save = s });
                    pc += 1;
                },
                .assert => |a| switch (a) {
                    .begin_text => {
                        if (pc != 1) return null;
                        pc += 1;
                    },
                    .end_text => {
                        try steps.append(arena, .end);
                        saw_end = true;
                        pc += 1;
                    },
                    else => return null,
                },
                .split => |to| {
                    // A greedy `?` of literal characters: split(body, join), body all chars up to join.
                    if (to[0] != pc + 1 or to[1] <= pc + 1 or optional == max_optional) return null;
                    optional += 1;
                    var body: std.ArrayList(u8) = .empty;
                    for (insts[pc + 1 .. to[1]]) |b| switch (b) {
                        .char => |cp| {
                            var buf: [4]u8 = undefined;
                            const n = std.unicode.utf8Encode(cp, &buf) catch return null;
                            try body.appendSlice(arena, buf[0..n]);
                        },
                        else => return null,
                    };
                    try steps.append(arena, .{ .opt = body.items });
                    pc = to[1];
                },
                .class => |k| {
                    if (saw_run) return null;
                    saw_run = true;
                    // `C+` compiles to `C; run(C)`; a lone `C` is not taken.
                    // Each copy of the class has its own entry: compare what they hold.
                    if (pc + 1 >= insts.len or insts[pc + 1] != .run) return null;
                    const a = &re.classes[k];
                    const b = &re.classes[insts[pc + 1].run.class];
                    if (!std.mem.eql(u64, &a.ascii, &b.ascii) or a.ranges.len != b.ranges.len) return null;
                    for (a.ranges, b.ranges) |x, y| if (x.lo != y.lo or x.hi != y.hi) return null;
                    try steps.append(arena, .{ .run = .{
                        .member = try byteTable(arena, &re.classes[k]) orelse return null,
                        .min = 1,
                        .stop = onlyStop(re.classes[k]),
                    } });
                    pc = insts[pc + 1].run.exit;
                },
                .run => |r| {
                    if (saw_run) return null;
                    saw_run = true;
                    try steps.append(arena, .{ .run = .{
                        .member = try byteTable(arena, &re.classes[r.class]) orelse return null,
                        .min = 0,
                        .stop = onlyStop(re.classes[r.class]),
                    } });
                    pc = r.exit;
                },
                .rest => |r| {
                    if (saw_rest) return null;
                    saw_rest = true;
                    try steps.append(arena, .{ .rest = .{ .dot_nl = r.dot_nl } });
                    pc = r.exit;
                },
                .jmp => return null,
                .match => {
                    if (pc != insts.len - 1) return null;
                    break;
                },
            }
        }
        // Every run must be possessive: next consuming step a literal its class excludes, `.*$`, or the end.
        for (steps.items, 0..) |st, i| if (st == .run) {
            var j = i + 1;
            while (j < steps.items.len and steps.items[j] == .save) j += 1;
            if (j == steps.items.len) return null;
            switch (steps.items[j]) {
                .lit => |l| if (st.run.member[l[0]]) return null,
                .rest, .end => {},
                else => return null,
            }
        };
        if (!saw_end or !saw_rest) return null;
        return .{ .steps = steps.items };
    }

    /// The single byte a class leaves out, when it takes every other code point.
    fn onlyStop(c: anytype) ?u8 {
        if (!(c.ranges.len == 1 and c.ranges[0].lo == 0x80 and c.ranges[0].hi == 0x10FFFF)) return null;
        const out0 = ~c.ascii[0];
        const out1 = ~c.ascii[1];
        if (@as(usize, @popCount(out0)) + @as(usize, @popCount(out1)) != 1) return null;
        return if (out0 != 0) @intCast(@ctz(out0)) else @intCast(64 + @ctz(out1));
    }

    /// Byte membership of a class that decides every non-ASCII code point alike; null otherwise.
    fn byteTable(arena: std.mem.Allocator, c: anytype) !?*const [256]bool {
        const all_high = c.ranges.len == 1 and c.ranges[0].lo == 0x80 and c.ranges[0].hi == 0x10FFFF;
        if (!all_high and c.ranges.len != 0) return null;
        const t = try arena.create([256]bool);
        for (t, 0..) |*m, b| m.* = if (b < 0x80) (c.ascii[b >> 6] >> @intCast(b & 63)) & 1 != 0 else all_high;
        return t;
    }

    /// Whether the pattern matches. Then the match is the entire text, also for a global replace. A step looks at no
    /// more than its own part of the text, so most texts that don't match are refused by the first literal.
    pub fn find(plan: *const Plan, text: []const u8, caps: []?usize) bool {
        @memset(caps, null);
        // The optional literals that were there. If a later step fails, the last of them is left out instead.
        var taken: [max_optional]struct { step: usize, pos: usize } = undefined;
        var n: usize = 0;
        var pos: usize = 0;
        var i: usize = 0;
        while (i < plan.steps.len) : (i += 1) {
            const passed = switch (plan.steps[i]) {
                .lit => |lit| lit: {
                    if (!std.mem.startsWith(u8, text[pos..], lit)) break :lit false;
                    pos += lit.len;
                    break :lit true;
                },
                .opt => |lit| opt: {
                    if (std.mem.startsWith(u8, text[pos..], lit)) {
                        taken[n] = .{ .step = i, .pos = pos };
                        n += 1;
                        pos += lit.len;
                    }
                    break :opt true;
                },
                .save => |slot| save: {
                    caps[slot] = pos;
                    break :save true;
                },
                .run => |r| run: {
                    const start = pos;
                    if (r.stop) |byte| {
                        pos = std.mem.indexOfScalarPos(u8, text, pos, byte) orelse text.len;
                    } else while (pos < text.len and r.member[text[pos]]) pos += 1;
                    // No class has a byte that isn't UTF-8. The run would end before it, and nothing that can follow a
                    // run takes it either.
                    break :run pos - start >= r.min and (!r.member[0x80] or isUtf8(text[start..pos], true));
                },
                .rest => |r| rest: {
                    const start = pos;
                    pos = text.len;
                    break :rest isUtf8(text[start..], r.dot_nl);
                },
                .end => pos == text.len,
            };
            if (passed) continue;
            if (n == 0) return false;
            n -= 1;
            i = taken[n].step;
            pos = taken[n].pos;
        }
        return true;
    }
};

/// Whether all of `text` is valid UTF-8, and without a `\n` unless `newlines` allows them. Every byte of a block is
/// looked at at once: a first byte says how many of the next ones have to continue it, and no others may.
fn isUtf8(text: []const u8, newlines: bool) bool {
    const width = @bitSizeOf(u32);
    const V = @Vector(width, u8);
    const Bits = u32;
    const in = struct {
        fn all(b: u8) V {
            return @splat(b);
        }
        fn bits(b: @Vector(width, bool)) u64 {
            return @as(Bits, @bitCast(b));
        }
    };
    // Of the bytes from this block on: those that have to continue a character, and those among them that may only be
    // in one half, since a longer form of a short character, a surrogate or one past U+10FFFF would begin like that.
    var more: u64 = 0;
    var from_a0: u64 = 0;
    var below_a0: u64 = 0;
    var from_90: u64 = 0;
    var below_90: u64 = 0;
    var at: usize = 0;
    while (at < text.len) : (at += width) {
        const v: V = if (text.len - at >= width) text[at..][0..width].* else last: {
            var some: [width]u8 = @splat(0);
            @memcpy(some[0 .. text.len - at], text[at..]);
            break :last some;
        };
        if (!newlines and @reduce(.Or, v == in.all('\n'))) return false;
        if (@reduce(.Or, v) < 0x80) {
            if (more != 0) return false;
            continue;
        }
        const first = in.bits(v >= in.all(0xC0));
        const three = in.bits(v >= in.all(0xE0));
        const four = in.bits(v >= in.all(0xF0));
        more |= first << 1 | three << 2 | four << 3;
        if (@as(Bits, @truncate(more)) != in.bits(v >= in.all(0x80)) & ~first) return false;
        if (@reduce(.Or, v == in.all(0xC0)) or @reduce(.Or, v == in.all(0xC1)) or @reduce(.Or, v > in.all(0xF4)))
            return false;
        if (three | from_a0 | below_a0 | from_90 | below_90 != 0) {
            from_a0 |= in.bits(v == in.all(0xE0)) << 1;
            below_a0 |= in.bits(v == in.all(0xED)) << 1;
            from_90 |= in.bits(v == in.all(0xF0)) << 1;
            below_90 |= in.bits(v == in.all(0xF4)) << 1;
            const high = in.bits(v >= in.all(0xA0));
            const middle = in.bits(v >= in.all(0x90));
            const outside = (from_a0 & ~high) | (below_a0 & high) | (from_90 & ~middle) | (below_90 & middle);
            if (@as(Bits, @truncate(outside)) != 0) return false;
            from_a0 >>= width;
            below_a0 >>= width;
            from_90 >>= width;
            below_90 >>= width;
        }
        more >>= width;
    }
    return more == 0;
}

test "regexp: what a run and `.*` take is UTF-8, as the standard library has it" {
    const parts = [_][]const u8{
        "a",                "\x7f",             "\x80",             "\xbf",             "\xc0\x80",
        "\xc1\xbf",         "\xc2\x80",         "\xdf\xbf",         "\xe0\x9f\xbf",     "\xe0\xa0\x80",
        "\xed\x9f\xbf",     "\xed\xa0\x80",     "\xef\xbf\xbf",     "\xf0\x8f\xbf\xbf", "\xf0\x90\x80\x80",
        "\xf4\x8f\xbf\xbf", "\xf4\x90\x80\x80", "\xf5\x80\x80\x80", "\xff",             "\xd0",
        "\xe2\x82",         "\xf0\x9f\x98",
    };
    // Each wherever it can lie across the end of a block, and at the end of the text, between two that are fine.
    for (parts) |part| for (parts) |other| for (0..70) |before| for ([_]usize{ 0, 1, 40 }) |after| {
        var buffer: [128]u8 = undefined;
        var text: std.ArrayList(u8) = .initBuffer(&buffer);
        text.appendNTimesAssumeCapacity('x', before);
        text.appendSliceAssumeCapacity(part);
        text.appendSliceAssumeCapacity(other);
        text.appendNTimesAssumeCapacity('x', after);
        errdefer std.debug.print("{x}\n", .{text.items});
        try std.testing.expectEqual(std.unicode.utf8ValidateSlice(text.items), isUtf8(text.items, false));
        text.items[before / 2] = '\n';
        try std.testing.expect(!isUtf8(text.items, false));
        try std.testing.expectEqual(std.unicode.utf8ValidateSlice(text.items), isUtf8(text.items, true));
    };
}
