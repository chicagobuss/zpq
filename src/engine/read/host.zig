//! What a reader needs of the machine it runs on: its files and its network. WASI has neither, and there a query reads
//! only what its caller holds in memory.
const builtin = @import("builtin");
const std = @import("std");

pub const has_host = builtin.os.tag != .wasi;

pub const Address = if (has_host) @import("object.zig").Address else struct {
    public: []const u8 = "",
    open: []const u8 = "",

    pub fn of(path: []const u8) @This() {
        return .{ .public = path, .open = path };
    }
};
pub const Transport = if (has_host) @import("object.zig").Transport else struct {
    input_format: @import("snapshot.zig").InputFormat = .auto,
    room: usize = 0,
    request: usize = 0,
    profiler: ?*@import("../../profile.zig").Profiler = null,

    pub fn of(_: ?*anyopaque) !*@This() {
        return error.UnsupportedSource;
    }
    // Nobody has one of these to ask.
    pub fn atOnce(_: *const @This()) usize {
        unreachable;
    }
    pub fn saysAtOnce(_: *const @This()) bool {
        unreachable;
    }
    pub fn window(_: *const @This()) ?usize {
        unreachable;
    }
    pub fn memory(_: *const @This()) usize {
        unreachable;
    }
};
pub const Object = if (has_host) @import("object.zig").Object else struct {
    len: usize = 0,
    pub fn open(_: *Transport, _: Address, _: []const u8, _: usize, _: ?@import("tail_cache.zig").Endings.Kept) !@This() {
        return error.UnsupportedSource;
    }
    pub fn fetch(_: @This(), _: std.mem.Allocator, _: usize, _: []u8) ![]const u8 {
        return error.UnsupportedSource;
    }
    pub fn keep(_: @This(), _: *const Transport, _: u64, _: []const u8) void {}
    pub fn room(_: @This(), _: *const Transport, _: u64) usize {
        return 0;
    }
    pub fn isKept(_: @This(), _: *const Transport, _: u64, _: usize) bool {
        return false;
    }
    pub fn recall(_: @This(), _: *const Transport, _: u64, _: []u8) bool {
        return false;
    }
};
pub const Ahead = if (has_host) @import("ahead.zig").Ahead else struct {
    brief: std.mem.Allocator,
    pub const Wanted = struct {
        address: Address,
        known: ?struct { version: []const u8, len: usize, footer_len: usize },
        here: bool,
    };
    pub const End = struct {
        pub fn footer(_: End) []const u8 {
            return &.{};
        }
        pub fn len(_: End) usize {
            return 0;
        }
        pub fn deinit(_: End) void {}
    };
    pub fn start(_: *@This(), _: *Transport, _: ?*@import("tail_cache.zig").Endings, _: []const Wanted) !void {
        return error.UnsupportedSource;
    }
    pub fn take(_: *@This(), _: usize) !?End {
        return error.UnsupportedSource;
    }
    pub fn deinit(_: *@This()) void {}
};
pub const Fs = if (has_host) @import("../../local_fs.zig") else struct {
    pub const Stamp = struct {
        dev: u64 = 0,
        ino: u64 = 0,
        size: u64 = 0,
        mtime_sec: i64 = 0,
        mtime_nsec: u32 = 0,
    };
    pub const Mapped = struct {
        bytes: []const u8,
        stamp: Stamp = .{},
        fd: ?i32 = null,
        pub fn intact(_: Mapped, _: []const u8) !void {}
        pub fn unmap(_: Mapped) void {}
    };
    pub fn mapFile(_: []const u8) anyerror!Mapped {
        return error.UnsupportedSource;
    }
    pub fn pathStamp(_: []const u8) anyerror!Stamp {
        return error.UnsupportedSource;
    }
};
