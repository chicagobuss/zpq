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

    pub fn of(_: ?*anyopaque) !*@This() {
        return error.UnsupportedSource;
    }
    pub fn keptFooter(_: *@This(), _: std.mem.Allocator, _: Address, _: []const u8) !?[]const u8 {
        return error.UnsupportedSource;
    }
    pub fn dropFooter(_: *@This(), _: Address, _: []const u8) !void {
        return error.UnsupportedSource;
    }
};
pub const Object = if (has_host) @import("object.zig").Object else struct {
    len: usize = 0,
    pub fn reopen(_: *Transport, _: Address, _: []const u8, _: usize, _: ?[]const u8) !@This() {
        return error.UnsupportedSource;
    }
    pub fn fetch(_: @This(), _: std.mem.Allocator, _: usize, _: []u8) ![]const u8 {
        return error.UnsupportedSource;
    }
};
pub const Fs = if (has_host) @import("../../local_fs.zig") else struct {
    pub const Stamp = struct {
        dev: u64 = 0,
        ino: u64 = 0,
        size: u64 = 0,
        mtime_sec: i64 = 0,
        mtime_nsec: u64 = 0,
    };
    pub const Mapped = struct {
        bytes: []const u8,
        stamp: Stamp = .{},
        pub fn intact(_: Mapped, _: []const u8) !void {}
        pub fn unmap(_: Mapped) void {}
    };
    pub fn mapFile(_: []const u8) anyerror!Mapped {
        return error.UnsupportedSource;
    }
};
