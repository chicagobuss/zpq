//! Local files as a store has them, for a list that names files of both kinds. A list of local files alone is mapped
//! instead (local.zig).
const std = @import("std");
const local = @import("local.zig");
const store = @import("object.zig");
const A = std.mem.Allocator;

pub const Object = struct {
    path: []const u8,

    /// Whether a name is a local file's isn't said by the name. One that no other store owns is.
    pub fn owns(_: []const u8) bool {
        return false;
    }

    pub fn publicName(path: []const u8) []const u8 {
        return path;
    }

    pub fn open(_: *store.Transport, addr: store.Address) !Object {
        return .{ .path = addr.open };
    }

    /// Everything that is lent by a mapping ends with it, so this copies.
    pub fn get(o: Object, a: A, range: store.Range, version: ?[]const u8, into: []const []u8) !store.Part {
        const file = local.map(o.path, version) catch |err| return switch (err) {
            error.OutOfMemory, error.SourceChanged => err,
            error.EmptyFile => error.TooSmall,
            error.NameTooLong => error.PathTooLong,
            else => error.OpenFailed,
        };
        defer file.unmap();
        const total = file.bytes.len;
        const start, const len = switch (range) {
            .last => |n| .{ total -| n, @min(n, total) },
            .span => |r| .{ r.start, r.len },
        };
        if (start > total or len > total - start) return error.BadRange;
        var bytes: []const u8 = &.{};
        if (into.len == 0) {
            const own = try a.alloc(u8, len);
            @memcpy(own, file.bytes[start..][0..len]);
            bytes = own;
        } else {
            var want: usize = 0;
            for (into) |buf| want +|= buf.len;
            if (want != len) return error.BadRange;
            var at = start;
            for (into) |buf| {
                @memcpy(buf, file.bytes[at..][0..buf.len]);
                at += buf.len;
            }
            if (into.len == 1) bytes = into[0];
        }
        file.intact(o.path) catch return error.SourceChanged;
        return .{
            .bytes = bytes,
            .len = len,
            .start = start,
            .total = total,
            .version = try a.dupe(u8, &local.version(file.stamp)),
        };
    }

    pub fn lastOf(_: Object, n: usize, len: usize) usize {
        return @min(n, len);
    }

    /// Nobody keeps the end of a local file from one query to the next.
    pub fn newer(o: Object, a: A, n: usize, _: []const u8, _: usize) !?store.Part {
        return try o.get(a, .{ .last = n }, null, &.{});
    }

    pub fn expand(_: *store.Transport, _: A, _: []const u8) ![]const store.Address {
        return error.UnknownStore;
    }

    pub fn literal(_: A, _: []const u8) !store.Address {
        return error.UnknownStore;
    }
};
