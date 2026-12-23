//! The query's local inputs: one descriptor, mapping and footer per file identity, however many paths and bindings
//! name it. Binding never opens a file: it asks `identity` and reads schemas through `meta`. Every pass borrows the
//! same descriptor. The query owns them all until it ends, and checks they are intact before an answer leaves.

const std = @import("std");
const local_fs = @import("../../local_fs.zig");
const schema = @import("../../core/schema.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const frontend = @import("../../frontend.zig");
const column_types = @import("../../core/parquet/column_types.zig");
const plan = @import("plan.zig");

/// One file identity of this query: one per file stamp.
pub const Id = plan.Source;

pub const File = struct { path: []const u8, mapped: local_fs.Mapped, meta: schema.FileMetaData };

/// A match is a scan arm even if two paths name the same underlying file.
pub fn expand(a: std.mem.Allocator, files: plan.Sources, pattern: []const u8) ![]plan.Arm {
    if (@import("../../core/remote_url.zig").isRemoteUrl(pattern)) return error.NotOneLocalFile;
    const paths: []const []const u8 = if (std.mem.indexOfScalar(u8, pattern, '*') == null)
        &.{pattern}
    else listing: {
        var io: std.Io.Threaded = .init_single_threaded;
        defer io.deinit();
        break :listing frontend.expandGlob(a, io.io(), pattern, .empty, null) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.NotOneLocalFile,
        };
    };
    if (paths.len == 0) return error.NotOneLocalFile;
    const arms = try a.alloc(plan.Arm, paths.len);
    for (paths, arms) |path, *arm| {
        arm.* = .{ .path = path, .source = try files.identity(path), .values = &.{}, .filter = null };
    }
    return arms;
}

/// Join inputs line up by position. Settle copies of their footers: another binding of the same identity
/// can have a different set of peers. As in ParquetSource, only the leaves used here must agree in type.
pub fn settledMeta(
    a: std.mem.Allocator,
    files: plan.Sources,
    arms: []plan.Arm,
    values: []const plan.Value,
) !*const schema.FileMetaData {
    const first = files.meta(arms[0].source);
    if (arms.len == 1) return first;
    const raw = try a.alloc(schema.FileMetaData, arms.len);
    const paths = try a.alloc(struct { name: []const u8 }, arms.len);
    for (arms, raw, paths) |arm, *m, *path| {
        m.* = files.meta(arm.source).*;
        path.* = .{ .name = arm.path };
        if (metadata.schemaMismatch(first.schema.items, m.schema.items, .values) != null)
            return error.IncompatibleLayout;
    }
    const metas = try column_types.settle(a, raw);
    const need = try a.alloc(bool, metadata.leafCount(first));
    @memset(need, false);
    for (values) |value| need[value.leaf] = true;
    try column_types.refuse(metas, .{ .any = need, .values = need }, paths, null);
    for (arms, raw, metas) |*arm, *from, *m| {
        if (m.schema.items.ptr != from.schema.items.ptr) arm.settled = m;
    }
    return &metas[0];
}

pub const Sources = struct {
    /// Outlives every `Id` handed out; footers and the path index are allocated here.
    arena: std.mem.Allocator,
    list: std.ArrayList(*const File) = .empty,
    paths: std.StringHashMapUnmanaged(Id) = .empty,
    /// One of each per identity: the tests hold the route to that through these.
    file_opens: usize = 0,
    footer_reads: usize = 0,

    pub fn deinit(s: *Sources) void {
        for (s.list.items) |f| f.mapped.unmap();
    }

    /// The identity `path` names now. A second spelling of a file already held opens nothing.
    pub fn identity(s: *Sources, path: []const u8) !Id {
        // A single-file request (including a CTE arm) must never open a pattern as a literal path.
        const listed = std.mem.indexOfScalar(u8, path, '*') != null;
        if (listed or @import("../../core/remote_url.zig").isRemoteUrl(path)) return error.NotOneLocalFile;
        if (s.paths.get(path)) |id| return id;
        const stamp = try local_fs.pathStamp(path);
        for (s.list.items, 0..) |f, i| if (std.meta.eql(f.mapped.stamp, stamp)) {
            const id: Id = @fromBackingInt(@intCast(i));
            try s.paths.put(s.arena, path, id);
            return id;
        };
        const mapped = try local_fs.mapFile(path);
        errdefer mapped.unmap();
        s.file_opens += 1;
        if (!std.meta.eql(mapped.stamp, stamp)) return error.InputChanged;
        // A process short of descriptors maps the file and gives its descriptor back (`local_fs.Mapped.fd`). The
        // file is as valid as ever; this route reads through the descriptor, so it refuses by name.
        if (mapped.fd == null) return error.FileDescriptorsShort;
        const id: Id = @fromBackingInt(std.math.cast(u16, s.list.items.len) orelse return error.TooManyInputs);
        try s.list.ensureUnusedCapacity(s.arena, 1);
        try s.paths.ensureUnusedCapacity(s.arena, 1);
        const held = try s.arena.create(File);
        held.* = .{ .path = path, .mapped = mapped, .meta = try metadata.open(s.arena, mapped.bytes) };
        s.footer_reads += 1;
        s.list.appendAssumeCapacity(held);
        s.paths.putAssumeCapacity(path, id);
        return id;
    }

    /// Stable until `deinit`, whatever is opened later.
    pub fn file(s: *const Sources, id: Id) *const File {
        return s.list.items[@backingInt(id)];
    }

    pub fn meta(s: *const Sources, id: Id) *const schema.FileMetaData {
        return &s.file(id).meta;
    }

    /// What binding reads through: it asks for identities and footers, and never opens a file itself.
    pub fn interface(s: *Sources) plan.Sources {
        const Thunk = struct {
            fn self(p: *anyopaque) *Sources {
                return @ptrCast(@alignCast(p));
            }
            fn identity(p: *anyopaque, path: []const u8) anyerror!Id {
                return self(p).identity(path);
            }
            fn meta(p: *anyopaque, id: Id) *const schema.FileMetaData {
                return self(p).meta(id);
            }
            fn opens(p: *anyopaque) usize {
                return self(p).file_opens;
            }
            fn footers(p: *anyopaque) usize {
                return self(p).footer_reads;
            }
        };
        return .{
            .ptr = s,
            .identity_fn = Thunk.identity,
            .meta_fn = Thunk.meta,
            .opens_fn = Thunk.opens,
            .footers_fn = Thunk.footers,
        };
    }

    /// `error.InputChanged` if any held file changed under the query.
    pub fn intact(s: *const Sources) error{InputChanged}!void {
        for (s.list.items) |f| try f.mapped.intact(f.path);
    }
};
