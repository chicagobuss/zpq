//! The query's local inputs: one descriptor, mapping and footer per file identity, however many paths and bindings
//! name it. Binding never opens a file: it asks `identity` and reads schemas through `meta`. Every pass borrows the
//! same descriptor. The query owns them all until it ends, and checks they are intact before an answer leaves.

const std = @import("std");
const local_fs = @import("../../local_fs.zig");
const schema = @import("../../core/schema.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const plan = @import("plan.zig");

/// One file identity of this query: one per file stamp.
pub const Id = plan.Source;

pub const File = struct { path: []const u8, mapped: local_fs.Mapped, meta: schema.FileMetaData };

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
        // As `frontend.expandGlob` reads a table: a `*` lists files and `s3://` is not this disk. A relation here is
        // one local file, so the query declines such a table before anything is opened.
        const listed = std.mem.indexOfScalar(u8, path, '*') != null;
        if (listed or std.mem.startsWith(u8, path, "s3://")) return error.NotOneLocalFile;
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
