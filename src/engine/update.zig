//! `UPDATE 'file.parquet' SET col = literal [, ...] WHERE predicate`: the matching rows' values set by rewriting only
//! the data pages that hold them (`page_edit`), everything else range-copied from the file (shared on a filesystem
//! that clones blocks). A rewritten page keeps the offsets after it congruent modulo `fastpath.share_block` through
//! a pad in its header, so every later byte stays shareable. Page indexes go after the row groups (every
//! ColumnIndex, then every OffsetIndex), then the Bloom filters, then the footer, rewritten field by field so that
//! nothing zpq does not model is lost (`thrift_patch`). In place, the result is published by an atomic rename over
//! the file; with an output path the file is left as it is.

const std = @import("std");
const schema = @import("../core/schema.zig");
const thrift = @import("../core/thrift.zig");
const metadata = @import("../core/parquet/metadata.zig");
const statistics = @import("../core/parquet/statistics.zig");
const writer_statistics = @import("../core/parquet/writer_statistics.zig");
const decimal_mod = @import("../core/parquet/decimal.zig");
const bloom = @import("../core/parquet/bloom.zig");
const lp = @import("liteparser_c");
const contract = @import("contract.zig");
const ledger = @import("../core/ledger.zig");
const admit = @import("meaning/admit.zig");
const Programs = @import("meaning/programs.zig").Programs;
const read = @import("read.zig");
const snapshot = @import("read/snapshot.zig");
const choose = @import("choose.zig");
const drive = @import("drive.zig");
const work = @import("work.zig");
const resolver = @import("../core/resolver.zig");
const fastpath = @import("../core/writer/fastpath.zig");
const page_edit = @import("../core/writer/page_edit.zig");
const patch = @import("../core/writer/thrift_patch.zig");
const parquet = @import("output/parquet.zig");
const remote = @import("../core/remote_url.zig");
const local_fs = @import("../local_fs.zig");
const OutputPublication = @import("../output_publication.zig").OutputPublication;
const Target = @import("output/file.zig").Target;

const update = @import("meaning/update.zig");

/// The result of an UPDATE query is a stream of file positions and one constant per SET column.
/// The caller keeps the mapping locked until it has published the edits.
pub const Statement = struct {
    pub const starts = update.starts;
    pub const Set = update.Set;
    pub const Filter = @import("meaning/bound_expr.zig").BoundFilter;

    budget: ledger.SharedBudget,
    charged: ledger.Charged,
    arena: std.heap.ArenaAllocator,
    programs: Programs,
    parsed: update.Parsed,
    source: contract.Source,
    where: update.Condition,

    pub fn init(self: *Statement, gpa: std.mem.Allocator, sql: []const u8, policy: Programs.Admit) !bool {
        self.budget = .{ .limit = policy.max_memory orelse std.math.maxInt(usize) };
        self.charged = .{ .child = gpa, .budget = &self.budget };
        self.arena = .init(self.charged.allocator());
        const parse = lp.arena_create_counted(16384, admit.countBlock, &self.charged) orelse
            return self.charged.refusal(error.OutOfMemory);
        self.programs = .{ .arena = self.arena.allocator(), .parse = parse, .report = policy.report };
        errdefer self.deinit();
        self.parsed = (update.parse(&self.programs, sql, policy) catch |err| return self.charged.refusal(err)) orelse {
            self.deinit();
            return false;
        };
        return true;
    }

    pub fn deinit(self: *Statement) void {
        lp.arena_destroy(self.programs.parse);
        self.arena.deinit();
    }

    pub fn describe(self: *Statement, file: []const u8) !void {
        // The caller holds one Parquet file. Its path may have a CSV extension.
        const name = "update.parquet";
        self.source = try read.describeMemory(self.arena.allocator(), self.charged.allocator(), &.{
            .{ .name = name, .bytes = file },
        }, name, .{});
    }

    pub fn bindWhere(self: *Statement, table: update.Resolver) !void {
        self.where = try update.condition(&self.programs, self.source, table, self.parsed.target, self.parsed.where);
    }

    pub fn assignment(self: *Statement, table: update.Resolver, set: Set, col: usize) !?Filter {
        const bound = try update.condition(&self.programs, self.source, table, null, set.assignment.?);
        if (bound.columns.len != 1 or bound.columns[0].index() != col) return null;
        return self.programs.of(bound.id).does.condition;
    }

    pub fn learn(self: *Statement, a: std.mem.Allocator) !contract.Source {
        return read.learn(null, a, self.charged.allocator(), self.source, self.where.columns, null);
    }

    pub fn positions(
        self: *Statement,
        a: std.mem.Allocator,
        source: contract.Source,
        scan_all: bool,
        sink: contract.Sink,
    ) !contract.Summary {
        const facts = source.facts orelse return error.BadMetadata;
        const rows = facts.rows orelse return error.BadMetadata;
        const bound = try update.positions(&self.programs, source, self.where);
        const plan = try choose.choose(a, &bound, &self.programs, .{
            .memory = self.budget.limit,
            .scan_all = scan_all,
        });
        // The reader reports how many groups it skipped only when it collects counters.
        var state: contract.Run = .{ .plan = &plan, .timed = true };
        try drive.run(.{
            .allocator = self.charged.child,
            .parent = &self.budget,
            .open = read.open,
            .start = work.start,
        }, &state, sink);
        state.summary.rows_in = rows;
        return state.summary;
    }
};

pub const Options = struct {
    output: ?[]const u8 = null,
    fsync: bool = true,
    scan_all: bool = false,
    fail: if (@import("builtin").is_test) enum { none, write, directory_sync } else void =
        if (@import("builtin").is_test) .none else {},
};

pub fn run(stmt: *Statement, io: std.Io, options: Options, problem: *Problem) !Summary {
    return runCharged(stmt, io, options, problem) catch |err| return stmt.charged.refusal(err);
}

pub const Summary = struct {
    rows_in: u64 = 0,
    row_groups_pruned: u64 = 0,
    rows_matched: u64 = 0,
    /// Matched rows whose value differed from the one set, over all SET columns.
    values_changed: u64 = 0,
    pages_rewritten: u64 = 0,
    /// Bytes range-copied from the file, and of those the ones the kernel's range copy took.
    copied_bytes: u64 = 0,
    kernel_bytes: u64 = 0,
    /// Zero bytes in the rewritten pages' header pads.
    pad_bytes: u64 = 0,
    bytes_out: u64 = 0,
    /// Nothing changed, so nothing was written.
    unchanged: bool = true,
};

/// Why an UPDATE was refused, for the caller's message.
pub const Problem = struct {
    buf: [512]u8 = undefined,
    len: usize = 0,

    pub fn text(self: *const Problem) []const u8 {
        return self.buf[0..self.len];
    }

    fn badValue(self: *Problem, s: Statement.Set, exact: bool) error{UpdateRefused} {
        if (s.readsColumn())
            self.set("SET {s} takes only a constant value", .{s.column})
        else
            self.set("SET {s}: the value is not one the column's type holds{s}", .{ s.column, if (exact) " exactly" else "" });
        return error.UpdateRefused;
    }

    fn set(self: *Problem, comptime fmt: []const u8, args: anytype) void {
        const written: []const u8 = std.fmt.bufPrint(&self.buf, fmt, args) catch self.buf[0..];
        self.len = written.len;
    }
};

const Assignment = struct {
    col: usize,
    value: page_edit.Value,
    name: []const u8,
};

/// A page replaced in the output: its bytes in the file and what goes there instead.
const Replacement = struct {
    src_off: u64,
    src_len: usize,
    bytes: []const u8,
};

/// What one chunk's edits change about it.
const ChunkEdit = struct {
    rg: usize,
    col: usize,
    assignment: *const Assignment,
    /// The chunk's bytes in the file.
    start: u64,
    len: u64,
    /// Per data page of the chunk (in order), its edit, or null.
    pages: []?page_edit.Edited,
    compressed_delta: i64 = 0,
    uncompressed_delta: i64 = 0,
    null_delta: i64 = 0,
    nan_delta: i64 = 0,
    unencoded_delta: i64 = 0,
    def_hist_delta: []i64,
    replaced_min: bool = false,
    replaced_max: bool = false,
};

/// The reader may split a row group or skip whole groups. Its position column
/// still counts from the start of the file, independently of tile boundaries.
const Matches = struct {
    allocator: std.mem.Allocator,
    sizes: []const usize,
    rows: []std.ArrayList(u32),
    group: usize = 0,
    first: u64 = 0,
    count: u64 = 0,

    fn write(ctx: *anyopaque, offer: contract.Offer) !void {
        const self: *Matches = @ptrCast(@alignCast(ctx));
        const tile = offer.tile;
        const positions = tile.columns[0].data.int[0..tile.len];
        var lane: usize = 0;
        while (lane < tile.len) : (lane += 1) {
            if (!contract.isSet(tile.keep, lane)) continue;
            const pos = std.math.cast(u64, positions[lane]) orelse return error.BadMetadata;
            while (self.group < self.sizes.len) : (self.group += 1) {
                const n = self.sizes[self.group];
                if (pos -| self.first < n) break;
                self.first += n;
            }
            if (self.group == self.sizes.len or pos < self.first) return error.BadMetadata;
            const row = std.math.cast(u32, pos - self.first) orelse return error.Overflow;
            const hits = &self.rows[self.group];
            if (hits.getLastOrNull()) |last| if (row <= last) return error.BadMetadata;
            // When every lane passed, append consecutive rows in one go. A gap or
            // a row group boundary starts a new run, even inside the same tile.
            if (tile.keep.len == 0) {
                const limit = @min(tile.len - lane, self.sizes[self.group] - row);
                var n: usize = 1;
                while (n < limit and positions[lane + n] == pos + n) n += 1;
                if (n - 1 > std.math.maxInt(u32) - row) return error.Overflow;
                const out = try hits.addManyAsSlice(self.allocator, n);
                for (out, 0..) |*v, i| v.* = row + @as(u32, @intCast(i));
                lane += n - 1;
                self.count += n;
            } else {
                try hits.append(self.allocator, row);
                self.count += 1;
            }
        }
    }

    fn commit(_: *anyopaque) !void {}

    fn abort(ctx: *anyopaque) void {
        const self: *Matches = @ptrCast(@alignCast(ctx));
        for (self.rows) |*rows| rows.clearAndFree(self.allocator);
        self.group = 0;
        self.first = 0;
        self.count = 0;
    }
};

fn runCharged(stmt: *Statement, io: std.Io, options: Options, problem: *Problem) !Summary {
    const req = stmt.parsed;
    const gpa = stmt.charged.allocator();
    const a = stmt.arena.allocator();
    var summary: Summary = .{};

    if (remote.isRemoteUrl(req.target) or (options.output != null and remote.isRemoteUrl(options.output.?))) {
        problem.set("UPDATE needs a local file; S3 objects cannot be renamed over", .{});
        return error.UpdateRefused;
    }
    // One UPDATE of a file at a time: a second one waits for no one, it refuses, and once the first has renamed its
    // result over the path the file this one would read is no longer the one there (checked before publishing).
    const lock_fd = local_fs.openRead(req.target) catch |err| {
        if (err == error.FileNotFound and std.mem.indexOfAny(u8, req.target, "*?[") != null) {
            problem.set("UPDATE takes one file, not a pattern: {s}", .{remote.stripQuery(req.target)});
            return error.UpdateRefused;
        }
        return err;
    };
    defer local_fs.close(lock_fd);
    if (@import("builtin").os.tag == .windows) {
        if (!try local_fs.tryWindowsUpdateLock(lock_fd)) {
            problem.set("another UPDATE of {s} is running", .{remote.stripQuery(req.target)});
            return error.UpdateRefused;
        }
    } else {
        if (std.posix.errno(std.posix.system.flock(lock_fd, std.posix.LOCK.EX | std.posix.LOCK.NB)) != .SUCCESS) {
            problem.set("another UPDATE of {s} is running", .{remote.stripQuery(req.target)});
            return error.UpdateRefused;
        }
    }
    var map: ?local_fs.Mapped = try local_fs.mapFile(req.target);
    defer if (map) |m| m.unmap();
    const stamp = map.?.stamp;
    const map_fd = map.?.fd;
    const locked = try local_fs.fdStamp(lock_fd);
    if (locked.dev != stamp.dev or locked.ino != stamp.ino) return error.InputChanged;
    const file: []const u8 = map.?.bytes;
    // Read the locked mapping. Opening the path again could see another file.
    stmt.describe(file) catch |err| {
        if (err == error.EncryptedFile) {
            problem.set("UPDATE of an encrypted file is not supported", .{});
            return error.UpdateRefused;
        }
        return err;
    };

    if (stmt.source.same_path) |same| {
        problem.set("two columns of {s} are both called `{s}`, and UPDATE can't tell them apart", .{ remote.stripQuery(req.target), same.path });
        return error.UpdateRefused;
    }

    const description = snapshot.file(stmt.source, 0).?.format.parquet.meta;
    const table: resolver.SingleTableResolver = .init(description);
    const names = table.resolver();
    try stmt.bindWhere(names);
    const assignments = try bindSets(stmt, names, problem);

    // Read only the columns the condition needs. Release their entries and the plan
    // before opening the full footer for editing. A miss never needs that footer.
    var sink: Matches = undefined;
    {
        var scratch = std.heap.ArenaAllocator.init(gpa);
        defer scratch.deinit();
        const source = try stmt.learn(scratch.allocator());
        const groups = snapshot.file(source, 0).?.format.parquet.footer.?.kept.groups;
        const sizes = try a.alloc(usize, groups.len);
        for (sizes, groups) |*size, group| size.* = try group.count();
        const rows = try a.alloc(std.ArrayList(u32), groups.len);
        @memset(rows, .empty);
        sink = .{ .allocator = gpa, .sizes = sizes, .rows = rows };
        errdefer Matches.abort(&sink);
        const result = try stmt.positions(scratch.allocator(), source, options.scan_all, .{
            .ctx = &sink,
            .mode = .staged,
            .write = Matches.write,
            .commit = Matches.commit,
            .abort = Matches.abort,
        });
        summary.rows_in = result.rows_in;
        summary.rows_matched = sink.count;
        summary.row_groups_pruned = result.row_groups_pruned;
    }
    defer Matches.abort(&sink);
    if (sink.count == 0) return summary;
    const meta = try metadata.open(a, file);
    if (meta.row_groups.items.len != sink.rows.len) return error.BadMetadata;

    // Each matched chunk's pages, edited.
    var replacements: std.ArrayList(Replacement) = .empty;
    var edits: std.ArrayList(ChunkEdit) = .empty;
    for (sink.rows, 0..) |*hits, rgi| {
        defer hits.clearAndFree(gpa);
        const rows = hits.items;
        if (rows.len == 0) continue;
        const rg = &meta.row_groups.items[rgi];
        if (rg.num_rows != sink.sizes[rgi]) return error.BadMetadata;
        for (assignments) |*as| {
            if (try editChunk(a, file, &meta, rg, rgi, as, rows, &replacements, &summary, problem)) |e|
                try edits.append(a, e);
        }
    }
    if (edits.items.len == 0) return summary;
    summary.unchanged = false;

    std.mem.sort(Replacement, replacements.items, {}, struct {
        fn lt(_: void, x: Replacement, y: Replacement) bool {
            return x.src_off < y.src_off;
        }
    }.lt);
    var layout = try Layout.init(a, replacements.items);

    // Everything up to the footer stays where it lies, page indexes and Bloom filters included, overwritten only where
    // an edited chunk's entries changed and at their own length, so all of it stays shared. A chunk one of whose pages
    // grew past its own length is copied whole after it (`Reloc`) instead of moving every byte after it. When an
    // entry cannot be kept at its length, every byte up to the last chunk's end moves instead, and the indexes and
    // filters are written after it.
    const footer_len = std.mem.readInt(u32, file[file.len - 8 ..][0..4], .little);
    const footer_start: u64 = file.len - 8 - footer_len;
    layout.relocs = try relocations(a, edits.items, layout, footer_start);
    const kept = try entriesInPlace(a, file, &meta, edits.items, layout, footer_start);
    if (kept) |extra| {
        const relocs = layout.relocs;
        try replacements.appendSlice(a, extra);
        std.mem.sort(Replacement, replacements.items, {}, struct {
            fn lt(_: void, x: Replacement, y: Replacement) bool {
                return x.src_off < y.src_off;
            }
        }.lt);
        layout = try Layout.init(a, replacements.items);
        layout.relocs = relocs;
    } else layout.relocs = &.{};
    var copy_end: u64 = footer_start;
    if (kept == null) {
        copy_end = 0;
        for (meta.row_groups.items) |rg| for (rg.columns.items) |c| {
            const cm = c.meta_data orelse continue;
            const start: u64 = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
            copy_end = @max(copy_end, start + @as(u64, @intCast(cm.total_compressed_size)));
        };
    }

    var publication: OutputPublication = .{ .fsync = options.fsync };
    defer publication.abort();
    const in_place = if (options.output) |o| local_fs.sameFile(o, req.target) catch false else true;
    _ = try publication.prepare(io, if (in_place) req.target else options.output.?, &.{});
    const out_fd = publication.fd.?;
    const share = if (map_fd) |in_fd| try local_fs.sharesBlocks(in_fd, out_fd) else false;
    var target: Target = .{ .fd = out_fd, .share = share, .seekable = true };
    var destination = target.target();
    if (@import("builtin").is_test) switch (options.fail) {
        .none => {},
        .write => {
            destination.copy_range = null;
            destination.write = struct {
                fn partial(ctx: *anyopaque, bytes: []const u8) !void {
                    const output: *Target = @ptrCast(@alignCast(ctx));
                    try local_fs.writeAll(output.fd, bytes[0..@min(bytes.len, 3)]);
                    return error.NoSpaceLeft;
                }
            }.partial;
        },
        .directory_sync => publication.fail_parent_sync = error.InputOutput,
    };
    var writer = parquet.ParquetSink.initTarget(&.{}, null, destination);
    var out: parquet.SinkOut = .{ .sink = &writer };

    // A moved chunk's old bytes stay where they were, unreferenced, and its replacements go with it.
    try copyWithReplacements(&out, map_fd, file, layout, 0, copy_end, true, &summary);
    for (layout.relocs) |r| {
        try out.pad(@intCast(@as(u64, @intCast(r.dst)) - out.pos()));
        try copyWithReplacements(&out, map_fd, file, layout, @intCast(r.src), @intCast(r.src + r.len), false, &summary);
        std.debug.assert(out.pos() == r.dst + r.new_len);
    }

    const placed: Placed = if (kept != null) .{ .keep = true } else try placeIndexesAndFilters(a, &out, file, &meta, edits.items, layout);
    // The footer goes where its first bytes keep the source footer's offset modulo the block, and the bytes it shares
    // with it (everything before the first row group edited) are range-copied from it.
    const footer = try patchFooter(a, gpa, file, &meta, edits.items, layout, placed);
    const old_footer = file[@intCast(footer_start)..][0..footer_len];
    const common = std.mem.indexOfDiff(u8, footer, old_footer) orelse footer.len;
    if (common >= fastpath_block) {
        try out.pad(@intCast((fastpath_block + footer_start % fastpath_block - out.pos() % fastpath_block) % fastpath_block));
        summary.kernel_bytes += try out.copyRange(map_fd, footer_start, old_footer[0..common]);
        summary.copied_bytes += common;
        try out.write(footer[common..]);
    } else try out.write(footer);
    var tail: [8]u8 = undefined;
    std.mem.writeInt(u32, tail[0..4], std.math.cast(u32, footer.len) orelse return error.FooterTooLarge, .little);
    @memcpy(tail[4..8], "PAR1");
    try out.write(&tail);
    summary.bytes_out = out.pos();

    // The file must still be what was read: a write under it shows in the mapping and its stamp, and another file
    // renamed over its path, or its removal, in the exchange that publishes over it (`commitReplacing`).
    try map.?.intact(req.target);
    // Nothing reads the mapping after `intact`, so release it (and its read fd) before replacing the target.
    map.?.unmap();
    map = null;
    if (@import("builtin").is_test and in_place) {
        publication.before_rename = before_publish;
        publication.hook_at = if (publish_hook_at_sync) .sync else .close;
        publication.fail_rollback = fail_rollback;
    }
    const commit = if (in_place) publication.commitReplacing(io, stamp) else publication.commit(io);
    commit catch |err| {
        if (publication.target == null and err != error.RollbackFailed) {
            problem.set("UPDATE replaced {s}, but syncing its directory failed. Durability is unconfirmed.", .{
                if (in_place) req.target else options.output.?,
            });
            return error.UpdateDirectorySyncFailed;
        }

        if (@import("builtin").os.tag == .windows) {
            if (err == error.BackupRecoveryFailed) problem.set(
                "{s} could not be restored after UPDATE failed; the original remains at {s}.backup",
                .{ req.target, publication.path() },
            );
        }
        if (err == error.RollbackFailed) problem.set(
            "{s} was replaced while UPDATE ran and could not be put back: that file is now {s}, and {s} holds this UPDATE's result",
            .{ req.target, publication.path(), req.target },
        );
        return err;
    };
    return summary;
}

fn bindSets(stmt: *Statement, names: resolver.Resolver, problem: *Problem) ![]Assignment {
    const sets = stmt.parsed.sets;
    const a = stmt.arena.allocator();
    const meta = names.meta.?;
    const out = try a.alloc(Assignment, sets.len);
    for (sets, out, 0..) |s, *as, i| {
        const col = metadata.resolveColumn(meta, metadata.unquoteIdent(s.column)) catch |err| {
            problem.set("SET {s}: no such column", .{s.column});
            return err;
        };
        for (out[0..i]) |prev| if (prev.col == col) {
            problem.set("SET {s}: the column is set twice", .{s.column});
            return error.UpdateRefused;
        };
        const elem = metadata.leafSchemaElement(meta, col) orelse return error.BadMetadata;
        const levels = meta.storedLevels(.of(col)) orelse return error.BadMetadata;
        if (levels.max_rep > 0) {
            problem.set("SET {s}: UPDATE of a repeated (LIST/MAP) column is not supported", .{s.column});
            return error.UpdateRefused;
        }
        // A leaf under a group shares the group's definition levels with its siblings: setting one alone could
        // contradict them (a NULL struct with a value in one field), which readers resolve differently.
        if ((try metadata.leafPathSegments(a, meta, col) orelse return error.BadMetadata).len > 1) {
            problem.set("SET {s}: UPDATE of a field inside a STRUCT is not supported", .{s.column});
            return error.UpdateRefused;
        }
        const physical = elem.type orelse return error.BadMetadata;
        if (physical == .INT96 or schema.isFloat16(elem)) {
            problem.set("SET {s}: UPDATE of {s} column is not supported", .{ s.column, if (physical == .INT96) "an INT96" else "a FLOAT16" });
            return error.UpdateRefused;
        }
        as.* = .{ .col = col, .value = .null, .name = s.column };
        if (s.assignment == null) {
            if (levels.max_def == 0) {
                problem.set("SET {s} = NULL: the column is REQUIRED", .{s.column});
                return error.UpdateRefused;
            }
            continue;
        }
        if (elem.isNullType()) {
            problem.set("SET {s}: UPDATE of a NULL column is not supported", .{s.column});
            return error.UpdateRefused;
        }
        const bound = stmt.assignment(names, s, col) catch |err| {
            switch (err) {
                error.OutOfMemory, error.WindowNotSupported, error.AggregateInWhere, error.SubqueryNotSupported => return err,
                else => {},
            }
            return problem.badValue(s, false);
        };
        const value = if (bound) |f| try valueOf(a, f, elem) else null;
        as.value = value orelse return problem.badValue(s, true);
    }
    return out;
}

/// The physical value a `col = literal` comparison bound to, when it is exactly one the column stores.
fn valueOf(a: std.mem.Allocator, f: Statement.Filter, elem: schema.SchemaElement) !?page_edit.Value {
    const physical = elem.type.?;
    switch (f) {
        inline .int32, .int64, .uint64, .float, .double, .string, .boolean => |leaf, tag| {
            if (leaf.col_idx != 0 or leaf.op != .Eq or !leaf.stored) return null;
            return switch (tag) {
                .int32 => if (physical == .INT32 and inRange(elem, leaf.value)) .{ .i32 = leaf.value } else null,
                .int64 => if (physical == .INT64) .{ .i64 = leaf.value } else null,
                .uint64 => switch (physical) {
                    .INT32 => if (std.math.cast(u32, leaf.value)) |v| (if (inRange(elem, v)) .{ .i32 = @bitCast(v) } else null) else null,
                    .INT64 => .{ .i64 = @bitCast(leaf.value) },
                    else => null,
                },
                .float => if (physical == .FLOAT) .{ .f32 = leaf.value } else null,
                .double => if (physical == .DOUBLE) .{ .f64 = leaf.value } else null,
                .string => blk: {
                    if (physical == .FIXED_LEN_BYTE_ARRAY) {
                        const w: usize = @intCast(elem.type_length orelse break :blk null);
                        if (leaf.value.len != w) break :blk null;
                    } else if (physical != .BYTE_ARRAY) break :blk null;
                    break :blk .{ .bytes = leaf.value };
                },
                .boolean => if (physical == .BOOLEAN) .{ .boolean = leaf.value } else null,
                else => unreachable,
            };
        },
        .decimal => |leaf| {
            if (leaf.col_idx != 0 or leaf.op != .Eq) return null;
            const kind = decimal_mod.kindFromSchema(&elem) orelse return null;
            const bound = std.math.powi(i128, 10, @intCast(kind.precision)) catch return null;
            if (leaf.value >= bound or leaf.value <= -bound) return null;
            return switch (kind.physical) {
                .INT32 => if (std.math.cast(i32, leaf.value)) |v| .{ .i32 = v } else null,
                .INT64 => if (std.math.cast(i64, leaf.value)) |v| .{ .i64 = v } else null,
                .FIXED_LEN_BYTE_ARRAY, .BYTE_ARRAY => .{ .bytes = try a.dupe(u8, decimalBytes(leaf.value, if (kind.physical == .FIXED_LEN_BYTE_ARRAY) kind.byte_width else 0) orelse return null) },
                else => null,
            };
        },
        else => return null,
    }
}

/// Whether `v` lies in the range an 8- or 16-bit integer annotation allows (`IntRange`): the INT32 that holds a
/// TINYINT 128 would read back as -128.
fn inRange(elem: schema.SchemaElement, v: i64) bool {
    const r = @import("../core/parquet/column.zig").IntRange.of(elem) orelse return true;
    return v >= r.min and v <= r.max;
}

/// Big-endian two's complement of `v` in `width` bytes, or the fewest that hold it when `width` is 0. Borrowed from a
/// buffer the next call overwrites.
fn decimalBytes(v: i128, width: u8) ?[]const u8 {
    const S = struct {
        threadlocal var buf: [16]u8 = undefined;
    };
    const decimal_buf = &S.buf;
    std.mem.writeInt(i128, decimal_buf, v, .big);
    if (width != 0) {
        if (width > 16) return null;
        const cut = 16 - width;
        const sign: u8 = if (v < 0) 0xff else 0;
        for (decimal_buf[0..cut]) |b| if (b != sign) return null;
        if (width < 16 and (decimal_buf[cut] & 0x80 != 0) != (v < 0)) return null;
        return decimal_buf[cut..];
    }
    var cut: usize = 0;
    while (cut < 15) : (cut += 1) {
        const sign: u8 = if (v < 0) 0xff else 0;
        if (decimal_buf[cut] != sign or ((decimal_buf[cut + 1] & 0x80 != 0) != (v < 0))) break;
    }
    return decimal_buf[cut..];
}

/// The edits `rows` of row group `rgi` need in `as`'s column: replacements appended, null when no value changes.
fn editChunk(
    a: std.mem.Allocator,
    file: []const u8,
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    rgi: usize,
    as: *const Assignment,
    rows: []const u32,
    replacements: *std.ArrayList(Replacement),
    summary: *Summary,
    problem: *Problem,
) !?ChunkEdit {
    const c = &rg.columns.items[as.col];
    const cm = c.meta_data orelse return error.ColumnMetaMissing;
    const elem = (meta.storedSchema(cm.leaf) orelse return error.BadMetadata).element;
    const start: u64 = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
    const pages = page_edit.walkPages(a, file, start, @intCast(cm.total_compressed_size)) catch |err| {
        if (err == error.UnsupportedPage) problem.set("SET {s}: a page of row group {d} cannot be read", .{ as.name, rgi });
        return if (err == error.UnsupportedPage) error.UpdateRefused else err;
    };
    const elem_ptr = try a.create(schema.SchemaElement);
    elem_ptr.* = elem;
    const pol = fastpath.writerPolicy(c, meta);
    const bounds_ok = elem.boundOrder().hasOrder() and statistics.boundsReadable(rg, as.col, meta) and
        pol.bounds == .trust and pol.exact;
    const chunk: page_edit.Chunk = .{
        .elem = elem_ptr,
        .levels = meta.storedLevels(cm.leaf) orelse return error.BadMetadata,
        .codec = cm.codec,
        .type_length = if (elem.type_length) |t| @intCast(t) else 0,
        .omit_bounds = !bounds_ok,
    };
    var dict: page_edit.Dictionary = .{ .page = if (pages.len > 0 and pages[0].header.type == .DICTIONARY_PAGE) pages[0] else null };
    const data_pages = if (dict.page != null) pages[1..] else pages;
    const bounds: page_edit.Bounds = if (cm.statistics) |st| .{ .min = st.min_value, .max = st.max_value } else .{};
    const max_def: usize = @intCast(chunk.levels.max_def);
    var e: ChunkEdit = .{
        .rg = rgi,
        .col = as.col,
        .assignment = as,
        .start = start,
        .len = @intCast(cm.total_compressed_size),
        .pages = try a.alloc(?page_edit.Edited, data_pages.len),
        .def_hist_delta = try a.alloc(i64, max_def + 1),
    };
    @memset(e.pages, null);
    @memset(e.def_hist_delta, 0);
    var at: usize = 0;
    var any = false;
    for (data_pages, e.pages) |p, *slot| {
        const lo = at;
        while (at < rows.len and rows[at] < p.first_row + p.rows) at += 1;
        if (at == lo) continue;
        const local = try a.alloc(u32, at - lo);
        for (local, rows[lo..at]) |*l, r| l.* = @intCast(r - p.first_row);
        const page_bounds: page_edit.Bounds = .{
            .min = if (e.replaced_min) null else bounds.min,
            .max = if (e.replaced_max) null else bounds.max,
        };
        const edited = page_edit.editDataPage(a, chunk, &dict, file, p, local, as.value, page_bounds) catch |err| switch (err) {
            error.UnsupportedPage, error.PadFieldUnreachable => {
                problem.set("SET {s}: a page of row group {d} ({s}) cannot be rewritten in place; " ++
                    "a SELECT with -o writes a new file instead", .{
                    as.name, rgi, if (p.encoding()) |enc| @tagName(enc) else "?",
                });
                return error.UpdateRefused;
            },
            else => return err,
        } orelse continue;
        any = true;
        slot.* = edited;
        try replace(a, replacements, &e, p, edited.built, summary);
        summary.values_changed += edited.changed;
        e.null_delta += @as(i64, @intCast(edited.nulls_after)) - @as(i64, @intCast(edited.nulls_before));
        e.nan_delta += @as(i64, @intCast(edited.nans_after)) - @as(i64, @intCast(edited.nans_before));
        e.unencoded_delta += edited.unencoded_after - edited.unencoded_before;
        for (e.def_hist_delta, edited.def_hist_before, edited.def_hist_after) |*d, b, af| d.* += @as(i64, @intCast(af)) - @as(i64, @intCast(b));
        e.replaced_min = e.replaced_min or edited.replaced_min;
        e.replaced_max = e.replaced_max or edited.replaced_max;
    }
    if (!any) return null;
    if (try dict.build(a, chunk)) |built| try replace(a, replacements, &e, dict.page.?, built, summary);
    return e;
}

fn replace(
    a: std.mem.Allocator,
    replacements: *std.ArrayList(Replacement),
    e: *ChunkEdit,
    p: page_edit.SourcePage,
    built: page_edit.Built,
    summary: *Summary,
) !void {
    const bytes = try page_edit.finish(a, built, p.total_len);
    try replacements.append(a, .{ .src_off = p.offset, .src_len = p.total_len, .bytes = bytes });
    const header_len = bytes.len - built.body.len;
    summary.pages_rewritten += 1;
    summary.pad_bytes += bytes.len - (built.head.len + 1 + built.body.len);
    e.compressed_delta += @as(i64, @intCast(bytes.len)) - @as(i64, @intCast(p.total_len));
    e.uncompressed_delta += @as(i64, @intCast(header_len + built.uncompressed)) -
        @as(i64, @intCast(p.header_len + @as(usize, @intCast(p.header.uncompressed_page_size))));
}

/// Where the source's bytes land in the output: each moves by the size changes of the replaced pages before it.
const Layout = struct {
    /// Sorted by source offset.
    reps: []const Replacement,
    /// `after[i]`: the size change of replacements 0..i together.
    after: []const i64,
    /// Chunks copied whole to the end of the file (`relocate`); everything else stays where it lies.
    relocs: []const Reloc = &.{},

    fn init(a: std.mem.Allocator, reps: []const Replacement) !Layout {
        const after = try a.alloc(i64, reps.len);
        var d: i64 = 0;
        for (reps, after) |r, *x| {
            d += @as(i64, @intCast(r.bytes.len)) - @as(i64, @intCast(r.src_len));
            x.* = d;
        }
        return .{ .reps = reps, .after = after };
    }

    /// Replacements starting before `off`.
    fn before(self: Layout, off: i64) usize {
        var lo: usize = 0;
        var hi: usize = self.reps.len;
        while (lo < hi) {
            const mid = (lo + hi) / 2;
            if (@as(i64, @intCast(self.reps[mid].src_off)) < off) lo = mid + 1 else hi = mid;
        }
        return lo;
    }

    /// The size change of the replacements before `off`.
    fn shiftBefore(self: Layout, off: i64) i64 {
        const n = self.before(off);
        return if (n == 0) 0 else self.after[n - 1];
    }

    fn moved(self: Layout, off: i64) i64 {
        for (self.relocs) |r| if (off >= r.src and off < r.src + r.len)
            return r.dst + (off - r.src) + self.shiftBefore(off) - self.shiftBefore(r.src);
        // Moved chunks leave nothing else moving, and their replacements change no other offset.
        if (self.relocs.len != 0) return off;
        return off + self.shiftBefore(off);
    }

    fn replacementAt(self: Layout, off: u64) ?Replacement {
        if (off > std.math.maxInt(i64)) return null;
        const n = self.before(@intCast(off));
        if (n < self.reps.len and self.reps[n].src_off == off) return self.reps[n];
        return null;
    }

    fn relocated(self: Layout, off: u64) bool {
        for (self.relocs) |r| if (off >= r.src and off < r.src + r.len) return true;
        return false;
    }
};

/// A chunk that grew, copied whole after the file's data and indexes, at its source offset modulo the block: every
/// page before or after its rewritten ones still shares its blocks, and no other chunk moves.
const Reloc = struct { src: i64, len: i64, dst: i64, new_len: i64 };

const Span = struct { offset: i64, length: i32 };

/// Each chunk's page index and Bloom filter as placed in the output, by row group and column.
const Placed = struct {
    column_index: [][]?Span = &.{},
    offset_index: [][]?Span = &.{},
    bloom: [][]?Span = &.{},
    /// Every page index and Bloom filter stayed where the source has it (`entriesInPlace`): the footer's pointers to
    /// them stand.
    keep: bool = false,
};

fn editOf(edits: []const ChunkEdit, rg: usize, col: usize) ?*const ChunkEdit {
    for (edits) |*e| if (e.rg == rg and e.col == col) return e;
    return null;
}

fn sourceBytes(file: []const u8, off: ?i64, len: ?i32) ?[]const u8 {
    const o = off orelse return null;
    const l = len orelse return null;
    if (o < 0 or l <= 0) return null;
    const start: usize = @intCast(o);
    const n: usize = @intCast(l);
    if (start > file.len or n > file.len - start) return null;
    return file[start..][0..n];
}

/// `file[lo..hi]` as it lies but the replacements inside it, which `skip_relocated` leaves out for chunks that moved.
fn copyWithReplacements(
    out: *parquet.SinkOut,
    fd: ?local_fs.fd_t,
    file: []const u8,
    layout: Layout,
    lo: u64,
    hi: u64,
    skip_relocated: bool,
    summary: *Summary,
) !void {
    var pos = lo;
    for (layout.reps[layout.before(@intCast(lo))..]) |rep| {
        if (rep.src_off >= hi) break;
        if (skip_relocated and layout.relocated(rep.src_off)) continue;
        summary.kernel_bytes += try out.copyRange(fd, pos, file[@intCast(pos)..@intCast(rep.src_off)]);
        summary.copied_bytes += rep.src_off - pos;
        try out.write(rep.bytes);
        pos = rep.src_off + rep.src_len;
    }
    summary.kernel_bytes += try out.copyRange(fd, pos, file[@intCast(pos)..@intCast(hi)]);
    summary.copied_bytes += hi - pos;
}

/// The chunks whose pages grew, each placed after the last at its source offset modulo the block.
fn relocations(a: std.mem.Allocator, edits: []const ChunkEdit, layout: Layout, footer_start: u64) ![]const Reloc {
    var out: std.ArrayList(Reloc) = .empty;
    var pos: u64 = footer_start;
    const block = fastpath_block;
    for (edits) |e| {
        var grew = false;
        for (layout.reps) |r| if (r.src_off >= e.start and r.src_off < e.start + e.len and r.bytes.len != r.src_len) {
            grew = true;
        };
        if (!grew) continue;
        const dst = pos + (block + e.start % block - pos % block) % block;
        const new_len: u64 = @intCast(@as(i64, @intCast(e.len)) + e.compressed_delta);
        try out.append(a, .{ .src = @intCast(e.start), .len = @intCast(e.len), .dst = @intCast(dst), .new_len = @intCast(new_len) });
        pos = dst + new_len;
    }
    return out.items;
}

/// When no page moved, the overwrites that keep every edited chunk's page index and Bloom filter where it lies: each
/// patched entry the length of the one it replaces. Null when that cannot be: a page moved, an entry changed length,
/// or an edited chunk's ColumnIndex or Bloom filter cannot be read, which then must be dropped, not kept.
fn entriesInPlace(
    a: std.mem.Allocator,
    file: []const u8,
    meta: *const schema.FileMetaData,
    edits: []const ChunkEdit,
    layout: Layout,
    footer_start: u64,
) !?[]Replacement {
    for (layout.reps) |r| if (r.bytes.len != r.src_len and !layout.relocated(r.src_off)) return null;
    var out: std.ArrayList(Replacement) = .empty;
    for (edits) |*e| {
        const rg = &meta.row_groups.items[e.rg];
        const c = rg.columns.items[e.col];
        const cm = c.meta_data.?;
        const entries = [_]struct { off: ?i64, raw: ?[]const u8, kind: enum { column_index, offset_index, bloom } }{
            .{ .off = c.column_index_offset, .raw = sourceBytes(file, c.column_index_offset, c.column_index_length), .kind = .column_index },
            .{ .off = c.offset_index_offset, .raw = sourceBytes(file, c.offset_index_offset, c.offset_index_length), .kind = .offset_index },
            .{ .off = cm.bloom_filter_offset, .raw = bloomBytes(file, cm), .kind = .bloom },
        };
        for (entries) |entry| {
            const off = entry.off orelse continue;
            const raw = entry.raw orelse return null;
            const bytes = switch (entry.kind) {
                .column_index => blk: {
                    const oi_raw = sourceBytes(file, c.offset_index_offset, c.offset_index_length) orelse return null;
                    break :blk (try patchColumnIndex(a, raw, oi_raw, meta, rg, e)) orelse return null;
                },
                .offset_index => try patchOffsetIndex(a, raw, e, layout),
                .bloom => blk: {
                    const elem = meta.storedSchema(cm.leaf) orelse return null;
                    if (!elem.element.supportsBloom()) return null;
                    break :blk try insertIntoBloom(a, raw, e.assignment.value);
                },
            };
            if (bytes.len != raw.len) return null;
            const start: u64 = @intCast(off);
            if (start + raw.len > footer_start) return null;
            // Only the bytes that differ are written (a Bloom filter's one 32-byte block): the rest stays shared.
            const lo = std.mem.indexOfDiff(u8, bytes, raw) orelse continue;
            var hi = bytes.len;
            while (hi > lo and bytes[hi - 1] == raw[hi - 1]) hi -= 1;
            try out.append(a, .{ .src_off = start + lo, .src_len = hi - lo, .bytes = bytes[lo..hi] });
        }
    }
    // Two edits of one chunk (two SET columns are two chunks) never patch the same entry; any overlap means a file
    // whose entries share bytes, which is not one to overwrite in place.
    std.mem.sort(Replacement, out.items, {}, struct {
        fn lt(_: void, x: Replacement, y: Replacement) bool {
            return x.src_off < y.src_off;
        }
    }.lt);
    if (out.items.len > 1) for (out.items[1..], out.items[0 .. out.items.len - 1]) |r, prev| {
        if (prev.src_off + prev.src_len > r.src_off) return null;
    };
    for (out.items) |r| {
        for (layout.reps) |p| if (r.src_off < p.src_off + p.src_len and p.src_off < r.src_off + r.src_len) return null;
        if (layout.relocated(r.src_off)) return null;
    }
    return out.items;
}

/// Every ColumnIndex (by column, then row group), then every OffsetIndex, then every Bloom filter, after the data.
fn placeIndexesAndFilters(
    a: std.mem.Allocator,
    out: *parquet.SinkOut,
    file: []const u8,
    meta: *const schema.FileMetaData,
    edits: []const ChunkEdit,
    layout: Layout,
) !Placed {
    const rgs = meta.row_groups.items;
    var placed: Placed = .{
        .column_index = try a.alloc([]?Span, rgs.len),
        .offset_index = try a.alloc([]?Span, rgs.len),
        .bloom = try a.alloc([]?Span, rgs.len),
    };
    var cols: usize = 0;
    for (rgs, 0..) |rg, i| {
        cols = @max(cols, rg.columns.items.len);
        inline for (.{ "column_index", "offset_index", "bloom" }) |f| {
            @field(placed, f)[i] = try a.alloc(?Span, rg.columns.items.len);
            @memset(@field(placed, f)[i], null);
        }
    }
    for (0..cols) |ci| for (rgs, 0..) |rg, ri| {
        if (ci >= rg.columns.items.len) continue;
        const c = rg.columns.items[ci];
        const oi_raw = sourceBytes(file, c.offset_index_offset, c.offset_index_length) orelse continue;
        const raw = sourceBytes(file, c.column_index_offset, c.column_index_length) orelse continue;
        const bytes = if (editOf(edits, ri, ci)) |e|
            (try patchColumnIndex(a, raw, oi_raw, meta, &rg, e)) orelse continue
        else
            raw;
        placed.column_index[ri][ci] = .{ .offset = @intCast(out.pos()), .length = @intCast(bytes.len) };
        try out.write(bytes);
    };
    for (0..cols) |ci| for (rgs, 0..) |rg, ri| {
        if (ci >= rg.columns.items.len) continue;
        const c = rg.columns.items[ci];
        const raw = sourceBytes(file, c.offset_index_offset, c.offset_index_length) orelse continue;
        const bytes = try patchOffsetIndex(a, raw, editOf(edits, ri, ci), layout);
        placed.offset_index[ri][ci] = .{ .offset = @intCast(out.pos()), .length = @intCast(bytes.len) };
        try out.write(bytes);
    };
    for (0..cols) |ci| for (rgs, 0..) |rg, ri| {
        if (ci >= rg.columns.items.len) continue;
        const cm = rg.columns.items[ci].meta_data orelse continue;
        const raw = bloomBytes(file, cm) orelse continue;
        const bytes = if (editOf(edits, ri, ci)) |e| blk: {
            const elem = meta.storedSchema(cm.leaf) orelse continue;
            if (!elem.element.supportsBloom()) continue;
            break :blk try insertIntoBloom(a, raw, e.assignment.value);
        } else raw;
        placed.bloom[ri][ci] = .{ .offset = @intCast(out.pos()), .length = @intCast(bytes.len) };
        try out.write(bytes);
    };
    return placed;
}

/// A chunk's Bloom filter, header and bitset, when its offset names one zpq can read.
fn bloomBytes(file: []const u8, cm: schema.ColumnMetaData) ?[]const u8 {
    const off = cm.bloom_filter_offset orelse return null;
    if (off < 0 or off >= file.len) return null;
    const at = file[@intCast(off)..];
    const h = bloom.parseHeader(at) orelse return null;
    const total = h.len + h.num_bytes;
    if (total > at.len) return null;
    if (cm.bloom_filter_length) |l| if (l != total) return null;
    return at[0..total];
}

/// `raw` with the value's hash inserted: the filter keeps answering "maybe" for every value it held, the old one
/// included, which a false positive allows.
fn insertIntoBloom(a: std.mem.Allocator, raw: []const u8, value: page_edit.Value) ![]const u8 {
    if (value == .null) return raw;
    const h = bloom.parseHeader(raw).?;
    const out = try a.dupe(u8, raw);
    const bits = out[h.len..];
    var buf: [8]u8 = undefined;
    const hash = bloom.hashBytes(value.plain(&buf));
    const blocks = bits.len / bloom.block_bytes;
    const i: usize = @intCast(bloom.blockIndex(blocks, hash));
    const blk = bits[i * bloom.block_bytes ..][0..bloom.block_bytes];
    const x: u32 = @truncate(hash);
    inline for (bloom.salt, 0..) |s, k| {
        const word = std.mem.readInt(u32, blk[k * 4 ..][0..4], .little);
        const bit: u5 = @intCast((x *% s) >> 27);
        std.mem.writeInt(u32, blk[k * 4 ..][0..4], word | (@as(u32, 1) << bit), .little);
    }
    return out;
}

/// The chunk's OffsetIndex with its locations moved, and an edited page's size (and byte-array total) its new one.
fn patchOffsetIndex(a: std.mem.Allocator, raw: []const u8, edit: ?*const ChunkEdit, layout: Layout) ![]const u8 {
    const fields = try patch.fieldsOf(a, raw);
    const locs_field = patch.find(fields, 1) orelse return raw;
    const l = try patch.list(locs_field.raw);
    var r = thrift.Reader.init(l.body);
    var changed = false;
    const encoded = try a.alloc([]const u8, l.len);
    for (encoded) |*enc| {
        const start = r.pos;
        var loc = try schema.PageLocation.read(&r);
        const end = r.pos;
        var moved = loc;
        moved.offset = layout.moved(loc.offset);
        if (layout.replacementAt(@intCast(loc.offset))) |rep| moved.compressed_page_size = @intCast(rep.bytes.len);
        if (std.meta.eql(moved, loc)) {
            enc.* = l.body[start..end];
            continue;
        }
        changed = true;
        loc = moved;
        var w = thrift.Writer.init(a);
        try loc.write(&w);
        enc.* = w.bytes();
    }
    var b = patch.Builder.init(a);
    try b.keep(fields);
    if (changed) try b.putStructList(1, encoded);
    if (edit) |e| if (patch.find(fields, 2)) |f| {
        const any_unencoded = for (e.pages) |p| {
            if (p) |*ed| if (ed.unencoded_after != ed.unencoded_before) break true;
        } else false;
        if (any_unencoded) {
            if (try patchI64List(a, f.raw, e, struct {
                fn per(ed: *const page_edit.Edited) i64 {
                    return ed.unencoded_after - ed.unencoded_before;
                }
            }.per)) |list| {
                try b.putI64List(2, list);
                changed = true;
            } else {
                b.drop(2);
                changed = true;
            }
        }
    };
    if (!changed) return raw;
    return b.encode();
}

/// A per-page list<i64> with each edited page's entry moved by `delta(page)`; null when it is not one per page.
fn patchI64List(a: std.mem.Allocator, raw: []const u8, e: *const ChunkEdit, comptime delta: fn (*const page_edit.Edited) i64) !?[]i64 {
    const values = try readI64s(a, raw);
    if (values.len != e.pages.len) return null;
    for (values, e.pages) |*v, p| if (p) |*ed| {
        v.* += delta(ed);
    };
    return values;
}

fn readI64s(a: std.mem.Allocator, raw: []const u8) ![]i64 {
    const l = try patch.list(raw);
    var r = thrift.Reader.init(l.body);
    const out = try a.alloc(i64, l.len);
    for (out) |*v| v.* = try r.readZigZag(i64);
    return out;
}

/// An edited chunk's ColumnIndex: its edited pages' entries from their new statistics, the boundary order kept only
/// where it still holds, and the definition-level histograms moved by the edit.
fn patchColumnIndex(
    a: std.mem.Allocator,
    raw: []const u8,
    oi_raw: []const u8,
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    e: *const ChunkEdit,
) !?[]const u8 {
    const c = rg.columns.items[e.col];
    const cm = c.meta_data.?;
    const elem = meta.storedSchema(cm.leaf) orelse return null;
    const levels = meta.storedLevels(cm.leaf) orelse return null;
    if (c.offset_index_offset == null or c.offset_index_length == null) return null;
    if (!elem.element.boundOrder().hasOrder() or !statistics.boundsReadable(rg, e.col, meta)) return null;
    if (!fastpath.writerPolicy(&c, meta).isTrust()) return null;
    // An index whose entries are not one per page cannot be moved with the edit, and kept as it was it could prune the
    // new value away: the caller drops it.
    var ci = (try statistics.validColumnIndex(a, raw, .{ .bytes = oi_raw }, cm, elem, levels, rg.num_rows)) orelse
        return null;
    const n = e.pages.len;
    if (ci.null_pages.items.len != n or ci.min_values.items.len != n or ci.max_values.items.len != n) return null;
    for (e.pages, 0..) |p, k| if (p) |ed| {
        const all_null = ed.nulls_after == ed.rows;
        if (!all_null and (ed.stats.min_value == null or ed.stats.max_value == null)) return null;
        ci.null_pages.items[k] = all_null;
        ci.min_values.items[k] = if (all_null) "" else ed.stats.min_value.?;
        ci.max_values.items[k] = if (all_null) "" else ed.stats.max_value.?;
        if (ci.null_counts) |*nc| if (nc.items.len == n) {
            nc.items[k] = @intCast(ed.nulls_after);
        };
        if (ci.nan_counts) |*nc| if (nc.items.len == n) {
            if (ed.stats.nan_count) |v| nc.items[k] = v else ci.nan_counts = null;
        };
    };
    if (ci.boundary_order != .UNORDERED and !stillOrdered(&ci, cm.type, elem, ci.boundary_order == .ASCENDING))
        ci.boundary_order = .UNORDERED;
    var w = thrift.Writer.init(a);
    try ci.write(&w);
    // Fields the model leaves out (the level histograms, 6 and 7) come back from the source, the definition levels'
    // moved by each edited page's change.
    const src_fields = try patch.fieldsOf(a, raw);
    var b = patch.Builder.init(a);
    try b.keep(try patch.fieldsOf(a, w.bytes()));
    for (src_fields) |f| if (f.id != 1 and f.id != 2 and f.id != 3 and f.id != 4 and f.id != 5 and f.id != 8) try b.put(f);
    if (patch.find(src_fields, 7)) |f| {
        const hist = try readI64s(a, f.raw);
        const width = e.def_hist_delta.len;
        if (hist.len == n * width) {
            for (e.pages, 0..) |p, k| if (p) |ed| for (0..width) |l| {
                hist[k * width + l] += @as(i64, @intCast(ed.def_hist_after[l])) - @as(i64, @intCast(ed.def_hist_before[l]));
            };
            try b.putI64List(7, hist);
        } else b.drop(7);
    }
    return try b.encode();
}

/// Whether the non-null pages' bounds still run in the declared direction.
fn stillOrdered(
    ci: *const schema.ColumnIndex,
    physical: schema.Type,
    elem: ?schema.StoredElement,
    ascending: bool,
) bool {
    var prev: ?usize = null;
    for (ci.null_pages.items, 0..) |is_null, k| {
        if (is_null) continue;
        if (prev) |p| {
            const lo = if (ascending) p else k;
            const hi = if (ascending) k else p;
            if (statistics.boundsInverted(physical, elem, ci.min_values.items[lo], ci.min_values.items[hi])) return false;
            if (statistics.boundsInverted(physical, elem, ci.max_values.items[lo], ci.max_values.items[hi])) return false;
        }
        prev = k;
    }
    return true;
}

/// The footer, every field as the source wrote it but the offsets the edits moved and what they changed.
fn patchFooter(
    a: std.mem.Allocator,
    gpa: std.mem.Allocator,
    file: []const u8,
    meta: *const schema.FileMetaData,
    edits: []const ChunkEdit,
    layout: Layout,
    placed: Placed,
) ![]const u8 {
    const footer_len = std.mem.readInt(u32, file[file.len - 8 ..][0..4], .little);
    const footer = file[file.len - 8 - footer_len .. file.len - 8];
    const fields = try patch.fieldsOf(a, footer);
    var b = patch.Builder.init(a);
    try b.keep(fields);
    const rg_field = patch.find(fields, 4) orelse return error.BadMetadata;
    const rg_elems = try patch.structElements(a, rg_field.raw);
    if (rg_elems.len != meta.row_groups.items.len) return error.BadMetadata;
    const new_rgs = try a.alloc([]const u8, rg_elems.len);
    // The builders for one row group can hold many times its encoded size.
    // Keep just the finished bytes while the next group is patched.
    var scratch = std.heap.ArenaAllocator.init(gpa);
    defer scratch.deinit();
    for (rg_elems, new_rgs, 0..) |raw, *new, ri| {
        const group = try patchRowGroup(scratch.allocator(), raw, meta, ri, edits, layout, placed);
        new.* = try a.dupe(u8, group);
        _ = scratch.reset(.retain_capacity);
    }
    try b.putStructList(4, new_rgs);
    return b.encode();
}

fn patchRowGroup(
    a: std.mem.Allocator,
    raw: []const u8,
    meta: *const schema.FileMetaData,
    ri: usize,
    edits: []const ChunkEdit,
    layout: Layout,
    placed: Placed,
) ![]const u8 {
    const rg = &meta.row_groups.items[ri];
    const fields = try patch.fieldsOf(a, raw);
    var b = patch.Builder.init(a);
    try b.keep(fields);
    const cols_field = patch.find(fields, 1) orelse return error.BadMetadata;
    const col_elems = try patch.structElements(a, cols_field.raw);
    if (col_elems.len != rg.columns.items.len) return error.BadMetadata;
    const new_cols = try a.alloc([]const u8, col_elems.len);
    var compressed: i64 = 0;
    var uncompressed: i64 = 0;
    var edited_cols: std.ArrayList(usize) = .empty;
    for (col_elems, new_cols, 0..) |c, *new, ci| {
        const e = editOf(edits, ri, ci);
        if (e) |ed| {
            compressed += ed.compressed_delta;
            uncompressed += ed.uncompressed_delta;
            try edited_cols.append(a, ci);
        }
        new.* = try patchColumnChunk(a, c, meta, ri, ci, e, layout, placed);
    }
    try b.putStructList(1, new_cols);
    if (patch.find(fields, 2)) |f| try b.putInt(2, i64, (try patch.int(i64, f)) + uncompressed);
    if (patch.find(fields, 5)) |f| try b.putInt(5, i64, layout.moved(try patch.int(i64, f)));
    if (patch.find(fields, 6)) |f| try b.putInt(6, i64, (try patch.int(i64, f)) + compressed);
    // A sort order over an edited column no longer holds, as far as this writer can tell.
    if (patch.find(fields, 4)) |f| {
        for (try patch.structElements(a, f.raw)) |sc| {
            const sf = try patch.fieldsOf(a, sc);
            const idx = patch.find(sf, 1) orelse continue;
            const col = try patch.int(i32, idx);
            if (std.mem.indexOfScalar(usize, edited_cols.items, @intCast(@max(col, 0))) != null) {
                b.drop(4);
                break;
            }
        }
    }
    return b.encode();
}

fn patchColumnChunk(
    a: std.mem.Allocator,
    raw: []const u8,
    meta: *const schema.FileMetaData,
    ri: usize,
    ci: usize,
    edit: ?*const ChunkEdit,
    layout: Layout,
    placed: Placed,
) ![]const u8 {
    const rg = &meta.row_groups.items[ri];
    const fields = try patch.fieldsOf(a, raw);
    var b = patch.Builder.init(a);
    try b.keep(fields);
    if (patch.find(fields, 2)) |f| try b.putInt(2, i64, layout.moved(try patch.int(i64, f)));
    if (!placed.keep) inline for (.{ .{ "offset_index", 4, 5 }, .{ "column_index", 6, 7 } }) |spec| {
        if (@field(placed, spec[0])[ri][ci]) |s| {
            try b.putInt(spec[1], i64, s.offset);
            try b.putInt(spec[2], i32, s.length);
        } else {
            b.drop(spec[1]);
            b.drop(spec[2]);
        }
    };
    const filter: ?Span = if (placed.keep) null else placed.bloom[ri][ci];
    if (patch.find(fields, 3)) |f| try b.putStruct(3, try patchColumnMeta(a, f.raw, meta, rg, ci, edit, layout, filter, placed.keep));
    return b.encode();
}

fn patchColumnMeta(
    a: std.mem.Allocator,
    raw: []const u8,
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    ci: usize,
    edit: ?*const ChunkEdit,
    layout: Layout,
    filter: ?Span,
    keep_filter: bool,
) ![]const u8 {
    const fields = try patch.fieldsOf(a, raw);
    var b = patch.Builder.init(a);
    try b.keep(fields);
    inline for (.{ 9, 10, 11 }) |id| {
        if (patch.find(fields, id)) |f| try b.putInt(id, i64, layout.moved(try patch.int(i64, f)));
    }
    if (keep_filter) {} else if (filter) |s| {
        try b.putInt(14, i64, s.offset);
        try b.putInt(15, i32, s.length);
    } else {
        b.drop(14);
        b.drop(15);
    }
    const e = edit orelse return b.encode();
    if (patch.find(fields, 6)) |f| try b.putInt(6, i64, (try patch.int(i64, f)) + e.uncompressed_delta);
    if (patch.find(fields, 7)) |f| try b.putInt(7, i64, (try patch.int(i64, f)) + e.compressed_delta);
    const cm = rg.columns.items[ci].meta_data.?;
    if (cm.statistics) |st| {
        const elem = meta.storedSchema(cm.leaf);
        const pol = fastpath.writerPolicy(&rg.columns.items[ci], meta);
        const bounds_ok = if (elem) |el| el.element.boundOrder().hasOrder() and
            statistics.boundsReadable(rg, ci, meta) and pol.bounds == .trust and pol.exact else false;
        const null_ok = writer_statistics.policy(
            meta.created_by,
            cm.type,
            elem,
            writer_statistics.chunkContext(cm, meta),
        ).acceptsNullCount(st.null_count);
        var w = thrift.Writer.init(a);
        const new = chunkStats(st, cm.type, elem, e, bounds_ok, null_ok, cm.num_values);
        try new.write(&w);
        try b.putStruct(12, w.bytes());
    }
    if (patch.find(fields, 16)) |f| {
        if (try patchSizeStatistics(a, f.raw, e)) |s| try b.putStruct(16, s) else b.drop(16);
    }
    // Geospatial statistics (bounding box, geometry types) are not recomputed for edited pages.
    b.drop(17);
    return b.encode();
}

/// The chunk's statistics after its edits: the null and NaN counts moved, the bounds widened to every edited page's,
/// exactness cleared where a bound's value may have been edited away, and any bound cleared when an edited page holds
/// present non-NaN values without one (such as an uncuttable 64-byte string upper bound). The deprecated pair and the
/// distinct count are dropped; an impossible adjusted NaN count is left absent.
fn chunkStats(
    st: schema.Statistics,
    physical: schema.Type,
    elem: ?schema.StoredElement,
    e: *const ChunkEdit,
    bounds_ok: bool,
    null_ok: bool,
    num_values: i64,
) schema.Statistics {
    var out = st;
    out.min = null;
    out.max = null;
    out.distinct_count = null;
    if (!null_ok or st.nullCountContradicted(num_values)) {
        out.null_count = null;
    } else if (out.null_count) |nc| {
        const next = std.math.add(i64, nc, e.null_delta) catch -1;
        out.null_count = if (next >= 0 and next <= num_values) next else null;
    }
    if (physical == .FLOAT or physical == .DOUBLE) {
        if (out.nan_count) |nc| {
            const next = std.math.add(i64, nc, e.nan_delta) catch -1;
            const limit = if (out.null_count) |nulls|
                (if (nulls >= 0 and nulls <= num_values) num_values - nulls else num_values)
            else
                num_values;
            out.nan_count = if (next >= 0 and next <= limit) next else null;
        }
    }
    if (!bounds_ok) {
        out.stripBounds();
        return out;
    }
    var min_moved = false;
    var max_moved = false;
    for (e.pages) |p| if (p) |ed| {
        const non_null_non_nan = ed.nulls_after + @as(u64, @intCast(ed.stats.nan_count orelse 0)) < ed.rows;
        if (ed.stats.min_value) |m| {
            if (out.min_value != null and statistics.boundsInverted(physical, elem, out.min_value.?, m)) {
                out.min_value = m;
                out.is_min_value_exact = ed.stats.is_min_value_exact;
                min_moved = true;
            }
        } else if (non_null_non_nan) {
            out.min_value = null;
            out.is_min_value_exact = null;
            min_moved = true;
        }
        if (ed.stats.max_value) |m| {
            if (out.max_value != null and statistics.boundsInverted(physical, elem, m, out.max_value.?)) {
                out.max_value = m;
                out.is_max_value_exact = ed.stats.is_max_value_exact;
                max_moved = true;
            }
        } else if (non_null_non_nan) {
            out.max_value = null;
            out.is_max_value_exact = null;
            max_moved = true;
        }
    };
    if (e.replaced_min and !min_moved and out.min_value != null) out.is_min_value_exact = false;
    if (e.replaced_max and !max_moved and out.max_value != null) out.is_max_value_exact = false;
    return out;
}

/// SizeStatistics moved by the edit: the byte-array total and the definition-level histogram. Null when its shape is
/// not one this writer can move exactly; the field is then dropped.
fn patchSizeStatistics(a: std.mem.Allocator, raw: []const u8, e: *const ChunkEdit) !?[]const u8 {
    const fields = try patch.fieldsOf(a, raw);
    var b = patch.Builder.init(a);
    try b.keep(fields);
    if (patch.find(fields, 1)) |f| try b.putInt(1, i64, (try patch.int(i64, f)) + e.unencoded_delta);
    if (patch.find(fields, 3)) |f| {
        const hist = try readI64s(a, f.raw);
        if (hist.len != e.def_hist_delta.len) return null;
        for (hist, e.def_hist_delta) |*h, d| h.* += d;
        try b.putI64List(3, hist);
    }
    return try b.encode();
}

const TestRequest = struct {
    target: []const u8,
    set: []const u8,
    where: []const u8,
    output: ?[]const u8 = null,
};

pub fn testRun(gpa: std.mem.Allocator, io: std.Io, req: TestRequest, problem: *Problem) !Summary {
    const sql = try std.fmt.allocPrint(gpa, "UPDATE '{s}' SET {s} WHERE {s}", .{ req.target, req.set, req.where });
    defer gpa.free(sql);
    var stmt: Statement = undefined;
    if (!try stmt.init(gpa, sql, .{})) return error.SqlParseError;
    defer stmt.deinit();
    return run(&stmt, io, .{ .output = req.output }, problem);
}

test "UPDATE splits consecutive positions at gaps and row groups and ignores masked lanes" {
    const t = std.testing;
    var rows: [3]std.ArrayList(u32) = @splat(.empty);
    var matches: Matches = .{ .allocator = t.allocator, .sizes = &.{ 5, 0, 6 }, .rows = &rows };
    defer Matches.abort(&matches);
    try Matches.write(&matches, .{ .tile = .{
        .len = 6,
        .columns = &.{.{ .data = .{ .int = &.{ 0, 1, 3, 4, 5, 6 } } }},
    } });
    try Matches.write(&matches, .{ .tile = .{
        .len = 4,
        .columns = &.{.{ .data = .{ .int = &.{ 7, 8, -1, 10 } } }},
        .keep = &.{0b1001},
    } });
    try t.expectEqualSlices(u32, &.{ 0, 1, 3, 4 }, rows[0].items);
    try t.expectEqual(0, rows[1].items.len);
    try t.expectEqualSlices(u32, &.{ 0, 1, 2, 5 }, rows[2].items);
    try t.expectEqual(8, matches.count);
    try t.expectError(error.BadMetadata, Matches.write(&matches, .{ .tile = .{
        .len = 1,
        .columns = &.{.{ .data = .{ .int = &.{10} } }},
    } }));
}

test "UPDATE can rule out every row group from NULL alone" {
    const t = std.testing;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // Concurrent tests must not lock the same input for UPDATE.
    try std.Io.Dir.cwd().copyFile("ci/fixtures/parquet/false_bounds.parquet", tmp.dir, "input.parquet", t.io, .{});
    const fixture = try std.fmt.allocPrint(t.allocator, "{s}/input.parquet", .{tmp.path});
    defer t.allocator.free(fixture);
    var problem: Problem = .{};
    for ([_][]const u8{ "x = NULL", "x NOT IN (1, 2, NULL)" }) |where| {
        const result = try testRun(t.allocator, t.io, .{
            .target = fixture,
            .where = where,
            .set = "v = 99",
        }, &problem);
        try t.expect(result.unchanged);
        try t.expect(result.rows_in > 0 and result.rows_matched == 0);
        try t.expect(result.row_groups_pruned > 0);
    }
}

test "UPDATE finds all matching rows behind an incorrect page index bound" {
    const t = std.testing;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // The middle page has keys from 20000.5 to 39999.5. Its index claims a maximum of 30000.5.
    const sql = "UPDATE 'ci/fixtures/parquet/false_page_bound.parquet' SET v = 1 WHERE k >= 30001.5 AND k <= 39999.5";
    for ([_]bool{ false, true }) |scan_all| {
        const out = try std.fmt.allocPrint(t.allocator, "{s}/edited-{d}.parquet", .{ tmp.path, @intFromBool(scan_all) });
        defer t.allocator.free(out);
        var stmt: Statement = undefined;
        try t.expect(try stmt.init(t.allocator, sql, .{ .max_memory = 40_000_000 }));
        defer stmt.deinit();
        var problem: Problem = .{};
        const result = try run(&stmt, t.io, .{ .output = out, .scan_all = scan_all }, &problem);
        try t.expectEqual(@as(u64, 9999), result.rows_matched);
        try t.expectEqual(result.rows_matched, result.values_changed);
        const again = try testRun(t.allocator, t.io, .{ .target = out, .set = "v = 1", .where = "v = 1" }, &problem);
        try t.expectEqual(result.values_changed, again.rows_matched);
        try t.expect(again.unchanged);
    }
}

test "UPDATE --scan-all finds a row outside the bounds recorded in the footer" {
    const t = std.testing;
    const fixture = "ci/fixtures/parquet/false_bounds.parquet";
    try std.Io.Dir.cwd().access(t.io, fixture, .{});
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const output = try std.fmt.allocPrint(a, "{s}/edited.parquet", .{tmp.path});
    const sql = "UPDATE '" ++ fixture ++ "' SET v = 99 WHERE x = 100001";
    for ([_]bool{ false, true }) |scan_all| {
        var stmt: Statement = undefined;
        try t.expect(try stmt.init(t.allocator, sql, .{ .max_memory = 40_000_000 }));
        defer stmt.deinit();
        var problem: Problem = .{};
        const result = try run(&stmt, t.io, .{ .output = output, .scan_all = scan_all }, &problem);
        try t.expectEqual(!scan_all, result.unchanged);
        try t.expectEqual(@as(u64, @intFromBool(scan_all)), result.rows_matched);
        try t.expectEqual(result.rows_matched, result.values_changed);
    }
    // A second pass setting the same value finds the row but has nothing left to change.
    const again = try std.fmt.allocPrint(a, "UPDATE '{s}' SET v = 99 WHERE x = 100001", .{output});
    var stmt: Statement = undefined;
    try t.expect(try stmt.init(t.allocator, again, .{}));
    defer stmt.deinit();
    var problem: Problem = .{};
    const result = try run(&stmt, t.io, .{ .scan_all = true }, &problem);
    try t.expectEqual(@as(u64, 1), result.rows_matched);
    try t.expect(result.unchanged);
}

test "UPDATE preserves the input on refusal and short write, and the whole result on directory sync failure" {
    const t = std.testing;
    const fixture = "ci/fixtures/parquet/filtered_records_ordered.parquet";
    std.Io.Dir.cwd().access(t.io, fixture, .{}) catch return error.SkipZigTest;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const target = try std.fmt.allocPrint(a, "{s}/original.parquet", .{tmp.path});
    const original = try local_fs.readFile(a, fixture);
    const fd = try local_fs.createFile(target);
    try local_fs.writeAll(fd, original);
    local_fs.close(fd);
    const sql = try std.fmt.allocPrint(a, "UPDATE '{s}' SET f = 42 WHERE rid = 100", .{target});
    var problem: Problem = .{};
    const bad: TestRequest = .{ .target = target, .set = "f = f + 1", .where = "rid = 100" };
    try t.expectError(error.UpdateRefused, testRun(t.allocator, t.io, bad, &problem));
    try t.expectEqualStrings("SET f takes only a constant value", problem.text());
    try t.expectEqualSlices(u8, original, try local_fs.readFile(a, target));
    var stmt: Statement = undefined;
    try t.expect(try stmt.init(t.allocator, sql, .{ .max_memory = 40_000_000 }));
    defer stmt.deinit();
    try t.expectError(error.NoSpaceLeft, run(&stmt, t.io, .{ .fail = .write }, &problem));
    try t.expectEqualSlices(u8, original, try local_fs.readFile(a, target));
    var files = tmp.dir.iterate();
    try t.expectEqualStrings("original.parquet", (try files.next(t.io)).?.name);
    try t.expect(try files.next(t.io) == null);

    if (comptime @import("builtin").os.tag == .windows) return;
    const copy = try std.fmt.allocPrint(a, "{s}/expected.parquet", .{tmp.path});
    _ = try testRun(t.allocator, t.io, .{
        .target = target,
        .output = copy,
        .set = "f = 42",
        .where = "rid = 100",
    }, &problem);
    var after: Statement = undefined;
    try t.expect(try after.init(t.allocator, sql, .{ .max_memory = 40_000_000 }));
    defer after.deinit();
    try t.expectError(error.UpdateDirectorySyncFailed, run(&after, t.io, .{ .fail = .directory_sync }, &problem));
    try t.expect(std.mem.indexOf(u8, problem.text(), "replaced") != null);
    try t.expectEqualSlices(u8, try local_fs.readFile(a, copy), try local_fs.readFile(a, target));
}

test "UPDATE rewrites only the pages it changes, keeps every other byte at its offset modulo the block, and reads back" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const fixture = "ci/fixtures/parquet/filtered_records_ordered.parquet";
    std.Io.Dir.cwd().access(io, fixture, .{}) catch return error.SkipZigTest;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const src_bytes = try local_fs.readFile(a, fixture);
    const target = try std.fmt.allocPrint(a, "{s}/t.parquet", .{tmp.path});
    const again = try std.fmt.allocPrint(a, "{s}/again.parquet", .{tmp.path});
    const fd = try local_fs.createFile(target);
    try local_fs.writeAll(fd, src_bytes);
    local_fs.close(fd);

    // One value in place, and ten NULLs, whose levels change the page's size: its pad keeps the rest in place.
    const req: TestRequest = .{ .target = target, .set = "f = 42, k = NULL", .where = "rid >= 5000 AND rid < 5010" };
    var problem: Problem = .{};
    const s = try testRun(gpa, io, req, &problem);
    try std.testing.expectEqual(@as(u64, 10), s.rows_matched);
    try std.testing.expect(s.pages_rewritten >= 2 and s.pad_bytes > 0);
    const got = try local_fs.readFile(a, target);
    // The same request from the same bytes writes the same bytes.
    const fd2 = try local_fs.createFile(again);
    try local_fs.writeAll(fd2, src_bytes);
    local_fs.close(fd2);
    var req2 = req;
    req2.target = again;
    _ = try testRun(gpa, io, req2, &problem);
    try std.testing.expectEqualSlices(u8, got, try local_fs.readFile(a, again));

    const before = try metadata.open(a, src_bytes);
    const after = try metadata.open(a, got);
    var edited_pages: usize = 0;
    for (before.row_groups.items, after.row_groups.items) |rb, ra| for (rb.columns.items, ra.columns.items) |cb, ca| {
        const mb = cb.meta_data.?;
        const ma = ca.meta_data.?;
        const sb: u64 = @intCast(mb.dictionary_page_offset orelse mb.data_page_offset);
        const sa: u64 = @intCast(ma.dictionary_page_offset orelse ma.data_page_offset);
        try std.testing.expectEqual(sb % fastpath_block, sa % fastpath_block);
        const pb = try page_edit.walkPages(a, src_bytes, sb, @intCast(mb.total_compressed_size));
        const pa = try page_edit.walkPages(a, got, sa, @intCast(ma.total_compressed_size));
        try std.testing.expectEqual(pb.len, pa.len);
        for (pb, pa) |x, y| {
            try std.testing.expectEqual(x.offset % fastpath_block, y.offset % fastpath_block);
            if (std.mem.eql(u8, x.bytes(src_bytes), y.bytes(got))) continue;
            edited_pages += 1;
            // A rewritten page's header ends in the pad, if any, in short form: tag, length, zeros, STOP.
            const fields = try patch.fieldsOf(a, got[@intCast(y.offset)..][0..y.header_len]);
            const last = fields[fields.len - 1];
            if (last.id == page_edit.pad_field_id) try std.testing.expectEqual(thrift.Type.Binary, last.type);
        }
    };
    try std.testing.expectEqual(@as(usize, s.pages_rewritten), edited_pages);
    // No page grew, so nothing moved: the file is the source's length and every chunk's page index stays where it was,
    // its bytes the source's but for the edited chunks' ColumnIndex entries.
    try std.testing.expectEqual(src_bytes.len - footerLen(src_bytes), got.len - footerLen(got));
    for (before.row_groups.items, after.row_groups.items) |rb, ra| for (rb.columns.items, ra.columns.items) |cb, ca| {
        try std.testing.expectEqual(cb.column_index_offset, ca.column_index_offset);
        try std.testing.expectEqual(cb.offset_index_offset, ca.offset_index_offset);
        try std.testing.expectEqual(cb.offset_index_length, ca.offset_index_length);
        const o: usize = @intCast(cb.offset_index_offset.?);
        const l: usize = @intCast(cb.offset_index_length.?);
        try std.testing.expectEqualSlices(u8, src_bytes[o..][0..l], got[o..][0..l]);
    };

    // Every value equals the source's, but the rows matched: f 42 and k NULL there.
    for (before.row_groups.items, after.row_groups.items) |*rb, *ra| {
        const rid = try testDecodeColumn(i64, a, ra, &after, got, 2);
        const f_new = try testDecodeColumn(i32, a, ra, &after, got, 1);
        const f_old = try testDecodeColumn(i32, a, rb, &before, src_bytes, 1);
        const k_new = try testDecodeColumn(i64, a, ra, &after, got, 0);
        const k_old = try testDecodeColumn(i64, a, rb, &before, src_bytes, 0);
        for (0..rid.values.len) |i| {
            const present = struct {
                fn at(d: ?[]const u32, j: usize) bool {
                    return if (d) |l| l[j] == 1 else true;
                }
            }.at;
            const hit = present(rid.def_levels, i) and rid.values[i] >= 5000 and rid.values[i] < 5010;
            if (hit) {
                try std.testing.expect(present(f_new.def_levels, i) and f_new.values[i] == 42);
                try std.testing.expect(!present(k_new.def_levels, i));
                continue;
            }
            try std.testing.expectEqual(present(f_old.def_levels, i), present(f_new.def_levels, i));
            if (present(f_old.def_levels, i)) try std.testing.expectEqual(f_old.values[i], f_new.values[i]);
            try std.testing.expectEqual(present(k_old.def_levels, i), present(k_new.def_levels, i));
            if (present(k_old.def_levels, i)) try std.testing.expectEqual(k_old.values[i], k_new.values[i]);
        }
    }

    // A value the column's type does not hold exactly is refused before anything is written.
    var refused: Problem = .{};
    const inexact: TestRequest = .{ .target = target, .where = req.where, .set = "f = 1.5" };
    try std.testing.expectError(error.UpdateRefused, testRun(gpa, io, inexact, &refused));
    try std.testing.expect(std.mem.indexOf(u8, refused.text(), "exactly") != null or std.mem.indexOf(u8, refused.text(), "holds") != null);
}

const fastpath_block = fastpath.share_block;

/// Tests only: runs after an UPDATE's result is synced and before it is renamed over its target, to change the target in
/// that window.
var before_publish: ?*const fn ([]const u8) void = null;
/// Tests only: the error the exchange that puts a replaced target back fails with.
var fail_rollback: ?anyerror = null;
/// Tests only: `before_publish` runs right after the sync instead of after the close.
var publish_hook_at_sync = false;

fn footerLen(bytes: []const u8) usize {
    return std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
}

test "UPDATE refuses a target replaced or removed while it ran, even after its sync, and a second UPDATE of the same file" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const fixture = "ci/fixtures/parquet/filtered_records_ordered.parquet";
    std.Io.Dir.cwd().access(io, fixture, .{}) catch return error.SkipZigTest;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const src_bytes = try local_fs.readFile(a, fixture);
    const target = try std.fmt.allocPrint(a, "{s}/t.parquet", .{tmp.path});
    const req: TestRequest = .{ .target = target, .where = "rid = 100", .set = "f = 42" };
    const Hooks = struct {
        var replacement: []const u8 = "";
        fn replace(path: []const u8) void {
            var buf: [256]u8 = undefined;
            const other = std.fmt.bufPrint(&buf, "{s}.other", .{path}) catch unreachable;
            const fd = local_fs.createFile(other) catch unreachable;
            local_fs.writeAll(fd, replacement) catch unreachable;
            local_fs.close(fd);
            if (@import("builtin").os.tag == .windows)
                local_fs.replaceWindows(other, path) catch unreachable
            else
                local_fs.rename(other, path) catch unreachable;
        }
        fn remove(path: []const u8) void {
            local_fs.removeFile(path);
        }
    };
    Hooks.replacement = "another writer's file";
    defer before_publish = null;
    defer publish_hook_at_sync = false;
    for ([_]bool{ true, false }) |at_sync| for ([_]*const fn ([]const u8) void{ Hooks.replace, Hooks.remove }) |hook| {
        publish_hook_at_sync = at_sync;
        const fd = try local_fs.createFile(target);
        try local_fs.writeAll(fd, src_bytes);
        local_fs.close(fd);
        before_publish = hook;
        var problem: Problem = .{};
        try std.testing.expectError(error.InputChanged, testRun(gpa, io, req, &problem));
        // Whatever the other writer left at the path stays: the replacement, or nothing.
        if (hook == Hooks.replace) {
            try std.testing.expectEqualStrings(Hooks.replacement, try local_fs.readFile(a, target));
        } else try std.testing.expectError(error.FileNotFound, local_fs.openRead(target));
        // Nor is the staged result left behind.
        const dir = try std.fmt.allocPrint(a, "{s}", .{tmp.path});
        for (try local_fs.listFiles(a, io, dir)) |name| try std.testing.expect(std.mem.indexOf(u8, name, "zpq-tmp") == null);
    };
    before_publish = null;

    const fd = try local_fs.createFile(target);
    try local_fs.writeAll(fd, src_bytes);
    local_fs.close(fd);
    const held = try local_fs.openRead(target);
    defer local_fs.close(held);
    try std.testing.expect(if (@import("builtin").os.tag == .windows)
        try local_fs.tryWindowsUpdateLock(held)
    else
        std.posix.errno(std.posix.system.flock(held, std.posix.LOCK.EX | std.posix.LOCK.NB)) == .SUCCESS);
    var problem: Problem = .{};
    try std.testing.expectError(error.UpdateRefused, testRun(gpa, io, req, &problem));
    try std.testing.expect(std.mem.indexOf(u8, problem.text(), "another UPDATE") != null);
    try std.testing.expectEqualSlices(u8, src_bytes, try local_fs.readFile(a, target));
}

test "UPDATE that grows a page moves only its chunk, at its offset modulo the block, and nothing else" {
    // Previously, growing a dictionary page shifted every byte after it, forcing the page indexes, Bloom filters,
    // and footer to be rewritten instead of shared. Only the grown chunk should move to the end.
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const fixture = "ci/fixtures/parquet/bloom_keys.parquet";
    std.Io.Dir.cwd().access(io, fixture, .{}) catch return error.SkipZigTest;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const src_bytes = try local_fs.readFile(a, fixture);
    const target = try std.fmt.allocPrint(a, "{s}/t.parquet", .{tmp.path});
    const fd = try local_fs.createFile(target);
    try local_fs.writeAll(fd, src_bytes);
    local_fs.close(fd);
    var problem: Problem = .{};
    const s = try testRun(gpa, io, .{
        .target = target,
        .where = "id = 1234",
        .set = "cat = 'a value no dictionary holds yet, long enough to grow its page'",
    }, &problem);
    try std.testing.expectEqual(@as(u64, 1), s.values_changed);
    const got = try local_fs.readFile(a, target);
    const before = try metadata.open(a, src_bytes);
    const after = try metadata.open(a, got);
    const old_footer_start = src_bytes.len - 8 - footerLen(src_bytes);
    var moved: usize = 0;
    for (before.row_groups.items, after.row_groups.items) |rb, ra| for (rb.columns.items, ra.columns.items, 0..) |cb, ca, ci| {
        const mb = cb.meta_data.?;
        const ma = ca.meta_data.?;
        const sb: u64 = @intCast(mb.dictionary_page_offset orelse mb.data_page_offset);
        const sa: u64 = @intCast(ma.dictionary_page_offset orelse ma.data_page_offset);
        try std.testing.expectEqual(cb.offset_index_offset, ca.offset_index_offset);
        try std.testing.expectEqual(cb.column_index_offset, ca.column_index_offset);
        try std.testing.expectEqual(mb.bloom_filter_offset, ma.bloom_filter_offset);
        if (sb == sa) {
            try std.testing.expectEqual(mb.total_compressed_size, ma.total_compressed_size);
            continue;
        }
        moved += 1;
        try std.testing.expectEqual(@as(usize, 2), ci);
        try std.testing.expect(sa >= old_footer_start);
        try std.testing.expectEqual(sb % fastpath_block, sa % fastpath_block);
        try std.testing.expect(ma.total_compressed_size > mb.total_compressed_size);
    };
    try std.testing.expectEqual(@as(usize, 1), moved);
    // The values: the matched row holds the new one, every other the source's.
    var found = false;
    for (before.row_groups.items, after.row_groups.items) |*rb, *ra| {
        const ids = try testDecodeColumn(i64, a, ra, &after, got, 0);
        const new = try testDecodeColumn([]const u8, a, ra, &after, got, 2);
        const old = try testDecodeColumn([]const u8, a, rb, &before, src_bytes, 2);
        for (ids.values, 0..) |id, i| {
            if (id == 1234) {
                found = true;
                try std.testing.expectEqualStrings("a value no dictionary holds yet, long enough to grow its page", new.values[i]);
            } else try std.testing.expectEqualStrings(old.values[i], new.values[i]);
        }
    }
    try std.testing.expect(found);
}

fn testDecodeColumn(
    comptime T: type,
    a: std.mem.Allocator,
    rg: *const schema.RowGroup,
    meta: *const schema.FileMetaData,
    bytes: []const u8,
    ci: usize,
) !@import("../core/parquet/column_view.zig").ColumnT(T) {
    const consumer_column = @import("../core/consumer/column.zig");
    const cm = rg.columns.items[ci].meta_data orelse return error.ColumnMetaMissing;
    const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
    const len: usize = @intCast(cm.total_compressed_size);
    const levels = meta.storedLevels(cm.leaf).?;
    return consumer_column.decodeColumnT(T, a, bytes[start .. start + len], cm.codec, levels, @intCast(cm.num_values));
}

test "UPDATE keeps a replaced target when putting it back fails, and says where it is" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX file fixture or UPDATE locking");
    // Abort must not unlink another writer's committed file if exchanging the backup back fails with ENOSPC/EIO.
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const fixture = "ci/fixtures/parquet/filtered_records_ordered.parquet";
    std.Io.Dir.cwd().access(io, fixture, .{}) catch return error.SkipZigTest;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const src_bytes = try local_fs.readFile(a, fixture);
    const target = try std.fmt.allocPrint(a, "{s}/t.parquet", .{tmp.path});
    const dir = try std.fmt.allocPrint(a, "{s}", .{tmp.path});
    const req: TestRequest = .{ .target = target, .where = "rid = 100", .set = "f = 42" };
    const Hooks = struct {
        const other = "another writer's file, committed while UPDATE synced";
        fn replace(path: []const u8) void {
            var buf: [256]u8 = undefined;
            const name = std.fmt.bufPrint(&buf, "{s}.other", .{path}) catch unreachable;
            const fd = local_fs.createFile(name) catch unreachable;
            local_fs.writeAll(fd, other) catch unreachable;
            local_fs.close(fd);
            local_fs.rename(name, path) catch unreachable;
        }
    };
    defer {
        before_publish = null;
        fail_rollback = null;
        publish_hook_at_sync = false;
    }
    for ([_]bool{ true, false }) |at_sync| for ([_]anyerror{ error.NoSpaceLeft, error.InputOutput }) |fault| {
        publish_hook_at_sync = at_sync;
        for (try local_fs.listFiles(a, io, dir)) |name| local_fs.removeFile(try std.fmt.allocPrint(a, "{s}/{s}", .{ dir, name }));
        const fd = try local_fs.createFile(target);
        try local_fs.writeAll(fd, src_bytes);
        local_fs.close(fd);
        before_publish = Hooks.replace;
        fail_rollback = fault;
        var problem: Problem = .{};
        if (@import("builtin").os.tag != .linux) {
            // Without exchange the changed target is refused before publishing, so no rollback can fail.
            try std.testing.expectError(error.InputChanged, testRun(gpa, io, req, &problem));
            try std.testing.expectEqualStrings(Hooks.other, try local_fs.readFile(a, target));
            const files = try local_fs.listFiles(a, io, dir);
            try std.testing.expectEqual(@as(usize, 1), files.len);
            continue;
        }
        try std.testing.expectError(error.RollbackFailed, testRun(gpa, io, req, &problem));
        // The other writer's bytes still exist, at the name the message gives; the target holds this UPDATE's result.
        const kept = for (try local_fs.listFiles(a, io, dir)) |name| {
            if (std.mem.indexOf(u8, name, "zpq-tmp") != null) break name;
        } else return error.TestUnexpectedResult;
        try std.testing.expect(std.mem.indexOf(u8, problem.text(), kept) != null);
        try std.testing.expectEqualStrings(Hooks.other, try local_fs.readFile(a, try std.fmt.allocPrint(a, "{s}/{s}", .{ dir, kept })));
        const result = try local_fs.readFile(a, target);
        _ = try metadata.open(a, result);
        try std.testing.expect(!std.mem.eql(u8, result, src_bytes));
    };
}

test "UPDATE drops uncuttable bounds, invalid ColumnIndex entries, stale geospatial_statistics, and foreign-ordered bounds" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX file fixture");
    const encoder = @import("../core/writer/encoder.zig");
    const page_index = @import("../core/writer/page_index.zig");
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const writeFixture = struct {
        fn go(
            aa: std.mem.Allocator,
            path: []const u8,
            col_elem: schema.SchemaElement,
            col_vals: @FieldType(encoder.ColumnInput, "values"),
            col_order: i16,
            geo_field17: bool,
        ) !void {
            var buf: std.ArrayList(u8) = .empty;
            try buf.appendSlice(aa, "PAR1");
            const id_elem: schema.SchemaElement = .{
                .type = .INT64,
                .type_length = null,
                .repetition_type = .REQUIRED,
                .name = "id",
                .num_children = null,
                .scale = null,
                .precision = null,
                .field_id = null,
            };
            const root_elem: schema.SchemaElement = .{
                .type = null,
                .type_length = null,
                .repetition_type = null,
                .name = "schema",
                .num_children = 2,
                .scale = null,
                .precision = null,
                .field_id = null,
            };
            const id_enc = try encoder.encodeColumn(aa, .{
                .values = .{ .i64 = .{ .values = &.{ 1, 2 } } },
                .schema_elem = &id_elem,
                .path_in_schema = &.{"id"},
                .codec = .UNCOMPRESSED,
                .distinct = true,
                .dictionary_bloom = false,
            });
            const v_enc = try encoder.encodeColumn(aa, .{
                .values = col_vals,
                .schema_elem = &col_elem,
                .path_in_schema = &.{col_elem.name},
                .codec = .UNCOMPRESSED,
                .distinct = true,
                .dictionary_bloom = false,
            });
            const id_start: i64 = @intCast(buf.items.len);
            try buf.appendSlice(aa, id_enc.bytes);
            const v_start: i64 = @intCast(buf.items.len);
            try buf.appendSlice(aa, v_enc.bytes);
            var id_meta = id_enc.meta;
            id_meta.data_page_offset += id_start;
            var v_meta = v_enc.meta;
            v_meta.data_page_offset += v_start;
            var cols: std.ArrayList(schema.ColumnChunk) = .empty;
            try cols.append(aa, .{ .file_path = null, .file_offset = id_start, .meta_data = id_meta });
            try cols.append(aa, .{ .file_path = null, .file_offset = v_start, .meta_data = v_meta });
            try page_index.attach(aa, &cols.items[1], v_enc.pages, &col_elem);
            if (cols.items[1].column_index_out.len > 0) {
                cols.items[1].column_index_offset = @intCast(buf.items.len);
                cols.items[1].column_index_length = @intCast(cols.items[1].column_index_out.len);
                try buf.appendSlice(aa, cols.items[1].column_index_out);
            }
            if (cols.items[1].offset_index_out.len > 0) {
                cols.items[1].offset_index_offset = @intCast(buf.items.len);
                cols.items[1].offset_index_length = @intCast(cols.items[1].offset_index_out.len);
                try buf.appendSlice(aa, cols.items[1].offset_index_out);
            }
            var rgs: std.ArrayList(schema.RowGroup) = .empty;
            try rgs.append(aa, .{ .columns = cols, .total_byte_size = id_meta.total_uncompressed_size + v_meta.total_uncompressed_size, .num_rows = 2 });
            var elems: std.ArrayList(schema.SchemaElement) = .empty;
            try elems.appendSlice(aa, &.{ root_elem, id_elem, col_elem });
            var orders: std.ArrayList(i16) = .empty;
            try orders.appendSlice(aa, &.{ schema.COLUMN_ORDER_TYPE_DEFINED, col_order });
            const fmd: schema.FileMetaData = .{
                .version = 1,
                .schema = elems,
                .num_rows = 2,
                .created_by = schema.ZPQ_CREATED_BY,
                .row_groups = rgs,
                .column_orders = orders,
            };
            var tw = thrift.Writer.init(aa);
            try fmd.write(&tw);
            var footer_bytes = tw.bytes();
            if (geo_field17) {
                const ff = try patch.fieldsOf(aa, footer_bytes);
                var fb = patch.Builder.init(aa);
                try fb.keep(ff);
                const rg_raw = (try patch.structElements(aa, patch.find(ff, 4).?.raw))[0];
                const rgf = try patch.fieldsOf(aa, rg_raw);
                var rgb = patch.Builder.init(aa);
                try rgb.keep(rgf);
                const col_raws = try patch.structElements(aa, patch.find(rgf, 1).?.raw);
                const cf1 = try patch.fieldsOf(aa, col_raws[1]);
                var c1b = patch.Builder.init(aa);
                try c1b.keep(cf1);
                const cm1f = try patch.fieldsOf(aa, patch.find(cf1, 3).?.raw);
                var cm1b = patch.Builder.init(aa);
                try cm1b.keep(cm1f);
                try cm1b.putStruct(17, &.{0});
                try c1b.putStruct(3, try cm1b.encode());
                try rgb.putStructList(1, &.{ col_raws[0], try c1b.encode() });
                try fb.putStructList(4, &.{try rgb.encode()});
                footer_bytes = try fb.encode();
            }
            try buf.appendSlice(aa, footer_bytes);
            var len_le: [4]u8 = undefined;
            std.mem.writeInt(u32, &len_le, @intCast(footer_bytes.len), .little);
            try buf.appendSlice(aa, &len_le);
            try buf.appendSlice(aa, "PAR1");
            const fd = try local_fs.createFile(path);
            defer local_fs.close(fd);
            try local_fs.writeAll(fd, buf.items);
        }
    }.go;

    const str_elem: schema.SchemaElement = .{
        .type = .BYTE_ARRAY,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "b",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = .{ .STRING = .{} },
        .converted_type = .UTF8,
    };
    const dbl_elem: schema.SchemaElement = .{
        .type = .DOUBLE,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "f",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const defs_present = [_]u32{ 1, 1 };

    // Read numeric text in an unannotated BYTE_ARRAY through decode before casting it.
    {
        const src = try std.fmt.allocPrint(a, "{s}/bytes.parquet", .{tmp.path});
        var bytes = str_elem;
        bytes.logical_type = null;
        bytes.converted_type = null;
        try writeFixture(a, src, bytes, .{ .string = .{
            .values = &.{ "01", "2" },
            .def_levels = &defs_present,
            .max_def = 1,
            .has_nulls = false,
        } }, schema.COLUMN_ORDER_TYPE_DEFINED, false);
        var problem: Problem = .{};
        const result = try testRun(gpa, io, .{ .target = src, .where = "CAST(decode(b) AS BIGINT) = 1", .set = "id = 7" }, &problem);
        try std.testing.expectEqual(@as(u64, 1), result.values_changed);
    }

    // 1. Uncuttable STRING (17 x U+10FFFF): max_value becomes null and ColumnIndex is dropped.
    {
        const src = try std.fmt.allocPrint(a, "{s}/u1.parquet", .{tmp.path});
        const dst = try std.fmt.allocPrint(a, "{s}/u1_out.parquet", .{tmp.path});
        try writeFixture(a, src, str_elem, .{ .string = .{ .values = &.{ "", "hello" }, .def_levels = &defs_present, .max_def = 1, .has_nulls = false } }, schema.COLUMN_ORDER_TYPE_DEFINED, false);
        var max_utf8: [68]u8 = undefined;
        for (0..17) |k| @memcpy(max_utf8[k * 4 ..][0..4], "\xf4\x8f\xbf\xbf");
        const set_sql = try std.fmt.allocPrint(a, "b = '{s}'", .{max_utf8});
        var problem: Problem = .{};
        _ = try testRun(gpa, io, .{ .target = src, .output = dst, .where = "id = 2", .set = set_sql }, &problem);
        const got = try local_fs.readFile(a, dst);
        var meta = try metadata.open(a, got);
        defer meta.deinit(a);
        const ch = meta.row_groups.items[0].columns.items[1];
        try std.testing.expect(ch.column_index_offset == null);
        const st = ch.meta_data.?.statistics.?;
        try std.testing.expectEqualStrings("", st.min_value.?);
        try std.testing.expect(st.max_value == null);
    }

    // 2. DOUBLE [5.0, NaN] updated SET f = NULL leaving [NULL, NaN]: ColumnIndex dropped (not "").
    {
        const src = try std.fmt.allocPrint(a, "{s}/u2.parquet", .{tmp.path});
        const dst = try std.fmt.allocPrint(a, "{s}/u2_out.parquet", .{tmp.path});
        try writeFixture(a, src, dbl_elem, .{ .f64 = .{ .values = &.{ 5.0, std.math.nan(f64) }, .def_levels = &defs_present, .max_def = 1, .has_nulls = false } }, schema.COLUMN_ORDER_TYPE_DEFINED, false);
        var problem: Problem = .{};
        _ = try testRun(gpa, io, .{ .target = src, .output = dst, .where = "id = 1", .set = "f = NULL" }, &problem);
        const got = try local_fs.readFile(a, dst);
        var meta = try metadata.open(a, got);
        defer meta.deinit(a);
        try std.testing.expect(meta.row_groups.items[0].columns.items[1].column_index_offset == null);
    }

    // 3. Field 17 (geospatial_statistics) is dropped and foreign column_orders = 99 strips bounds + ColumnIndex.
    {
        const src = try std.fmt.allocPrint(a, "{s}/u3.parquet", .{tmp.path});
        const dst = try std.fmt.allocPrint(a, "{s}/u3_out.parquet", .{tmp.path});
        try writeFixture(a, src, str_elem, .{ .string = .{ .values = &.{ "a", "c" }, .def_levels = &defs_present, .max_def = 1, .has_nulls = false } }, 99, true);
        var problem: Problem = .{};
        _ = try testRun(gpa, io, .{ .target = src, .output = dst, .where = "id = 2", .set = "b = 'z'" }, &problem);
        const got = try local_fs.readFile(a, dst);
        var meta = try metadata.open(a, got);
        defer meta.deinit(a);
        const ch = meta.row_groups.items[0].columns.items[1];
        try std.testing.expect(ch.column_index_offset == null);
        const st = ch.meta_data.?.statistics.?;
        try std.testing.expect(st.min_value == null and st.max_value == null);
        const flen = std.mem.readInt(u32, got[got.len - 8 ..][0..4], .little);
        const ff = try patch.fieldsOf(a, got[got.len - 8 - flen .. got.len - 8]);
        const rg_raw = (try patch.structElements(a, patch.find(ff, 4).?.raw))[0];
        const col_raws = try patch.structElements(a, patch.find(try patch.fieldsOf(a, rg_raw), 1).?.raw);
        const cm1f = try patch.fieldsOf(a, patch.find(try patch.fieldsOf(a, col_raws[1]), 3).?.raw);
        try std.testing.expect(patch.find(cm1f, 17) == null);
    }

    // 4. A bound with one byte more than a value has, in the footer or in the index: neither is widened by the edit, and
    //    neither is written again.
    for ([_]bool{ false, true }) |in_index| {
        const src = try std.fmt.allocPrint(a, "{s}/u4-{}.parquet", .{ tmp.path, in_index });
        const dst = try std.fmt.allocPrint(a, "{s}/u4-{}_out.parquet", .{ tmp.path, in_index });
        const int_elem: schema.SchemaElement = .{
            .type = .INT64,
            .type_length = null,
            .repetition_type = .OPTIONAL,
            .name = "v",
            .num_children = null,
            .scale = null,
            .precision = null,
            .field_id = null,
        };
        try writeFixture(a, src, int_elem, .{ .i64 = .{ .values = &.{ 5, 6 }, .def_levels = &defs_present, .max_def = 1, .has_nulls = false } }, schema.COLUMN_ORDER_TYPE_DEFINED, false);
        const was = try local_fs.readFile(a, src);
        var said = try metadata.open(a, was);
        const chunk = &said.row_groups.items[0].columns.items[1];
        const long = "\x06\x00\x00\x00\x00\x00\x00\x00\x00";
        const pages = was[0 .. was.len - 8 - std.mem.readInt(u32, was[was.len - 8 ..][0..4], .little)];
        var index = thrift.Writer.init(a);
        if (in_index) {
            var r = thrift.Reader.init(was[@intCast(chunk.column_index_offset.?)..]);
            var ci = try schema.ColumnIndex.read(a, &r);
            ci.max_values.items[0] = long;
            try ci.write(&index);
            chunk.column_index_offset = @intCast(pages.len);
            chunk.column_index_length = @intCast(index.bytes().len);
        } else chunk.meta_data.?.statistics.?.max_value = long;
        var footer = thrift.Writer.init(a);
        try said.write(&footer);
        var len_le: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_le, @intCast(footer.bytes().len), .little);
        {
            const fd = try local_fs.createFile(src);
            defer local_fs.close(fd);
            try local_fs.writeAll(fd, try std.mem.concat(a, u8, &.{ pages, index.bytes(), footer.bytes(), &len_le, "PAR1" }));
        }
        var problem: Problem = .{};
        _ = try testRun(gpa, io, .{ .target = src, .output = dst, .where = "id = 2", .set = "v = 100" }, &problem);
        const meta = try metadata.open(a, try local_fs.readFile(a, dst));
        const ch = meta.row_groups.items[0].columns.items[1];
        try std.testing.expect(ch.column_index_offset == null);
        const st = ch.meta_data.?.statistics.?;
        try std.testing.expectEqual(0, st.null_count);
        if (in_index) {
            try std.testing.expectEqualSlices(u8, "\x64\x00\x00\x00\x00\x00\x00\x00", st.max_value.?);
        } else try std.testing.expect(st.min_value == null and st.max_value == null and st.min == null and st.max == null);
    }
}

const TestFileOpts = struct {
    elem: schema.SchemaElement,
    values: @FieldType(@import("../core/writer/encoder.zig").ColumnInput, "values"),
    dict: bool = false,
    rgs: usize = 1,
    stats: ?schema.Statistics = null,
    nan_count: ??i64 = null,
    unencoded_pages: ?[]const i64 = null,
};

fn testWriteFile(a: std.mem.Allocator, path: []const u8, opts: TestFileOpts) ![]u8 {
    const encoder = @import("../core/writer/encoder.zig");
    const n: usize = switch (opts.values) {
        inline else => |c| c.values.len,
    };
    const root_elem: schema.SchemaElement = .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null };
    const id_elem: schema.SchemaElement = .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null };
    var buf: std.ArrayList(u8) = .empty;
    try buf.appendSlice(a, "PAR1");
    var rgs: std.ArrayList(schema.RowGroup) = .empty;
    for (0..opts.rgs) |ri| {
        const ids = try a.alloc(i64, n);
        for (ids, 0..) |*v, i| v.* = @intCast(ri * n + i);
        const id_enc = try encoder.encodeColumn(a, .{ .values = .{ .i64 = .{ .values = ids } }, .schema_elem = &id_elem, .path_in_schema = &.{"id"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
        const v_enc = try encoder.encodeColumn(a, .{ .values = opts.values, .schema_elem = &opts.elem, .path_in_schema = &.{opts.elem.name}, .codec = .UNCOMPRESSED, .parquet_version = if (opts.dict) .v2 else .v1, .distinct = !opts.dict, .dictionary_bloom = false, .page_rows = 32 });
        try std.testing.expectEqual(opts.dict, v_enc.meta.dictionary_page_offset != null);
        const id_start: i64 = @intCast(buf.items.len);
        try buf.appendSlice(a, id_enc.bytes);
        const v_start: i64 = @intCast(buf.items.len);
        try buf.appendSlice(a, v_enc.bytes);
        var id_meta = id_enc.meta;
        var v_meta = v_enc.meta;
        id_meta.data_page_offset += id_start;
        v_meta.data_page_offset += v_start;
        if (v_meta.dictionary_page_offset) |d| v_meta.dictionary_page_offset = d + v_start;
        if (opts.stats) |st| v_meta.statistics = st;
        if (opts.nan_count) |nc| if (v_meta.statistics) |*st| {
            st.nan_count = nc;
        };
        var cols: std.ArrayList(schema.ColumnChunk) = .empty;
        try cols.appendSlice(a, &.{ .{ .file_path = null, .file_offset = id_start, .meta_data = id_meta }, .{ .file_path = null, .file_offset = v_start, .meta_data = v_meta } });
        if (opts.unencoded_pages) |up| {
            const page_index = @import("../core/writer/page_index.zig");
            var ow = thrift.Writer.init(a);
            try (try page_index.offsetIndex(a, v_enc.pages, @intCast(v_start))).write(&ow);
            var pb = patch.Builder.init(a);
            try pb.keep(try patch.fieldsOf(a, ow.bytes()));
            try pb.putI64List(2, up);
            const oi = try pb.encode();
            cols.items[1].offset_index_offset = @intCast(buf.items.len);
            cols.items[1].offset_index_length = @intCast(oi.len);
            try buf.appendSlice(a, oi);
        }
        try rgs.append(a, .{ .columns = cols, .total_byte_size = id_meta.total_uncompressed_size + v_meta.total_uncompressed_size, .num_rows = @intCast(n) });
    }
    var elems: std.ArrayList(schema.SchemaElement) = .empty;
    var orders: std.ArrayList(i16) = .empty;
    try elems.appendSlice(a, &.{ root_elem, id_elem, opts.elem });
    try orders.appendSlice(a, &.{ schema.COLUMN_ORDER_TYPE_DEFINED, schema.COLUMN_ORDER_TYPE_DEFINED });
    var tw = thrift.Writer.init(a);
    try (schema.FileMetaData{ .version = 1, .schema = elems, .num_rows = @intCast(opts.rgs * n), .created_by = schema.ZPQ_CREATED_BY, .row_groups = rgs, .column_orders = orders }).write(&tw);
    try buf.appendSlice(a, tw.bytes());
    try buf.appendSlice(a, &@as([4]u8, @bitCast(std.mem.nativeToLittle(u32, @intCast(tw.bytes().len)))));
    try buf.appendSlice(a, "PAR1");
    const fd = try local_fs.createFile(path);
    defer local_fs.close(fd);
    try local_fs.writeAll(fd, buf.items);
    return buf.items;
}

fn testUpdateMeta(gpa: std.mem.Allocator, a: std.mem.Allocator, io: std.Io, req: TestRequest) !schema.FileMetaData {
    var problem: Problem = .{};
    try std.testing.expect(!(try testRun(gpa, io, req, &problem)).unchanged);
    return metadata.open(a, try local_fs.readFile(a, req.output orelse req.target));
}

fn testFloatVals(a: std.mem.Allocator, f64_: bool, n: usize, defs: []const u32, vs4: [4]f64) !@FieldType(TestFileOpts, "values") {
    if (f64_) {
        const vs = try a.alloc(f64, n);
        for (vs, 0..) |*v, i| v.* = if (i == 0) vs4[0] else if (i == 1) vs4[1] else if (i == n - 1) vs4[3] else vs4[2];
        return .{ .f64 = .{ .values = vs, .def_levels = defs, .max_def = 1, .has_nulls = false } };
    }
    const vs = try a.alloc(f32, n);
    for (vs, 0..) |*v, i| v.* = @floatCast(if (i == 0) vs4[0] else if (i == 1) vs4[1] else if (i == n - 1) vs4[3] else vs4[2]);
    return .{ .f32 = .{ .values = vs, .def_levels = defs, .max_def = 1, .has_nulls = false } };
}

test "UPDATE clears exactness flags for equivalent float and decimal bounds and keeps them strictly inside" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX file fixture");
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const fb = struct {
        fn b(comptime T: type, v: T) [@sizeOf(T)]u8 {
            const U = @Int(.unsigned, @bitSizeOf(T));
            return @bitCast(std.mem.nativeToLittle(U, @bitCast(v)));
        }
    }.b;
    const n: usize = 64;
    const defs: [n]u32 = @splat(1);
    const nan = std.math.nan(f64);
    const d4: [4][]const u8 = .{ "\x00\x00\x00\x05", "\x00\x00\x00\x0a", "\x00\x00\x00\x0f", "\x00\x00\x00\x14" };
    const Case = struct { kind: enum { f32, f64, dec_ba, dec_flba }, dict: bool, rgs: usize = 1, f: [4]f64 = .{ 0, 0, 0, 0 }, b: [4][]const u8 = .{ "", "", "", "" }, lo: []const u8, hi: []const u8, w: []const u8, s: []const u8, want: [2][2]bool };
    const cases = [_]Case{
        .{ .kind = .f32, .dict = false, .f = .{ 0.0, 1.0, 2.0, 3.0 }, .lo = &fb(f32, -0.0), .hi = &fb(f32, 3.0), .w = "id = 0", .s = "x = 5.0", .want = .{ .{ false, true }, .{ true, true } } },
        .{ .kind = .f32, .dict = true, .f = .{ -3.0, -2.0, -1.0, -0.0 }, .lo = &fb(f32, -3.0), .hi = &fb(f32, 0.0), .w = "id = 63", .s = "x = NULL", .want = .{ .{ true, false }, .{ true, true } } },
        .{ .kind = .f64, .dict = true, .rgs = 2, .f = .{ 0.0, 1.0, 2.0, 3.0 }, .lo = &fb(f64, -0.0), .hi = &fb(f64, 3.0), .w = "id = 0", .s = "x = 5.0", .want = .{ .{ false, true }, .{ true, true } } },
        .{ .kind = .f64, .dict = false, .f = .{ -0.0, 1.0, 2.0, 3.0 }, .lo = &fb(f64, 0.0), .hi = &fb(f64, 3.0), .w = "id = 0", .s = "x = NULL", .want = .{ .{ false, true }, .{ true, true } } },
        .{ .kind = .f64, .dict = true, .rgs = 2, .f = .{ -3.0, -2.0, -1.0, 0.0 }, .lo = &fb(f64, -3.0), .hi = &fb(f64, -0.0), .w = "id IN (63, 127)", .s = "x = -5.0", .want = .{ .{ true, false }, .{ true, false } } },
        .{ .kind = .f64, .dict = true, .f = .{ 0.0, 1.0, 2.0, 3.0 }, .lo = &fb(f64, -0.0), .hi = &fb(f64, 3.0), .w = "id = 1", .s = "x = 1.5", .want = .{ .{ true, true }, .{ true, true } } },
        .{ .kind = .f64, .dict = true, .f = .{ nan, 1.0, 2.0, 3.0 }, .lo = &fb(f64, 1.0), .hi = &fb(f64, 3.0), .w = "id = 0", .s = "x = 1.5", .want = .{ .{ true, true }, .{ true, true } } },
        .{ .kind = .f32, .dict = false, .f = .{ nan, 1.0, 2.0, 3.0 }, .lo = &fb(f32, 1.0), .hi = &fb(f32, 3.0), .w = "id = 0", .s = "x = NULL", .want = .{ .{ true, true }, .{ true, true } } },
        .{ .kind = .dec_ba, .dict = false, .b = .{ "\x00\x05", "\x0a", "\x0f", "\x14" }, .lo = "\x05", .hi = "\x14", .w = "id = 0", .s = "x = 0.12", .want = .{ .{ false, true }, .{ true, true } } },
        .{ .kind = .dec_ba, .dict = true, .b = .{ "\x05", "\x0a", "\x0f", "\x14" }, .lo = "\x05", .hi = "\x00\x14", .w = "id = 63", .s = "x = NULL", .want = .{ .{ true, false }, .{ true, true } } },
        .{ .kind = .dec_ba, .dict = false, .b = .{ "\xff\xfb", "\x00\x0a", "\x0f", "\x14" }, .lo = "\xfb", .hi = "\x14", .w = "id = 1", .s = "x = 0.12", .want = .{ .{ true, true }, .{ true, true } } },
        .{ .kind = .dec_flba, .dict = false, .b = d4, .lo = d4[0], .hi = d4[3], .w = "id = 0", .s = "x = 0.12", .want = .{ .{ false, true }, .{ true, true } } },
        .{ .kind = .dec_flba, .dict = true, .b = d4, .lo = d4[0], .hi = d4[3], .w = "id = 63", .s = "x = NULL", .want = .{ .{ true, false }, .{ true, true } } },
        .{ .kind = .dec_flba, .dict = true, .b = d4, .lo = d4[0], .hi = d4[3], .w = "id = 1", .s = "x = 0.12", .want = .{ .{ true, true }, .{ true, true } } },
    };

    for (cases, 0..) |tc, ci| {
        const elem: schema.SchemaElement = switch (tc.kind) {
            .f32 => .{ .type = .FLOAT, .type_length = null, .repetition_type = .OPTIONAL, .name = "x", .num_children = null, .scale = null, .precision = null, .field_id = null },
            .f64 => .{ .type = .DOUBLE, .type_length = null, .repetition_type = .OPTIONAL, .name = "x", .num_children = null, .scale = null, .precision = null, .field_id = null },
            .dec_ba => .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .OPTIONAL, .name = "x", .num_children = null, .scale = 2, .precision = 9, .field_id = null, .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 9 } }, .converted_type = .DECIMAL },
            .dec_flba => .{ .type = .FIXED_LEN_BYTE_ARRAY, .type_length = 4, .repetition_type = .OPTIONAL, .name = "x", .num_children = null, .scale = 2, .precision = 9, .field_id = null, .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 9 } }, .converted_type = .DECIMAL },
        };
        const vals: @FieldType(TestFileOpts, "values") = switch (tc.kind) {
            .f32, .f64 => try testFloatVals(a, tc.kind == .f64, n, &defs, tc.f),
            .dec_ba, .dec_flba => blk: {
                const vs = try a.alloc([]const u8, n);
                for (vs, 0..) |*v, i| v.* = if (i == 0) tc.b[0] else if (i == 1) tc.b[1] else if (i == n - 1) tc.b[3] else tc.b[2];
                break :blk .{ .string = .{ .values = vs, .def_levels = &defs, .max_def = 1, .has_nulls = false } };
            },
        };
        const src = try std.fmt.allocPrint(a, "{s}/e{d}.parquet", .{ tmp.path, ci });
        const dst = try std.fmt.allocPrint(a, "{s}/e{d}_o.parquet", .{ tmp.path, ci });
        _ = try testWriteFile(a, src, .{ .elem = elem, .values = vals, .dict = tc.dict, .rgs = tc.rgs, .stats = .{ .min_value = tc.lo, .max_value = tc.hi, .is_min_value_exact = true, .is_max_value_exact = true, .null_count = 0 } });
        var meta = try testUpdateMeta(std.testing.allocator, a, std.testing.io, .{ .target = src, .output = dst, .where = tc.w, .set = tc.s });
        defer meta.deinit(a);
        for (0..tc.rgs) |ri| {
            const st = meta.row_groups.items[ri].columns.items[1].meta_data.?.statistics.?;
            try std.testing.expectEqual(@as(?bool, tc.want[ri][0]), st.is_min_value_exact);
            try std.testing.expectEqual(@as(?bool, tc.want[ri][1]), st.is_max_value_exact);
        }
    }
}

test "UPDATE SET enforces exact integer bounds across INT_8..INT_64 and UINT_8..UINT_64" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX file fixture");
    const column_mod = @import("../core/parquet/column.zig");
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const Spec = struct { phys: schema.Type, bits: i8, signed: bool, conv: schema.ConvertedType, lo: i128, hi: i128 };
    const specs = [_]Spec{
        .{ .phys = .INT32, .bits = 8, .signed = true, .conv = .INT_8, .lo = -128, .hi = 127 },
        .{ .phys = .INT32, .bits = 16, .signed = true, .conv = .INT_16, .lo = -32768, .hi = 32767 },
        .{ .phys = .INT32, .bits = 32, .signed = true, .conv = .INT_32, .lo = -2147483648, .hi = 2147483647 },
        .{ .phys = .INT64, .bits = 64, .signed = true, .conv = .INT_64, .lo = -9223372036854775808, .hi = 9223372036854775807 },
        .{ .phys = .INT32, .bits = 8, .signed = false, .conv = .UINT_8, .lo = 0, .hi = 255 },
        .{ .phys = .INT32, .bits = 16, .signed = false, .conv = .UINT_16, .lo = 0, .hi = 65535 },
        .{ .phys = .INT32, .bits = 32, .signed = false, .conv = .UINT_32, .lo = 0, .hi = 4294967295 },
        .{ .phys = .INT64, .bits = 64, .signed = false, .conv = .UINT_64, .lo = 0, .hi = 18446744073709551615 },
    };
    const common = [_]i128{ -1, 2147483648, 4294967295, 4294967296, 9223372036854775808 };

    for (specs, 0..) |sp, si| {
        const src = try std.fmt.allocPrint(a, "{s}/i{d}.parquet", .{ tmp.path, si });
        const dst = try std.fmt.allocPrint(a, "{s}/i{d}_o.parquet", .{ tmp.path, si });
        const elem: schema.SchemaElement = .{ .type = sp.phys, .type_length = null, .repetition_type = .REQUIRED, .name = "x", .num_children = null, .scale = null, .precision = null, .field_id = null, .converted_type = sp.conv, .logical_type = .{ .INTEGER = .{ .bitWidth = sp.bits, .isSigned = sp.signed } } };
        const orig = try testWriteFile(a, src, .{ .elem = elem, .values = if (sp.phys == .INT32) .{ .i32 = .{ .values = &.{ 1, 2 } } } else .{ .i64 = .{ .values = &.{ 1, 2 } } } });
        const probes = [_]i128{ sp.lo - 1, sp.lo, sp.hi, sp.hi + 1 } ++ common;
        for (probes) |v| {
            const set = try std.fmt.allocPrint(a, "x = {d}", .{v});
            if (v >= sp.lo and v <= sp.hi) {
                var meta = try testUpdateMeta(std.testing.allocator, a, std.testing.io, .{ .target = src, .output = dst, .where = "id = 0", .set = set });
                defer meta.deinit(a);
                const cm = meta.row_groups.items[0].columns.items[1].meta_data.?;
                const slice = (try local_fs.readFile(a, dst))[@intCast(cm.dictionary_page_offset orelse cm.data_page_offset)..][0..@intCast(cm.total_compressed_size)];
                const opts = column_mod.chunkOptions(.{}, &meta, cm);
                const lvls = meta.storedLevels(cm.leaf).?;
                const actual: i128 = if (sp.phys == .INT32) blk: {
                    var r = column_mod.ColumnChunkReader(i32).initWithOptions(slice, cm.codec, lvls, a, opts, null);
                    const vs = (try r.readAll(2)).values;
                    try std.testing.expectEqual(@as(i32, 2), vs[1]);
                    break :blk if (sp.signed) vs[0] else @as(u32, @bitCast(vs[0]));
                } else blk: {
                    var r = column_mod.ColumnChunkReader(i64).initWithOptions(slice, cm.codec, lvls, a, opts, null);
                    const vs = (try r.readAll(2)).values;
                    try std.testing.expectEqual(@as(i64, 2), vs[1]);
                    break :blk if (sp.signed) vs[0] else @as(u64, @bitCast(vs[0]));
                };
                try std.testing.expectEqual(v, actual);
            } else {
                var problem: Problem = .{};
                try std.testing.expectError(error.UpdateRefused, testRun(std.testing.allocator, std.testing.io, .{ .target = src, .where = "id = 0", .set = set }, &problem));
                try std.testing.expectEqualStrings("SET x: the value is not one the column's type holds exactly", problem.text());
                try std.testing.expectEqualSlices(u8, orig, try local_fs.readFile(a, src));
            }
        }
    }
}

test "UPDATE adjusts FLOAT and DOUBLE chunk nan_count and leaves absent or impossible counts absent" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX file fixture");
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const nan = std.math.nan(f64);
    const n: usize = 64;
    const defs: [n]u32 = @splat(1);
    const Case = struct { f64_: bool, dict: bool, rgs: usize = 1, n_rows: usize = n, v0: f64, v1: f64, v2: f64, nc: ??i64 = null, w: []const u8, s: []const u8, want: [2]?i64 };
    const cases = [_]Case{
        // Unrelated finite row changed: keeps exact nan_count across FLOAT/DOUBLE, plain/dict, untouched 2nd RG.
        .{ .f64_ = true, .dict = false, .rgs = 2, .v0 = nan, .v1 = nan, .v2 = 5.0, .w = "id = 2", .s = "x = 6.0", .want = .{ 2, 2 } },
        .{ .f64_ = false, .dict = true, .v0 = nan, .v1 = 1.0, .v2 = 5.0, .w = "id = 2", .s = "x = 6.0", .want = .{ 1, null } },
        // One of two NaNs replaced by a finite number, untouched RG keeps 2.
        .{ .f64_ = true, .dict = true, .rgs = 2, .v0 = nan, .v1 = nan, .v2 = 5.0, .w = "id = 0", .s = "x = 6.0", .want = .{ 1, 2 } },
        // Last NaN replaced -> 0.
        .{ .f64_ = false, .dict = false, .v0 = nan, .v1 = 1.0, .v2 = 5.0, .w = "id = 0", .s = "x = 6.0", .want = .{ 0, null } },
        // Chunk holds only NaN + NULL afterwards -> nan_count preserved.
        .{ .f64_ = true, .dict = false, .n_rows = 2, .v0 = nan, .v1 = 1.0, .v2 = 1.0, .w = "id = 1", .s = "x = NULL", .want = .{ 1, null } },
        // Source without nan_count stays absent.
        .{ .f64_ = true, .dict = false, .v0 = nan, .v1 = 1.0, .v2 = 5.0, .nc = @as(?i64, null), .w = "id = 2", .s = "x = 6.0", .want = .{ null, null } },
        // Impossible adjusted count (negative or above present values) -> absent.
        .{ .f64_ = true, .dict = false, .v0 = nan, .v1 = 1.0, .v2 = 5.0, .nc = @as(?i64, 0), .w = "id = 0", .s = "x = 6.0", .want = .{ null, null } },
        .{ .f64_ = false, .dict = false, .v0 = nan, .v1 = 1.0, .v2 = 5.0, .nc = @as(?i64, 99), .w = "id = 2", .s = "x = 6.0", .want = .{ null, null } },
    };

    for (cases, 0..) |tc, ci| {
        const elem: schema.SchemaElement = .{ .type = if (tc.f64_) .DOUBLE else .FLOAT, .type_length = null, .repetition_type = .OPTIONAL, .name = "x", .num_children = null, .scale = null, .precision = null, .field_id = null };
        const vals = try testFloatVals(a, tc.f64_, tc.n_rows, defs[0..tc.n_rows], .{ tc.v0, tc.v1, tc.v2, tc.v2 });
        const src = try std.fmt.allocPrint(a, "{s}/n{d}.parquet", .{ tmp.path, ci });
        const dst = try std.fmt.allocPrint(a, "{s}/n{d}_o.parquet", .{ tmp.path, ci });
        _ = try testWriteFile(a, src, .{ .elem = elem, .values = vals, .dict = tc.dict, .rgs = tc.rgs, .nan_count = tc.nc });
        var meta = try testUpdateMeta(std.testing.allocator, a, std.testing.io, .{ .target = src, .output = dst, .where = tc.w, .set = tc.s });
        defer meta.deinit(a);
        for (0..tc.rgs) |ri| {
            try std.testing.expectEqual(tc.want[ri], meta.row_groups.items[ri].columns.items[1].meta_data.?.statistics.?.nan_count);
        }
    }
}

test "UPDATE refuses a file with two columns of the same path" {
    const same = "ci/fixtures/parquet/same_path.parquet";
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const len = try tmp.dir.realPathFile(std.testing.io, ".", &buf);
    const out = try std.fs.path.join(std.testing.allocator, &.{ buf[0..len], "out.parquet" });
    defer std.testing.allocator.free(out);
    var problem: Problem = .{};
    const req: TestRequest = .{ .target = same, .where = "n = 3", .set = "n = 4", .output = out };
    try std.testing.expectError(error.UpdateRefused, testRun(std.testing.allocator, std.testing.io, req, &problem));
    try std.testing.expect(std.mem.indexOf(u8, problem.text(), "`a.b`") != null);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(std.testing.io, "out.parquet", .{}));
}

test "UPDATE refuses a non-NULL value on a Parquet NULL (UNKNOWN) column and leaves SET NULL unchanged" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX file fixture");
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const elem: schema.SchemaElement = .{ .type = .INT32, .type_length = null, .repetition_type = .OPTIONAL, .name = "h", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = .{ .UNKNOWN = .{} } };
    const src = try std.fmt.allocPrint(a, "{s}/null_col.parquet", .{tmp.path});
    const orig = try testWriteFile(a, src, .{ .elem = elem, .values = .{ .i32 = .{ .values = &.{ 0, 0 }, .def_levels = &.{ 0, 0 }, .max_def = 1, .has_nulls = true } } });
    var problem: Problem = .{};
    try std.testing.expectError(error.UpdateRefused, testRun(std.testing.allocator, std.testing.io, .{ .target = src, .where = "id = 0", .set = "h = 42" }, &problem));
    try std.testing.expectEqualStrings("SET h: UPDATE of a NULL column is not supported", problem.text());
    try std.testing.expectEqualSlices(u8, orig, try local_fs.readFile(a, src));
    const noop = try testRun(std.testing.allocator, std.testing.io, .{ .target = src, .where = "id = 0", .set = "h = NULL" }, &problem);
    try std.testing.expect(noop.unchanged);

    // Dictionary-encoded NULL column (PyArrow shape) gets the same refusal before touching pages.
    try std.Io.Dir.cwd().copyFile("ci/fixtures/parquet/mixed_null_type.parquet", tmp.dir, "pa_null.parquet", std.testing.io, .{});
    const pa = try std.fmt.allocPrint(a, "{s}/pa_null.parquet", .{tmp.path});
    const pa_orig = try local_fs.readFile(a, pa);
    try std.testing.expectError(error.UpdateRefused, testRun(std.testing.allocator, std.testing.io, .{ .target = pa, .where = "h IS NULL", .set = "h = 42" }, &problem));
    try std.testing.expectEqualStrings("SET h: UPDATE of a NULL column is not supported", problem.text());
    try std.testing.expectEqualSlices(u8, pa_orig, try local_fs.readFile(a, pa));
}

test "UPDATE patches OffsetIndex per-page unencoded byte counts even when page deltas cancel" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX file fixture");
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const n: usize = 64;
    const vs = try a.alloc([]const u8, n);
    @memset(vs, "bb");
    vs[0] = "a";
    vs[n - 1] = "abcdefghi";
    const elem: schema.SchemaElement = .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = .{ .STRING = .{} }, .converted_type = .UTF8 };
    const src = try std.fmt.allocPrint(a, "{s}/oi.parquet", .{tmp.path});
    const dst = try std.fmt.allocPrint(a, "{s}/oi_o.parquet", .{tmp.path});
    _ = try testWriteFile(a, src, .{ .elem = elem, .values = .{ .string = .{ .values = vs } }, .unencoded_pages = &.{ 63, 71 } });
    var meta = try testUpdateMeta(std.testing.allocator, a, std.testing.io, .{ .target = src, .output = dst, .where = "id IN (0, 63)", .set = "s = 'hello'" });
    defer meta.deinit(a);
    const ch = meta.row_groups.items[0].columns.items[1];
    const got = try local_fs.readFile(a, dst);
    const fields = try patch.fieldsOf(a, got[@intCast(ch.offset_index_offset.?)..][0..@intCast(ch.offset_index_length.?)]);
    try std.testing.expectEqualSlices(i64, &.{ 67, 67 }, try readI64s(a, patch.find(fields, 2).?.raw));
}
