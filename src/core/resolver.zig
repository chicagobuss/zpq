//! What a column's name in an expression stands for: a column of a table, or a slot of a step's input.
//!
//! In a tree that is being bound, a slot has a name too, `slot{d}` (`engine/meaning/tree.zig`), and `SchemaResolver`
//! reads it.
const std = @import("std");
const schema = @import("schema.zig");
const types = @import("types.zig");
const metadata = @import("parquet/metadata.zig");
const parquet_meaning = @import("parquet/meaning.zig");
const Diag = @import("diag.zig").Diag;

pub const ResolvedColumn = struct {
    slot: usize,
    /// Format-neutral field (`name`, `meaning`, `nullable`), populated whenever the column's type is supported.
    field: ?types.Field = null,
    repeated: bool = false,
};

pub const Resolver = struct {
    ctx: *const anyopaque,
    resolve_fn: *const fn (ctx: *const anyopaque, name: []const u8, diag: ?*Diag) anyerror!ResolvedColumn,
    /// Optional Parquet metadata when backed by a Parquet file (null for `SchemaResolver`).
    meta: ?*const schema.FileMetaData = null,

    /// A dotted string such as `r.key` is a nested Parquet leaf path, not a table's column.
    pub fn resolveName(self: Resolver, name: []const u8, diag: ?*Diag) anyerror!ResolvedColumn {
        return self.resolve_fn(self.ctx, name, diag);
    }
};

/// Inline, zero-allocation resolver for a single Parquet table schema.
pub const SingleTableResolver = struct {
    meta: *const schema.FileMetaData,

    pub fn init(meta: *const schema.FileMetaData) SingleTableResolver {
        return .{ .meta = meta };
    }

    pub fn resolver(self: *const SingleTableResolver) Resolver {
        return .{ .ctx = self, .resolve_fn = resolveImpl, .meta = self.meta };
    }

    fn resolveImpl(ctx: *const anyopaque, name: []const u8, diag: ?*Diag) anyerror!ResolvedColumn {
        const self: *const SingleTableResolver = @ptrCast(@alignCast(ctx));
        const col_idx = metadata.resolveColumn(self.meta, name) catch |err| {
            Diag.setColumn(diag, metadata.unquoteIdent(name));
            return err;
        };
        var walk: schema.LeafIterator = undefined;
        const leaf = self.meta.leafAt(col_idx, &walk) orelse {
            Diag.setColumn(diag, metadata.unquoteIdent(name));
            return error.UnknownColumn;
        };
        const field: ?types.Field = if (parquet_meaning.meaningOf(leaf.element)) |m|
            .{ .name = leaf.element.name, .meaning = m, .nullable = leaf.max_def > 0 }
        else
            null;
        return .{ .slot = col_idx, .field = field, .repeated = leaf.max_rep > 0 };
    }
};

/// Inline, zero-allocation resolver of `"slot{d}"` names over a format-neutral `types.Schema`: to the place that
/// `reads` has the slot at.
pub const SchemaResolver = struct {
    fields: types.Schema,
    reads: []const usize,

    pub fn initSlots(fields: types.Schema, reads: []const usize) SchemaResolver {
        return .{ .fields = fields, .reads = reads };
    }

    pub fn resolver(self: *const SchemaResolver) Resolver {
        return .{ .ctx = self, .resolve_fn = resolveImpl };
    }

    fn resolveImpl(ctx: *const anyopaque, written: []const u8, _: ?*Diag) anyerror!ResolvedColumn {
        const self: *const SchemaResolver = @ptrCast(@alignCast(ctx));
        const name = metadata.unquoteIdent(written);
        if (!std.mem.startsWith(u8, name, "slot")) return error.UnknownColumn;
        const slot = std.fmt.parseInt(usize, name["slot".len..], 10) catch return error.UnknownColumn;
        if (slot >= self.fields.len) return error.UnknownColumn;
        const at = std.mem.indexOfScalar(usize, self.reads, slot) orelse return error.UnknownColumn;
        return .{ .slot = at, .field = self.fields[slot] };
    }
};

test "SingleTableResolver resolves leaf slots and nullability" {
    const t = std.testing;
    var elems = [_]schema.SchemaElement{
        .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null },
        .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "k", .num_children = null, .scale = null, .precision = null, .field_id = null },
        .{ .type = .INT64, .type_length = null, .repetition_type = .OPTIONAL, .name = "v", .num_children = null, .scale = null, .precision = null, .field_id = null },
    };
    var meta: schema.FileMetaData = .{
        .version = 1,
        .schema = .initBuffer(&elems),
        .num_rows = 0,
        .created_by = null,
        .row_groups = .empty,
    };
    meta.schema.items = &elems;

    const str = SingleTableResolver.init(&meta);
    const r = str.resolver();

    const k = try r.resolveName("k", null);
    try t.expectEqual(@as(usize, 0), k.slot);
    try t.expect(!k.field.?.nullable);
    try t.expect(!k.repeated);

    const v = try r.resolveName("v", null);
    try t.expectEqual(@as(usize, 1), v.slot);
    try t.expect(v.field.?.nullable);

    try t.expectError(error.UnknownColumn, r.resolveName("w", null));
}
