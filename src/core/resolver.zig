//! Slot-based column resolver for single-table and multi-table scopes.
//!
//! Columns resolve once to `(scope, occurrence, slot, elem, nullable, repeated)`
//! and are never turned back into a name to be looked up again. Keeping
//! `qualifier` separate from `name` preserves the distinction between
//! `a."b.c"` and `"a.b".c`; distinct `occurrence` IDs preserve independent
//! identities and nullability across self-joins (`t a LEFT JOIN t b`).
const std = @import("std");
const schema = @import("schema.zig");
const types = @import("types.zig");
const metadata = @import("parquet/metadata.zig");
const parquet_meaning = @import("parquet/meaning.zig");
const Diag = @import("diag.zig").Diag;

pub const ScopeId = u32;
pub const OccurrenceId = u32;
pub const SlotId = usize;

pub const ColumnRef = struct {
    qualifier: ?[]const u8 = null,
    name: []const u8,

    /// Build a reference for a single-table path, where a dotted string such as
    /// `r.key` is a nested Parquet leaf path rather than a table qualifier.
    pub fn unqualified(raw: []const u8) ColumnRef {
        return .{ .qualifier = null, .name = raw };
    }
};

pub const ResolvedColumn = struct {
    scope: ScopeId = 0,
    occurrence: OccurrenceId = 0,
    slot: SlotId,
    /// Parquet element when resolved from a Parquet file; null when resolved from `types.Schema`.
    elem: ?schema.SchemaElement = null,
    /// Format-neutral field (`name`, `meaning`, `nullable`), populated whenever the column's type is supported.
    field: ?types.Field = null,
    nullable: bool,
    repeated: bool = false,
};

pub const LabelError = error{ OutOfMemory, DuplicateOutputColumn };

pub const Resolver = struct {
    ctx: *const anyopaque,
    resolve_fn: *const fn (ctx: *const anyopaque, ref: ColumnRef, diag: ?*Diag) anyerror!ResolvedColumn,
    label_fn: *const fn (ctx: *const anyopaque, arena: std.mem.Allocator, slot: SlotId) LabelError![]const u8,
    field_fn: ?*const fn (ctx: *const anyopaque, slot: SlotId) anyerror!types.Field = null,
    slot_count: usize,
    /// Optional Parquet metadata when backed by a Parquet file (null for `SchemaResolver`).
    meta: ?*const schema.FileMetaData = null,

    pub fn resolve(self: Resolver, ref: ColumnRef, diag: ?*Diag) anyerror!ResolvedColumn {
        return self.resolve_fn(self.ctx, ref, diag);
    }

    pub fn resolveName(self: Resolver, name: []const u8, diag: ?*Diag) anyerror!ResolvedColumn {
        return self.resolve_fn(self.ctx, ColumnRef.unqualified(name), diag);
    }

    pub fn label(self: Resolver, arena: std.mem.Allocator, slot: SlotId) LabelError![]const u8 {
        return self.label_fn(self.ctx, arena, slot);
    }

    /// Fallible field lookup by slot index (format-neutral across `SchemaResolver` and `SingleTableResolver`).
    pub fn fieldAt(self: Resolver, slot: SlotId) anyerror!types.Field {
        if (self.field_fn) |f| return f(self.ctx, slot);
        const file = self.meta orelse return error.UnknownColumn;
        const elem = metadata.leafSchemaElement(file, slot) orelse return error.UnknownColumn;
        const m = parquet_meaning.meaningOf(&elem) orelse return error.UnsupportedColumnType;
        var walk: schema.LeafIterator = undefined;
        const leaf = file.leafAt(slot, &walk);
        const nullable = if (leaf) |l| l.max_def > 0 else elem.repetition_type != .REQUIRED;
        return .{ .name = elem.name, .meaning = m, .nullable = nullable };
    }
};

/// Inline, zero-allocation resolver for a single Parquet table schema.
pub const SingleTableResolver = struct {
    meta: *const schema.FileMetaData,

    pub fn init(meta: *const schema.FileMetaData) SingleTableResolver {
        return .{ .meta = meta };
    }

    pub fn resolver(self: *const SingleTableResolver) Resolver {
        return .{
            .ctx = self,
            .resolve_fn = resolveImpl,
            .label_fn = labelImpl,
            .field_fn = fieldImpl,
            .slot_count = metadata.leafCount(self.meta),
            .meta = self.meta,
        };
    }

    fn resolveImpl(ctx: *const anyopaque, ref: ColumnRef, diag: ?*Diag) anyerror!ResolvedColumn {
        const self: *const SingleTableResolver = @ptrCast(@alignCast(ctx));
        if (ref.qualifier != null) {
            if (diag) |d| d.unknown.set(ref.name);
            return error.UnknownColumn;
        }
        const col_idx = metadata.resolveColumn(self.meta, ref.name) catch |err| return err;
        const elem = metadata.leafSchemaElement(self.meta, col_idx) orelse return error.UnknownColumn;
        var walk: schema.LeafIterator = undefined;
        const leaf = self.meta.leafAt(col_idx, &walk);
        const max_def = if (leaf) |l| l.max_def else @intFromBool(elem.repetition_type != .REQUIRED);
        const max_rep = if (leaf) |l| l.max_rep else 0;
        const nullable = max_def > 0;
        const field: ?types.Field = if (parquet_meaning.meaningOf(&elem)) |m|
            .{ .name = elem.name, .meaning = m, .nullable = nullable }
        else
            null;
        return .{
            .scope = 0,
            .occurrence = 0,
            .slot = col_idx,
            .elem = elem,
            .field = field,
            .nullable = nullable,
            .repeated = max_rep > 0,
        };
    }

    fn fieldImpl(ctx: *const anyopaque, slot: SlotId) anyerror!types.Field {
        const self: *const SingleTableResolver = @ptrCast(@alignCast(ctx));
        const elem = metadata.leafSchemaElement(self.meta, slot) orelse return error.UnknownColumn;
        const m = parquet_meaning.meaningOf(&elem) orelse return error.UnsupportedColumnType;
        var walk: schema.LeafIterator = undefined;
        const leaf = self.meta.leafAt(slot, &walk);
        const nullable = if (leaf) |l| l.max_def > 0 else elem.repetition_type != .REQUIRED;
        return .{ .name = elem.name, .meaning = m, .nullable = nullable };
    }

    fn labelImpl(ctx: *const anyopaque, arena: std.mem.Allocator, slot: SlotId) LabelError![]const u8 {
        const self: *const SingleTableResolver = @ptrCast(@alignCast(ctx));
        return (try metadata.leafLabel(arena, self.meta, slot)) orelse
            std.debug.panic("slot {d} not in schema", .{slot});
    }
};

/// Inline, zero-allocation resolver over a format-neutral `types.Schema` (no Parquet `FileMetaData`).
/// When `slot_names` is true, resolves `"slot{d}"` names (optionally remapped to local `0..reads.len-1` indices
/// via `reads`); otherwise resolves by `fields[i].name`.
pub const SchemaResolver = struct {
    fields: types.Schema,
    slot_names: bool = false,
    reads: ?[]const usize = null,

    pub fn init(fields: types.Schema) SchemaResolver {
        return .{ .fields = fields };
    }

    pub fn initSlots(fields: types.Schema, reads: ?[]const usize) SchemaResolver {
        return .{ .fields = fields, .slot_names = true, .reads = reads };
    }

    pub fn resolver(self: *const SchemaResolver) Resolver {
        return .{
            .ctx = self,
            .resolve_fn = resolveImpl,
            .label_fn = labelImpl,
            .field_fn = fieldImpl,
            .slot_count = if (self.reads) |rs| rs.len else self.fields.len,
            .meta = null,
        };
    }

    fn resolveImpl(ctx: *const anyopaque, ref: ColumnRef, diag: ?*Diag) anyerror!ResolvedColumn {
        const self: *const SchemaResolver = @ptrCast(@alignCast(ctx));
        const name = metadata.unquoteIdent(ref.name);
        if (ref.qualifier != null) {
            if (diag) |d| d.unknown.set(name);
            return error.UnknownColumn;
        }
        if (self.slot_names) {
            if (!std.mem.startsWith(u8, name, "slot")) return error.UnknownColumn;
            const schema_slot = std.fmt.parseInt(usize, name["slot".len..], 10) catch return error.UnknownColumn;
            if (schema_slot >= self.fields.len) return error.UnknownColumn;
            const out_slot = if (self.reads) |rs|
                std.mem.indexOfScalar(usize, rs, schema_slot) orelse return error.UnknownColumn
            else
                schema_slot;
            const f = self.fields[schema_slot];
            return .{
                .scope = 0,
                .occurrence = 0,
                .slot = out_slot,
                .elem = null,
                .field = f,
                .nullable = f.nullable,
                .repeated = false,
            };
        }
        var found: ?usize = null;
        for (self.fields, 0..) |f, i| {
            if (std.mem.eql(u8, f.name, name)) {
                if (found != null) return error.AmbiguousColumn;
                found = i;
            }
        }
        const schema_slot = found orelse {
            if (diag) |d| d.unknown.set(name);
            return error.UnknownColumn;
        };
        const out_slot = if (self.reads) |rs|
            std.mem.indexOfScalar(usize, rs, schema_slot) orelse return error.UnknownColumn
        else
            schema_slot;
        const f = self.fields[schema_slot];
        return .{
            .scope = 0,
            .occurrence = 0,
            .slot = out_slot,
            .elem = null,
            .field = f,
            .nullable = f.nullable,
            .repeated = false,
        };
    }

    fn fieldImpl(ctx: *const anyopaque, slot: SlotId) anyerror!types.Field {
        const self: *const SchemaResolver = @ptrCast(@alignCast(ctx));
        const schema_slot = if (self.reads) |rs| blk: {
            if (slot >= rs.len) return error.UnknownColumn;
            break :blk rs[slot];
        } else slot;
        if (schema_slot >= self.fields.len) return error.UnknownColumn;
        return self.fields[schema_slot];
    }

    fn labelImpl(ctx: *const anyopaque, _: std.mem.Allocator, slot: SlotId) LabelError![]const u8 {
        const self: *const SchemaResolver = @ptrCast(@alignCast(ctx));
        const schema_slot = if (self.reads) |rs| rs[slot] else slot;
        return self.fields[schema_slot].name;
    }
};

test "SingleTableResolver resolves leaf slots, nullability, and rejects qualifiers" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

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
    try t.expectEqual(@as(usize, 2), r.slot_count);

    const k = try r.resolveName("k", null);
    try t.expectEqual(@as(ScopeId, 0), k.scope);
    try t.expectEqual(@as(OccurrenceId, 0), k.occurrence);
    try t.expectEqual(@as(SlotId, 0), k.slot);
    try t.expect(!k.nullable);
    try t.expect(!k.repeated);
    try t.expectEqualStrings("k", try r.label(a, k.slot));

    const v = try r.resolveName("v", null);
    try t.expectEqual(@as(SlotId, 1), v.slot);
    try t.expect(v.nullable);
    try t.expectEqualStrings("v", try r.label(a, v.slot));

    try t.expectError(error.UnknownColumn, r.resolve(.{ .qualifier = "a", .name = "k" }, null));
}
