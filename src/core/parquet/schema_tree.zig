//! Tree representation of a Parquet schema for nested-type support.
//!
//! The on-wire thrift schema is a flat DFS-ordered list of
//! SchemaElements. For flat schemas, every non-root element is a leaf
//! and the index into the list (minus 1) is also the column-chunk
//! index — so direct list access works. For nested schemas (struct,
//! list, map), GROUP nodes are interleaved into the list and the
//! direct-index assumption silently produces wrong column lookups.
//!
//! This module builds a tree once at `metadata.open` time and
//! provides the navigation and projection primitives that nested-
//! aware code paths need. The flat thrift list (in `core/schema.zig`)
//! stays as the on-wire serialisation; we round-trip back to it via
//! `writeFlatThrift` at footer-write time.
//!
//! Comparable implementations:
//!   - hardwood's `dev.hardwood.schema.SchemaNode` /
//!     `FileSchema.columnPathToIndex` (sealed-interface tree + map)
//!   - polars-parquet's `SchemaDescriptor` (`fields: Vec<ParquetType>`
//!     for the tree + `leaves: Vec<ColumnDescriptor>` for chunk-index
//!     access)
//!
//! Both build a tree at parse time and treat the flat thrift as a
//! serialisation format only. We do the same.

const std = @import("std");
const schema = @import("../schema.zig");

pub const Error = error{
    EmptySchema,
    MalformedListAnnotation,
    MalformedMapAnnotation,
    DuplicatePath,
    TruncatedFlat,
    BadLeafIndex,
} || std.mem.Allocator.Error;

pub const GroupKind = enum {
    /// Plain struct: zero or more children, no LIST/MAP annotation.
    struct_,
    /// LIST: child is `[REPEATED group { element_or_item }]`.
    list,
    /// Modern MAP: child is `[REPEATED group { key, value }]`. We
    /// fold the legacy `MAP_KEY_VALUE` converted-type variant into
    /// this same kind — the wire shape is identical.
    map,
    /// Future-proofing for parquet 2.13 Variant logical type. Not
    /// yet emitted by the builder; defined here so consumers can
    /// switch on the full enum without it changing under them.
    variant,
};

pub const PrimitiveNode = struct {
    /// Leaf field name. Borrowed from the source thrift bytes (which
    /// outlive the tree under our arena lifecycle).
    name: []const u8,
    /// Full path from root, in DFS order. Each element borrowed from
    /// the source thrift. `path[path.len - 1] == name`.
    path: []const []const u8,
    type: schema.Type,
    repetition: schema.FieldRepetitionType,
    logical_type: ?schema.LogicalType = null,
    logical_type_raw: []const u8 = &.{},
    converted_type: ?schema.ConvertedType = null,
    type_length: ?i32 = null,
    scale: ?i32 = null,
    precision: ?i32 = null,
    field_id: ?i32 = null,
    /// Index into a row group's `columns` list. Same number that
    /// existing fastpath / metadata code uses for "column index."
    column_index: u32,
    /// Pre-computed level bounds. `max_def` accounts for every
    /// non-REQUIRED ancestor + self; `max_rep` counts REPEATED.
    max_def: u8,
    max_rep: u8,
};

pub const GroupNode = struct {
    name: []const u8,
    repetition: schema.FieldRepetitionType,
    logical_type: ?schema.LogicalType = null,
    logical_type_raw: []const u8 = &.{},
    converted_type: ?schema.ConvertedType = null,
    children: []const Node,
    kind: GroupKind,
};

pub const Node = union(enum) {
    primitive: PrimitiveNode,
    group: GroupNode,
};

/// Full tree built from a parsed thrift schema list.
pub const SchemaTree = struct {
    /// Root group. `root.name` is whatever the thrift recorded as the
    /// schema's "message" name (typically "schema" or
    /// "spark_schema"). `root.children` are the top-level fields.
    root: GroupNode,
    /// All leaves in column-chunk order. `leaves[i]` is the
    /// PrimitiveNode for column chunk `i` in any row group.
    leaves: []const PrimitiveNode,
    /// Captures whether the source thrift had `repetition_type = null`
    /// or some explicit value on the root element. Round-trip lossless.
    root_source_repetition: ?schema.FieldRepetitionType = null,

    /// Build the tree from a parsed flat thrift schema list.
    /// `flat[0]` must be the root GROUP. All allocations land on
    /// `arena`; the tree's lifetime equals the arena's.
    pub fn build(
        arena: std.mem.Allocator,
        flat: []const schema.SchemaElement,
    ) Error!SchemaTree {
        if (flat.len == 0) return error.EmptySchema;

        var b: Builder = .{
            .arena = arena,
            .flat = flat,
            .pos = 0,
        };

        // Root: pop directly so the path stack starts empty.
        const root_elem = flat[b.pos];
        b.pos += 1;
        const root_children_count: usize = if (root_elem.num_children) |nc|
            @intCast(nc)
        else
            0;
        const root_children = try b.buildChildren(root_children_count, 0, 0);

        const tree = SchemaTree{
            // Root preserves whatever the source had (some writers
            // record `repetition_type = null` here, others write
            // REQUIRED — we round-trip whichever).
            .root_source_repetition = root_elem.repetition_type,
            .root = .{
                .name = root_elem.name,
                .repetition = root_elem.repetition_type orelse .REQUIRED,
                .logical_type = root_elem.logical_type,
                .logical_type_raw = root_elem.logical_type_raw,
                .converted_type = root_elem.converted_type,
                .children = root_children,
                .kind = .struct_,
            },
            .leaves = try b.leaves.toOwnedSlice(arena),
        };

        if (b.pos != flat.len) return error.TruncatedFlat;
        return tree;
    }
};

// ============================================================
// Builder — single DFS pass over the flat thrift list
// ============================================================

const Builder = struct {
    arena: std.mem.Allocator,
    flat: []const schema.SchemaElement,
    pos: usize = 0,
    leaves: std.ArrayList(PrimitiveNode) = .empty,
    /// `.`-joined path of every leaf so far, to find a duplicate without comparing every pair.
    joined_paths: std.StringHashMapUnmanaged(void) = .empty,
    /// Active path during DFS; `path_stack.items` is a snapshot of
    /// the path from root down to the current cursor.
    path_stack: std.ArrayList([]const u8) = .empty,

    fn buildChildren(
        self: *Builder,
        n: usize,
        parent_def: u8,
        parent_rep: u8,
    ) Error![]const Node {
        // A child count past the end of the flat list is truncated, whatever it claims; don't allocate for it.
        if (n > self.flat.len - self.pos) return error.TruncatedFlat;
        const out = try self.arena.alloc(Node, n);
        var i: usize = 0;
        while (i < n) : (i += 1) {
            out[i] = try self.buildOne(parent_def, parent_rep);
        }
        return out;
    }

    fn buildOne(self: *Builder, parent_def: u8, parent_rep: u8) Error!Node {
        if (self.pos >= self.flat.len) return error.TruncatedFlat;
        const elem = self.flat[self.pos];
        self.pos += 1;

        // Accumulate def/rep from this element's own repetition type.
        // Per parquet: max_def += 1 unless REQUIRED; max_rep += 1 if REPEATED.
        const rt: schema.FieldRepetitionType = elem.repetition_type orelse .REQUIRED;
        // Footer open bounds the nesting depth (metadata.max_schema_depth); checked anyway, since a tree can be
        // built from a schema list that never went through it.
        const here_def: u8 = std.math.add(u8, parent_def, if (rt == .REQUIRED) 0 else 1) catch return error.TruncatedFlat;
        const here_rep: u8 = std.math.add(u8, parent_rep, if (rt == .REPEATED) 1 else 0) catch return error.TruncatedFlat;

        try self.path_stack.append(self.arena, elem.name);
        defer _ = self.path_stack.pop();

        const has_children = if (elem.num_children) |nc| nc > 0 else false;

        if (!has_children) {
            // Primitive leaf.
            const path_copy = try self.arena.dupe([]const u8, self.path_stack.items);
            const column_index: u32 = @intCast(self.leaves.items.len);

            const phys_type = elem.type orelse return error.TruncatedFlat;
            const leaf: PrimitiveNode = .{
                .name = elem.name,
                .path = path_copy,
                .type = phys_type,
                .repetition = rt,
                .logical_type = elem.logical_type,
                .logical_type_raw = elem.logical_type_raw,
                .converted_type = elem.converted_type,
                .type_length = elem.type_length,
                .scale = elem.scale,
                .precision = elem.precision,
                .field_id = elem.field_id,
                .column_index = column_index,
                .max_def = here_def,
                .max_rep = here_rep,
            };
            try self.leaves.append(self.arena, leaf);
            try checkLeafPath(self.arena, &self.joined_paths, self.leaves.items, column_index);

            return .{ .primitive = leaf };
        }

        // Group.
        const child_count: usize = @intCast(elem.num_children.?);
        const children = try self.buildChildren(child_count, here_def, here_rep);
        const kind = classifyGroupKind(elem, children);
        return .{ .group = .{
            .name = elem.name,
            .repetition = rt,
            .logical_type = elem.logical_type,
            .logical_type_raw = elem.logical_type_raw,
            .converted_type = elem.converted_type,
            .children = children,
            .kind = kind,
        } };
    }
};

fn classifyGroupKind(
    elem: schema.SchemaElement,
    _: []const Node,
) GroupKind {
    if (elem.converted_type) |ct| switch (ct) {
        .LIST => return .list,
        .MAP, .MAP_KEY_VALUE => return .map,
        else => {},
    };
    if (elem.logical_type) |lt| switch (lt) {
        .LIST => return .list,
        .MAP => return .map,
        else => {},
    };
    return .struct_;
}

/// Reject `leaves[idx]` if an earlier leaf has its path, segment for segment: a duplicate field. `seen` holds the
/// `.`-joined paths so far. Distinct paths can join alike (a top-level column `a.b` and the field `b` of a group `a`),
/// so only a joined collision, which is rare, costs a rescan.
fn checkLeafPath(
    arena: std.mem.Allocator,
    seen: *std.StringHashMapUnmanaged(void),
    leaves: []const PrimitiveNode,
    idx: u32,
) Error!void {
    const path = leaves[idx].path;
    const gop = try seen.getOrPut(arena, try joinPath(arena, path));
    if (!gop.found_existing) return;
    for (leaves[0..idx]) |l| if (pathsEql(l.path, path)) return error.DuplicatePath;
}

fn pathsEql(a: []const []const u8, b: []const []const u8) bool {
    if (a.len != b.len) return false;
    for (a, b) |x, y| if (!std.mem.eql(u8, x, y)) return false;
    return true;
}

fn joinPath(arena: std.mem.Allocator, parts: []const []const u8) Error![]const u8 {
    if (parts.len == 0) return "";
    var total: usize = 0;
    for (parts) |p| total += p.len;
    total += parts.len - 1; // separators
    const out = try arena.alloc(u8, total);
    var pos: usize = 0;
    for (parts, 0..) |p, i| {
        if (i > 0) {
            out[pos] = '.';
            pos += 1;
        }
        @memcpy(out[pos..][0..p.len], p);
        pos += p.len;
    }
    return out;
}

const testing = std.testing;
const metadata = @import("metadata.zig");

fn readFile(arena: std.mem.Allocator, path: []const u8) ![]u8 {
    return metadata.readFileSlice(path, arena);
}

/// In-memory LIST<STRUCT{ts, code}> schema beside flat leaves (`id`, `score`):
/// `events.list.element.{ts,code}` has two repeated siblings with max_def=4, max_rep=1, and 4-part paths.
fn listOfStructSchema() [8]schema.SchemaElement {
    const base: schema.SchemaElement = .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var root = base;
    root.name = "schema";
    root.num_children = 3;

    var id = base;
    id.type = .INT64;
    id.repetition_type = .OPTIONAL;
    id.name = "id";

    var score = base;
    score.type = .DOUBLE;
    score.repetition_type = .OPTIONAL;
    score.name = "score";

    var events = base;
    events.repetition_type = .OPTIONAL;
    events.name = "events";
    events.converted_type = .LIST;
    events.num_children = 1;

    var list = base;
    list.repetition_type = .REPEATED;
    list.name = "list";
    list.num_children = 1;

    var element = base;
    element.repetition_type = .OPTIONAL;
    element.name = "element";
    element.num_children = 2;

    var ts = base;
    ts.type = .INT64;
    ts.repetition_type = .OPTIONAL;
    ts.name = "ts";

    var code = base;
    code.type = .INT32;
    code.repetition_type = .OPTIONAL;
    code.name = "code";

    return .{ root, id, score, events, list, element, ts, code };
}

test "build tree from flat fixture (nullable_mix.parquet)" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const file_bytes = try readFile(arena, "ci/fixtures/parquet/nullable_mix.parquet");
    const meta = try metadata.open(arena, file_bytes);
    const tree = try SchemaTree.build(arena, meta.schema.items);

    // Flat fixture: 11 leaves, all top-level OPTIONAL, max_def == 1, max_rep == 0.
    try testing.expectEqual(@as(usize, 11), tree.leaves.len);
    try testing.expectEqual(@as(usize, 11), tree.root.children.len);
    for (tree.leaves) |leaf| {
        try testing.expectEqual(@as(u8, 1), leaf.max_def);
        try testing.expectEqual(@as(u8, 0), leaf.max_rep);
        try testing.expectEqual(@as(usize, 1), leaf.path.len);
    }
}

test "build tree from nested fixtures (LIST, STRUCT, and MAP)" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // null_pages.parquet: flat (id, v), STRUCT (s.a, s.b), LIST (l.list.element).
    {
        const file_bytes = try readFile(arena, "ci/fixtures/parquet/null_pages.parquet");
        const meta = try metadata.open(arena, file_bytes);
        const tree = try SchemaTree.build(arena, meta.schema.items);
        try testing.expectEqual(@as(usize, 5), tree.leaves.len);
        try testing.expectEqual(@as(usize, 4), tree.root.children.len);

        const id = tree.leaves[0];
        try testing.expectEqualStrings("id", id.name);
        try testing.expectEqual(@as(u8, 1), id.max_def);
        try testing.expectEqual(@as(u8, 0), id.max_rep);
        try testing.expectEqual(@as(usize, 1), id.path.len);

        const s_a = tree.leaves[2];
        try testing.expectEqualStrings("a", s_a.name);
        try testing.expectEqual(@as(u8, 2), s_a.max_def);
        try testing.expectEqual(@as(u8, 0), s_a.max_rep);
        try testing.expectEqual(@as(usize, 2), s_a.path.len);
        try testing.expectEqualStrings("s", s_a.path[0]);

        const list_leaf = tree.leaves[4];
        try testing.expectEqual(@as(u8, 3), list_leaf.max_def);
        try testing.expectEqual(@as(u8, 1), list_leaf.max_rep);
        try testing.expectEqual(@as(usize, 3), list_leaf.path.len);
        try testing.expectEqualStrings("l", list_leaf.path[0]);
    }

    // nested_key_shape.parquet: MAP (tags.key_value.{key REQUIRED, value OPTIONAL}) + 4 flat leaves.
    {
        const file_bytes = try readFile(arena, "ci/fixtures/parquet/nested_key_shape.parquet");
        const meta = try metadata.open(arena, file_bytes);
        const tree = try SchemaTree.build(arena, meta.schema.items);
        try testing.expectEqual(@as(usize, 6), tree.leaves.len);
        try testing.expectEqual(@as(usize, 5), tree.root.children.len);

        const map_key = tree.leaves[0];
        try testing.expectEqualStrings("key", map_key.name);
        try testing.expectEqual(@as(u8, 2), map_key.max_def);
        try testing.expectEqual(@as(u8, 1), map_key.max_rep);
        try testing.expectEqualStrings("tags", map_key.path[0]);

        const map_val = tree.leaves[1];
        try testing.expectEqualStrings("value", map_val.name);
        try testing.expectEqual(@as(u8, 3), map_val.max_def);
        try testing.expectEqual(@as(u8, 1), map_val.max_rep);
    }

    // struct_fields.parquet: REQUIRED top-level, nested OPTIONAL struct (st.deep.{x,r}), REQUIRED struct (req.{n,o}).
    {
        const file_bytes = try readFile(arena, "ci/fixtures/parquet/struct_fields.parquet");
        const meta = try metadata.open(arena, file_bytes);
        const tree = try SchemaTree.build(arena, meta.schema.items);
        try testing.expectEqual(@as(usize, 8), tree.leaves.len);
        try testing.expectEqual(@as(usize, 3), tree.root.children.len);

        try testing.expectEqual(@as(u8, 0), tree.leaves[0].max_def); // id REQUIRED
        try testing.expectEqual(@as(u8, 3), tree.leaves[3].max_def); // st.deep.x OPTIONAL
        try testing.expectEqual(@as(u8, 2), tree.leaves[4].max_def); // st.deep.r REQUIRED inside optional groups
        try testing.expectEqual(@as(u8, 0), tree.leaves[6].max_def); // req.n REQUIRED inside REQUIRED group
        try testing.expectEqual(@as(u8, 1), tree.leaves[7].max_def); // req.o OPTIONAL inside REQUIRED group
    }

    // In-memory LIST<STRUCT{ts, code}>: two repeated siblings with max_def=4, max_rep=1, and 4-part paths.
    {
        const elems = listOfStructSchema();
        const tree = try SchemaTree.build(arena, &elems);
        try testing.expectEqual(@as(usize, 4), tree.leaves.len);
        try testing.expectEqual(@as(usize, 3), tree.root.children.len);

        for ([_]struct { usize, []const u8 }{ .{ 2, "ts" }, .{ 3, "code" } }) |pair| {
            const leaf = tree.leaves[pair[0]];
            try testing.expectEqualStrings(pair[1], leaf.name);
            try testing.expectEqual(@as(u8, 4), leaf.max_def);
            try testing.expectEqual(@as(u8, 1), leaf.max_rep);
            try testing.expectEqual(@as(usize, 4), leaf.path.len);
            try testing.expectEqualStrings("events", leaf.path[0]);
            try testing.expectEqualStrings(pair[1], leaf.path[3]);
        }
    }
}

test "leaf paths that join to the same dotted name" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const E = struct {
        fn root(n: i32) schema.SchemaElement {
            return .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = n, .scale = null, .precision = null, .field_id = null };
        }
        fn group(name: []const u8, n: i32) schema.SchemaElement {
            return .{ .type = null, .type_length = null, .repetition_type = .OPTIONAL, .name = name, .num_children = n, .scale = null, .precision = null, .field_id = null };
        }
        fn leaf(name: []const u8) schema.SchemaElement {
            return .{ .type = .INT64, .type_length = null, .repetition_type = .OPTIONAL, .name = name, .num_children = null, .scale = null, .precision = null, .field_id = null };
        }
    };

    // A top-level `a.b` beside a group `a` with a field `b`: both are columns, in either schema order.
    for ([_][]const schema.SchemaElement{
        &.{ E.root(2), E.leaf("a.b"), E.group("a", 1), E.leaf("b") },
        &.{ E.root(2), E.group("a", 1), E.leaf("b"), E.leaf("a.b") },
    }) |flat| {
        const tree = try SchemaTree.build(arena, flat);
        try testing.expectEqual(@as(usize, 2), tree.leaves.len);
    }

    // So are two nested leaves that join alike.
    const nested = try SchemaTree.build(arena, &.{ E.root(2), E.group("x", 1), E.leaf("y.z"), E.group("x.y", 1), E.leaf("z") });
    try testing.expectEqual(@as(usize, 2), nested.leaves.len);

    // The same path twice is still a duplicate field.
    try testing.expectError(error.DuplicatePath, SchemaTree.build(arena, &.{ E.root(2), E.leaf("k"), E.leaf("k") }));
    try testing.expectError(error.DuplicatePath, SchemaTree.build(arena, &.{ E.root(3), E.leaf("a.b"), E.group("a", 1), E.leaf("b"), E.leaf("a.b") }));
}
