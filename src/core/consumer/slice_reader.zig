const RowSubgroup = @import("types.zig").RowSubgroup;
const std = @import("std");
const metadata = @import("../parquet/metadata.zig");
const schema = @import("../schema.zig");
const column_mod = @import("../parquet/column.zig");
const column_view = @import("../parquet/column_view.zig");
const filter_ast = @import("../filter/ast.zig");
const filter_selection = @import("../filter/selection.zig");
const keyEql = @import("../bytes.zig").keyEql;
const decimal_mod = @import("../parquet/decimal.zig");
const int96_mod = @import("../parquet/int96.zig");
const core_memory = @import("../memory.zig");
const retained_pages = @import("../retained_pages.zig");
const invariant = @import("../invariant.zig");
const types = @import("types.zig");
const RGSrc = types.RGSrc;
const DecodeSite = types.DecodeSite;
const enterChunk = types.enterChunk;
const DecodeOptions = column_mod.DecodeOptions;
const DecodeScratch = column_mod.DecodeScratch;
const SliceScratch = @import("../parquet/page.zig").SliceScratch;
const flbaWidth = @import("column.zig").flbaWidth;
const widen = @import("column.zig").widen;
const liftLevels = @import("column.zig").liftLevels;
const valuesCol = @import("column.zig").valuesCol;
const codedCol = @import("column.zig").codedCol;
const chunkDictionary = @import("column.zig").chunkDictionary;

/// The values a first pass copied out of a byte-array chunk's pages for the rows that can still reach the fold: the
/// rows the filter had not rejected when the pages were read, that satisfy a LIKE every kept row satisfies. The second
/// pass replays them (`SliceReader.replay`) instead of decompressing the chunk again. Rows ascend. A row that is alive
/// but NULL, with no LIKE to reject it, is kept as a NULL (`nulls`): the replay gives it back as one. Every other row
/// is an empty string in the replay, and no fold reads one. Bounded by `cap`, which counts what the lists hold too: a
/// pass that would pass it stops keeping, sets `overflow`, and the second pass reads the pages as before.
pub const Kept = struct {
    rows: std.ArrayList(u32) = .empty,
    vals: std.ArrayList([]const u8) = .empty,
    nulls: std.ArrayList(u32) = .empty,
    bytes: usize = 0,
    cap: usize,
    overflow: bool = false,
    /// Row-group lifetime: the values outlive the first pass's windows.
    arena: std.mem.Allocator,
    /// The next entries of `rows` and `nulls` the replay has not yet handed out.
    cursor: usize = 0,
    null_cursor: usize = 0,
};

/// Windows served from a first pass's `Kept`, and first passes that outgrew their cap (for tests).
pub var test_replays: std.atomic.Value(usize) = .init(0);
pub var test_overflows: std.atomic.Value(usize) = .init(0);

/// One flat column chunk decoded a slice of rows at a time, into the lane `decodeWriteColumn` gives the whole chunk:
/// for a row group too big to hold decoded at once. Each reader keeps its own page buffers, so the memory held is a
/// slice of values plus a page per column (and a byte-array column's dictionary): fixed-width readers recycle theirs
/// (`scratch`); byte-array readers decode a page at a time onto `pages`, copy the slice's bytes out and free the page
/// once it is drained. A retained byte column keeps the dictionary on `dict_store` for the chunk and resets `pages`
/// between pages. Only decompression goes through `scratch`.
pub const SliceReader = struct {
    /// In place for the reader's life: a reader holds pointers into itself once it has decoded.
    raw: *Raw,
    scratch: *DecodeScratch,
    /// The scratch and page arena belong to the worker's `SliceScratch` and outlive this reader.
    retained: bool = false,
    /// A byte-array reader's page allocations (levels, delta lengths, reconstructed strings). Reset when a page drains.
    pages: *std.heap.ArenaAllocator,
    /// Retained byte-array dictionary. Chunk lifetime, not reset between pages.
    dict_store: ?*std.heap.ArenaAllocator = null,
    /// Non-retained byte-array dictionary until `holdDictionary`, and the probe's dictionary after `beginProbe`.
    held: std.mem.Allocator,
    dict_held: bool = false,
    /// Set by `chargePages`: what the pages draw from, and what the pages on `held` drew.
    page_budget: ?*core_memory.SharedBudget = null,
    held_drawn: usize = 0,
    levels: schema.Levels,
    dec: ?decimal_mod.Kind,
    exact_only: bool = false,
    /// A DECIMAL read through its dictionary codes where pages have them (`exact_tiles`), with the exact dictionary
    /// beside its scaled view; the scaled view is built once per dictionary, on `held`.
    exact_codes: bool = false,
    /// Unpack this column's dictionary codes inside the exact fold, when the slice sits in one all-present
    /// dictionary page. Filter columns stay buffered: the predicate reads them before the fold does.
    allow_stream: bool = false,
    /// Codes `pullStream` still owes the fold. Zero when this slice was buffered.
    stream_left: usize = 0,
    dec_dict: ?struct { src: usize, len: usize, scaled: []f64 } = null,
    float16: bool,
    int96: bool,
    /// How its values widen to the type the query reads (`FileMetaData.widened`).
    wide: ?schema.FileMetaData.Widened = null,
    /// The chunk's dictionary widened, on `held`: slices share it, as they share the stored one.
    wide_dict: ?column_view.Column = null,
    left: usize,
    /// Data pages `skip` passed over without decompressing them.
    pages_passed: usize = 0,
    /// Only the levels are read (see `levelsOnly`): a count(col)'s column, read as its whole-chunk path reads it.
    levels_only: bool = false,
    /// The chunk it reads, re-marked as each slice starts (`enterChunk`).
    site: DecodeSite,
    /// How a streamed byte-array column is copied out of its pages (`plan.fusion`); null reads it as it always was.
    fused: ?*Fused = null,
    /// Rows of this reader's sequence delivered so far.
    taken: usize = 0,
    /// When set, the values of a slice's last page borrow that page's buffer, and values from the dictionary borrow
    /// the dictionary, which lives as long as the reader. Only plain ones of the pages before the last, which are gone by
    /// then, are copied (`copyBytes`).
    borrow_page: bool = false,

    /// The LIKE leaf itself (ILIKE's fold included), matched as the filter matches it.
    pub const Prefilter = filter_ast.LikeMatch;

    pub const Fused = struct {
        /// A LIKE that every row the filter keeps satisfies: a page's values are checked while the page is in cache,
        /// and only the values that match are copied out of it.
        prefilter: ?Prefilter = null,
        /// Rows the filter has not rejected: the others are not copied (they are empty strings in the batch, and
        /// nothing reads them). Only with `keep`.
        active: ?*const filter_selection.SelectionVector = null,
        /// Keep what is copied for a later pass (`Kept`).
        keep: ?*Kept = null,
        /// Serve the rows from what an earlier pass kept; no page is read.
        replay: ?*Kept = null,
        /// The first row of the window being read.
        row0: usize = 0,
    };

    const Raw = union(enum) {
        i32: column_mod.ColumnChunkReader(i32),
        i64: column_mod.ColumnChunkReader(i64),
        f32: column_mod.ColumnChunkReader(f32),
        f64: column_mod.ColumnChunkReader(f64),
        boolean: column_mod.ColumnChunkReader(bool),
        bytes: column_mod.ColumnChunkReader([]const u8),
    };

    /// A reader of leaf `ci`, or null when the column has no sliced form (nested); the caller then decodes the row
    /// group whole. `a` holds the slices' bookkeeping and must live until the last slice is used.
    pub fn init(
        a: std.mem.Allocator,
        gpa: std.mem.Allocator,
        rg: *const schema.RowGroup,
        meta: *const schema.FileMetaData,
        src: RGSrc,
        ci: usize,
        decode_options_in: DecodeOptions,
    ) !?SliceReader {
        return initPooled(a, gpa, rg, meta, src, ci, decode_options_in, null);
    }

    /// As `init`. `pool`, when set, keeps the page scratch for the next row group.
    pub fn initPooled(
        a: std.mem.Allocator,
        gpa: std.mem.Allocator,
        rg: *const schema.RowGroup,
        meta: *const schema.FileMetaData,
        src: RGSrc,
        ci: usize,
        decode_options_in: DecodeOptions,
        pool: ?*SliceScratch,
    ) !?SliceReader {
        if (!supports(rg, meta, ci)) return null;
        enterChunk(rg, ci);
        const cm = rg.columns.items[ci].meta_data orelse return error.ColumnMetaMissing;
        const decode_options = column_mod.chunkOptions(decode_options_in, meta, cm);
        const levels = meta.storedLevels(cm.path_in_schema.items);
        const wide = meta.widened(cm.path_in_schema.items);
        const se = meta.storedSchema(cm.path_in_schema.items);
        const dec: ?decimal_mod.Kind = if (se) |e| decimal_mod.exactKind(&e.element) else null;
        if (dec) |k| {
            if (cm.type == .FIXED_LEN_BYTE_ARRAY and
                (k.byte_width == 0 or k.byte_width > decimal_mod.MAX_FLBA_BYTE_WIDTH))
                return error.DecimalByteWidthTooLarge;
        }
        const start: usize = if (cm.dictionary_page_offset) |dp| @intCast(dp) else @intCast(cm.data_page_offset);
        const len: usize = @intCast(cm.total_compressed_size);
        invariant.assert(start >= @as(usize, @intCast(src.byte_origin)));
        const buf_off = start - @as(usize, @intCast(src.byte_origin));
        if (src.more == null and buf_off + len > src.bytes.len) return error.MissingChunkBytes;
        const chunk = if (src.more == null) src.bytes[buf_off .. buf_off + len] else &.{};
        const slot = if (pool) |p| p.checkout() else null;
        const scratch = if (slot) |s| &s.scratch else blk: {
            const created = try a.create(DecodeScratch);
            created.* = .init(gpa);
            break :blk created;
        };
        errdefer if (slot == null) scratch.deinit();
        const pages = if (slot) |s| &s.pages else blk: {
            const created = try a.create(std.heap.ArenaAllocator);
            created.* = .init(gpa);
            break :blk created;
        };
        errdefer if (slot == null) pages.deinit();
        const raw = try a.create(Raw);
        raw.* = switch (cm.type) {
            inline .INT32, .INT64, .FLOAT, .DOUBLE, .BOOLEAN => |t| blk: {
                const T, const tag = switch (t) {
                    .INT32 => .{ i32, "i32" },
                    .INT64 => .{ i64, "i64" },
                    .FLOAT => .{ f32, "f32" },
                    .DOUBLE => .{ f64, "f64" },
                    .BOOLEAN => .{ bool, "boolean" },
                    else => comptime unreachable,
                };
                const Reader = column_mod.ColumnChunkReader(T);
                var r = Reader.initWithOptions(chunk, cm.codec, levels, a, decode_options, scratch);
                r.value_budget = @intCast(cm.num_values);
                break :blk @unionInit(Raw, tag, r);
            },
            .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY, .INT96 => blk: {
                const Reader = column_mod.ColumnChunkReader([]const u8);
                // The dictionary is the slot's chunk store. Decoder temps stay on the page arena, which resets
                // between pages. Compressed data pages replace one scratch buffer instead of accumulating there.
                const pages_alloc = if (slot) |s| s.pages.allocator() else a;
                var r = Reader.initWithOptions(chunk, cm.codec, levels, pages_alloc, decode_options, scratch);
                r.recycleDataPages();
                if (slot) |s| {
                    r.dictionary_arena = s.dictionary.allocator();
                    r.pages.dictionary_arena = s.dictionary.allocator();
                }
                r.value_budget = @intCast(cm.num_values);
                r.type_length = switch (cm.type) {
                    .FIXED_LEN_BYTE_ARRAY => flbaWidth(se),
                    .INT96 => int96_mod.INT96_WIDTH,
                    else => 0,
                };
                break :blk .{ .bytes = r };
            },
        };
        switch (raw.*) {
            inline else => |*r| r.pages.more = src.more,
        }
        return .{
            .raw = raw,
            .scratch = scratch,
            .retained = slot != null,
            .pages = pages,
            .dict_store = if (slot != null and
                (cm.type == .BYTE_ARRAY or cm.type == .FIXED_LEN_BYTE_ARRAY or cm.type == .INT96))
                &slot.?.dictionary
            else
                null,
            .held = a,
            .levels = levels,
            .dec = dec,
            .exact_only = decode_options.decimal_exact_only,
            .float16 = if (se) |e| schema.isFloat16(e.element) else false,
            .int96 = cm.type == .INT96,
            .wide = wide,
            .left = @intCast(cm.num_values),
            .site = .{ .rg = rg, .column = ci },
        };
    }

    /// Payloads remain owned by the admitted aggregate after this reader's scratch is reset.
    /// Dictionaries belong to the shared plan; each reader starts at its own containing page.
    pub fn seekSubgroup(self: *SliceReader, a: std.mem.Allocator, subgroup: RowSubgroup) !void {
        const col = subgroup.group.columns[self.site.column] orelse return error.BadColumn;
        var pi: usize = 0;
        while (pi + 1 < col.locations.len and col.locations[pi + 1].first_row_index <= subgroup.rows.lo) pi += 1;
        const loc = col.locations[pi];
        const first: usize = @intCast(loc.first_row_index);
        self.left = @as(usize, @intCast(self.site.rg.num_rows)) - first;
        switch (self.raw.*) {
            inline else => |*r| {
                const T = @TypeOf(r.*).Value;
                r.dictionary = if (col.dictionary) |d| d.get(T) else null;
                r.value_budget = self.left;
                r.gate_lead = subgroup.rows.lo - first;
                r.pages.ordinal = @intCast(pi + @intFromBool(col.dictionary != null));
                // A shared dictionary's backing never becomes page-local or scratch-local storage.
                if (T == []const u8) {
                    self.dict_held = true;
                    r.arena = self.pages.allocator();
                    r.pages.arena = self.pages.allocator();
                    self.armBytePage(r);
                }
                if (!try r.seekAndInstallPage(loc.offset, col.chunk_offset)) return error.ShortDecode;
            },
        }
        try self.skip(a, subgroup.rows.lo - first);
        self.left = subgroup.rows.hi - subgroup.rows.lo;
    }

    /// The reader was given the chunk without the pages that have its first `rows` rows.
    pub fn startsAt(self: *SliceReader, rows: usize) void {
        self.left -= rows;
        switch (self.raw.*) {
            inline else => |*r| {
                r.value_budget -= rows;
                if (rows > 0) r.pages.ordinal = @TypeOf(r.pages).uncounted;
            },
        }
    }

    /// What this thread reads next is this column (`enterChunk`), for whoever calls more than `next`.
    pub fn enter(self: *const SliceReader) void {
        enterChunk(self.site.rg, self.site.column);
    }

    pub fn retainPayloads(self: *SliceReader, owner: *retained_pages.Chunk) void {
        switch (self.raw.*) {
            .bytes => |*r| r.pages.retained = owner,
            else => unreachable,
        }
    }

    pub fn deinit(self: *SliceReader) void {
        if (self.retained) {
            // Reuse charged backing pages; the pool trims its retained capacity after the row group.
            _ = self.pages.reset(.retain_capacity);
            if (self.dict_store) |d| _ = d.reset(.retain_capacity);
            // The data page and its dictionary stay in the slot scratch for the next row group. Level buffers
            // used to die with the page arena; on the scratch they would keep that charge until the pool died.
            self.releaseLevelScratch();
        } else {
            self.scratch.deinit();
            self.pages.deinit();
        }
        if (self.page_budget) |b| {
            b.release(self.held_drawn);
            switch (self.raw.*) {
                .bytes => |*r| b.release(r.pages.drawn),
                else => {},
            }
        }
    }

    /// Level buffers of a retained byte-array reader. Its recycled page and dictionary stay, so the next row group
    /// reuses those two. Fixed-width slots keep their levels too; a byte-array page arena used to free these.
    fn releaseLevelScratch(self: *SliceReader) void {
        switch (self.raw.*) {
            .bytes => {},
            else => return,
        }
        const s = self.scratch;
        s.gpa.free(s.def_levels);
        s.gpa.free(s.rep_levels);
        s.def_levels = &.{};
        s.rep_levels = &.{};
    }

    /// Whether leaf `ci` has a sliced form (what `init` returns non-null for).
    pub fn supports(rg: *const schema.RowGroup, meta: *const schema.FileMetaData, ci: usize) bool {
        const cm = rg.columns.items[ci].meta_data orelse return false;
        return meta.storedLevels(cm.path_in_schema.items).max_rep == 0;
    }

    /// The next `n` rows (fewer only at the chunk's end), on `a`.
    /// Read only definition levels from here on: a column that only count(col) reads, which the whole-chunk path
    /// counts from its levels without decoding a value (`decodeLevelsOnly`). Sliced the same way, a value that would
    /// not decode fails the query, or does not, whatever the budget.
    pub fn levelsOnly(self: *SliceReader) void {
        // Nested or REQUIRED, the whole-chunk path decodes the values after all (`readAllLevels` declines).
        if (self.levels.max_def > 0 and self.levels.max_rep == 0) self.levels_only = true;
    }

    /// Fresh error probe: separate the retained byte dictionary from page storage before any page is installed.
    pub fn beginProbe(self: *SliceReader) void {
        switch (self.raw.*) {
            .bytes => |*r| {
                r.dictionary_arena = self.held;
                r.pages.dictionary_arena = self.held;
                r.arena = self.pages.allocator();
                r.pages.arena = self.pages.allocator();
                self.dict_held = true;
            },
            else => {},
        }
    }

    /// Between probe units no value refers to the drained page. Keep only its decoded dictionary.
    pub fn releaseProbePage(self: *SliceReader) void {
        invariant.assert(self.pageLeft() == 0);
        // The probe reader is unpooled. A pooled slot's buffers belong to the worker pool.
        invariant.assert(!self.retained);
        _ = self.pages.reset(.free_all);
        const s = self.scratch;
        s.gpa.free(s.page);
        s.gpa.free(s.def_levels);
        s.gpa.free(s.rep_levels);
        s.page = &.{};
        s.def_levels = &.{};
        s.rep_levels = &.{};
    }

    pub fn pageLeft(self: *const SliceReader) usize {
        return switch (self.raw.*) {
            inline else => |*r| r.pageValuesLeft(),
        };
    }

    pub fn pageOrdinal(self: *const SliceReader) ?u32 {
        return switch (self.raw.*) {
            inline else => |*r| if (r.pages.ordinal == 0) null else r.pages.ordinal - 1,
        };
    }

    pub fn next(self: *SliceReader, a: std.mem.Allocator, n_want: usize) !column_view.Column {
        const col = try self.nextStored(a, n_want);
        const w = self.wide orelse return col;
        const wide = if (w.converts()) try self.widened(a, col, w) else col;
        switch (wide) {
            inline else => |c, tag| return @unionInit(
                column_view.Column,
                @tagName(tag),
                try liftLevels(a, c, w.lift),
            ),
        }
    }

    fn widened(
        self: *SliceReader,
        a: std.mem.Allocator,
        col: column_view.Column,
        widening: schema.FileMetaData.Widened,
    ) !column_view.Column {
        var w = widening;
        w.lift = null;
        if (w.from.element.isNullType()) return widen(a, col, w);
        switch (col) {
            inline .i32, .i64, .f32, .f64 => |c, tag| {
                if (c.dict.len == 0) return widen(a, col, w);
                if (self.wide_dict == null) {
                    var whole: @TypeOf(c) = .{ .values = &.{}, .dict = c.dict };
                    whole.dict_unscaled = c.dict_unscaled;
                    const entries = @unionInit(column_view.Column, @tagName(tag), whole);
                    self.wide_dict = try widen(self.held, entries, w);
                }
                var rows = c;
                rows.dict = &.{};
                rows.dict_unscaled = null;
                var out = try widen(a, @unionInit(column_view.Column, @tagName(tag), rows), w);
                switch (out) {
                    inline .i64, .f32, .f64 => |*o, lane| {
                        const entries = @field(self.wide_dict.?, @tagName(lane));
                        // A chunk has one dictionary, whichever slice asked for it first.
                        invariant.assert(entries.dict.len == c.dict.len);
                        o.dict = entries.dict;
                        o.dict_unscaled = entries.dict_unscaled;
                    },
                    else => return error.TypeMismatch,
                }
                return out;
            },
            else => return col,
        }
    }

    fn nextStored(self: *SliceReader, a: std.mem.Allocator, n_want: usize) !column_view.Column {
        enterChunk(self.site.rg, self.site.column);
        const n = @min(n_want, self.left);
        self.left -= n;
        self.stream_left = 0;
        if (self.fused) |f| {
            f.row0 = self.taken;
            if (f.replay) |kept| {
                self.taken += n;
                return self.replayWindow(f, kept, a, n);
            }
        }
        self.taken += n;
        if (n != 0 and !self.levels_only and self.dec == null and !self.float16 and !self.int96) {
            switch (self.raw.*) {
                inline .i32, .i64, .bytes => |*r| if (r.options.any_dictionary and r.options.encoded)
                    return self.nextCoded(@TypeOf(r.*).Value, r, a, n),
                else => {},
            }
        }
        if (n != 0 and !self.levels_only and self.exact_codes and self.dec != null) {
            switch (self.raw.*) {
                inline .i32, .i64 => |*r| if (r.options.encoded)
                    return self.decimalCoded(@TypeOf(r.*).Value, try self.nextCoded(@TypeOf(r.*).Value, r, a, n), a),
                else => {},
            }
        }
        if (self.levels_only) {
            const max_def: u32 = @intCast(self.levels.max_def);
            const def = try a.alloc(u32, n);
            var got: usize = 0;
            switch (self.raw.*) {
                inline else => |*r| while (got < n) {
                    // As `decodeBytes`: a byte-array reader's drained page goes back before the next comes in, or a
                    // row group's pages would pile up on `pages`.
                    if (r.pageValuesLeft() == 0) {
                        if (@TypeOf(r.*).Value == []const u8) {
                            self.resetPages();
                            self.armBytePage(r);
                            if (!try r.nextPage()) break;
                            try self.holdDictionary(r);
                        } else if (!try r.nextPage()) break;
                        continue;
                    }
                    got += try r.readLevels(def[got..][0..@min(n - got, r.pageValuesLeft())]);
                },
            }
            if (got != n) return error.ShortDecode;
            return .{ .i64 = .{
                .values = &.{},
                .def_levels = def,
                .max_def = max_def,
                .has_nulls = std.mem.indexOfNone(u32, def, &.{max_def}) != null,
                .levels_only_rows = n,
            } };
        }
        switch (self.raw.*) {
            inline else => |*r, tag| {
                const T = @TypeOf(r.*).Value;
                const values = try a.alloc(T, n);
                const def = try self.decodeRest(T, r, a, values, 0, null);
                const max_def: u32 = @intCast(self.levels.max_def);
                var has_nulls = false;
                if (def) |d| for (d) |v| {
                    if (v < max_def) {
                        has_nulls = true;
                        break;
                    }
                };
                const col: column_view.ColumnT(T) = .{
                    .values = values,
                    .def_levels = def,
                    .max_def = max_def,
                    .has_nulls = has_nulls,
                };
                if (self.dec) |k| {
                    if (self.exact_only and (T == i32 or T == i64)) {
                        var exact = col;
                        exact.unscaled = @unionInit(column_view.Exact, @typeName(T), col.values);
                        return @unionInit(column_view.Column, @typeName(T), exact);
                    }
                    return .{ .f64 = try exactSlice(T, a, col, k) };
                }
                if (T == []const u8 and self.int96) {
                    const out = try a.alloc(i64, n);
                    for (values, out) |b, *o| o.* = if (b.len == int96_mod.INT96_WIDTH)
                        try int96_mod.int96ToEpochNanos(b)
                    else
                        0;
                    const nanos: column_view.ColumnT(i64) = .{
                        .values = out,
                        .def_levels = def,
                        .max_def = max_def,
                        .has_nulls = has_nulls,
                    };
                    return .{ .i64 = nanos };
                }
                if (self.float16 and T == []const u8) {
                    const out = try a.alloc(f64, n);
                    for (values, out) |b, *o| o.* = if (b.len >= 2)
                        @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, b[0..2], .little))))
                    else
                        0;
                    const half: column_view.ColumnT(f64) = .{
                        .values = out,
                        .def_levels = def,
                        .max_def = max_def,
                        .has_nulls = has_nulls,
                    };
                    return .{ .f64 = half };
                }
                return switch (tag) {
                    .bytes => .{ .string = col },
                    else => @unionInit(column_view.Column, @tagName(tag), col),
                };
            },
        }
    }

    /// The next `out.len` dictionary codes of a slice `armCodeStream` kept packed. The page is all-present, so
    /// there are no definition levels to expand.
    pub fn pullStream(ctx: *anyopaque, out: []u32) anyerror!void {
        const self: *SliceReader = @ptrCast(@alignCast(ctx));
        enterChunk(self.site.rg, self.site.column);
        if (out.len > self.stream_left) return error.ShortDecode;
        switch (self.raw.*) {
            inline .i32, .i64, .bytes => |*r| {
                if (!try r.readPageCodes(out, null)) return error.UnexpectedPage;
            },
            else => return error.UnexpectedPage,
        }
        self.stream_left -= out.len;
    }

    /// True when `n` rows are still on one all-present dictionary page, so the fold can unpack them itself. A page
    /// boundary, a null, or a PLAIN page stays on `nextCoded`, which already gathers a mixed slice.
    fn armCodeStream(self: *SliceReader, r: anytype, n: usize) bool {
        if (!self.allow_stream or n == 0 or !r.options.encoded) return false;
        r.options.fast_levels = true;
        if (r.pageValuesLeft() < n or r.active != .rle_dict) return false;
        const dict = r.dictionary orelse return false;
        if (dict.len == 0) return false;
        if (r.levels.max_def > 0 and !r.pageAllPresent()) return false;
        self.stream_left = n;
        return true;
    }

    fn nextCoded(
        self: *SliceReader,
        comptime T: type,
        r: *column_mod.ColumnChunkReader(T),
        a: std.mem.Allocator,
        n: usize,
    ) !column_view.Column {
        r.options.fast_levels = true;
        // A page is opened only when the decoder is between pages, so the first
        // slice of a long all-present dictionary page streams too.
        if (self.allow_stream and r.pageValuesLeft() == 0) {
            if (T == []const u8) {
                self.resetPages();
                r.releaseExpansion();
                self.armBytePage(r);
            }
            if (!try r.nextPage()) return error.ShortDecode;
            if (T == []const u8) try self.holdDictionary(r);
        }
        if (self.armCodeStream(r, n)) {
            const dict = r.dictionary orelse return error.DictionaryMissing;
            const col = codedCol(T, .{ .codes = null, .def_levels = null, .has_nulls = false }, dict, self.levels);
            return @unionInit(column_view.Column, if (T == []const u8) "string" else @typeName(T), col);
        }
        const codes = try a.alloc(u32, n);
        const max_def: u32 = @intCast(self.levels.max_def);
        // A slice without a null has no levels. They begin with the first page that may have one.
        var def: ?[]u32 = null;
        var got: usize = 0;
        while (got < n) {
            if (r.pageValuesLeft() == 0) {
                if (T == []const u8) {
                    self.resetPages();
                    r.releaseExpansion();
                    self.armBytePage(r);
                }
                if (!try r.nextPage()) return error.ShortDecode;
                if (T == []const u8) try self.holdDictionary(r);
                continue;
            }
            const want = @min(n - got, r.pageValuesLeft());
            if (def == null and max_def > 0 and !r.pageAllPresent()) {
                def = try a.alloc(u32, n);
                @memset(def.?[0..got], max_def);
            }
            if (!try r.readPageCodes(codes[got..][0..want], if (def) |d| d[got..][0..want] else null)) {
                const values = try a.alloc(T, n);
                const dict = r.dictionary;
                for (0..got) |i| values[i] = if (def != null and def.?[i] < max_def)
                    if (T == []const u8) "" else 0
                else
                    dict.?[codes[i]];
                def = try self.decodeRest(T, r, a, values, got, def);
                const col = valuesCol(T, .{
                    .values = values,
                    .def_levels = def,
                    .has_nulls = def != null and r.has_nulls,
                }, self.levels);
                return @unionInit(column_view.Column, if (T == []const u8) "string" else @typeName(T), col);
            }
            got += want;
        }
        const dict = r.dictionary orelse return error.DictionaryMissing;
        // Only NULL rows code against an empty dictionary. They go out as values, as a whole chunk's do
        // (`readAllCodesImpl`): a consumer's per-entry table would have no entry for their placeholder code.
        if (dict.len == 0) {
            const values = try a.alloc(T, n);
            @memset(values, if (T == []const u8) "" else 0);
            const col = valuesCol(T, .{ .values = values, .def_levels = def, .has_nulls = def != null and r.has_nulls }, self.levels);
            return @unionInit(column_view.Column, if (T == []const u8) "string" else @typeName(T), col);
        }
        const col = codedCol(T, .{ .codes = codes, .def_levels = def, .has_nulls = def != null and r.has_nulls }, dict, self.levels);
        return @unionInit(column_view.Column, if (T == []const u8) "string" else @typeName(T), col);
    }

    /// `nextCoded`'s column as a DECIMAL: codes keep the scaled dictionary a whole coded chunk carries
    /// (`decodeAggColumnCoded`) and the exact one beside it; values that fell back from the dictionary mid-slice take
    /// the lanes `next` gives a DECIMAL page.
    fn decimalCoded(self: *SliceReader, comptime T: type, col: column_view.Column, a: std.mem.Allocator) !column_view.Column {
        const k = self.dec.?;
        const c = @field(col, @typeName(T));
        if (c.codes == null and self.stream_left != 0 and c.dict.len != 0) {
            const id = @intFromPtr(c.dict.ptr);
            const scaled = if (self.dec_dict) |d| if (d.src == id and d.len == c.dict.len) d.scaled else null else null;
            const view = scaled orelse blk: {
                const d = try self.held.alloc(f64, c.dict.len);
                decimal_mod.applyScaleSimd(T, c.dict, k.scale, d);
                self.dec_dict = .{ .src = id, .len = c.dict.len, .scaled = d };
                break :blk d;
            };
            var out: column_view.ColumnT(f64) = .{
                .values = &.{},
                .dict = view,
                .max_def = c.max_def,
                .has_nulls = false,
            };
            out.dict_unscaled = @unionInit(column_view.Exact, @typeName(T), c.dict);
            return .{ .f64 = out };
        }
        if (c.codes == null) {
            if (self.exact_only) {
                var exact = c;
                exact.unscaled = @unionInit(column_view.Exact, @typeName(T), c.values);
                return @unionInit(column_view.Column, @typeName(T), exact);
            }
            return .{ .f64 = try exactSlice(T, a, c, k) };
        }
        const id = @intFromPtr(c.dict.ptr);
        const scaled = if (self.dec_dict) |d| if (d.src == id and d.len == c.dict.len) d.scaled else null else null;
        const view = scaled orelse blk: {
            const d = try self.held.alloc(f64, c.dict.len);
            decimal_mod.applyScaleSimd(T, c.dict, k.scale, d);
            self.dec_dict = .{ .src = id, .len = c.dict.len, .scaled = d };
            break :blk d;
        };
        var out: column_view.ColumnT(f64) = .{
            .values = &.{},
            .codes = c.codes,
            .dict = view,
            .def_levels = c.def_levels,
            .max_def = c.max_def,
            .has_nulls = c.has_nulls,
        };
        out.dict_unscaled = @unionInit(column_view.Exact, @typeName(T), c.dict);
        return .{ .f64 = out };
    }

    /// A slice's values from `from` on. `had` are its levels if it has any yet. Returns them with the rest, or null if
    /// all of its pages have been proven to have no null.
    fn decodeRest(
        self: *SliceReader,
        comptime T: type,
        r: *column_mod.ColumnChunkReader(T),
        a: std.mem.Allocator,
        values: []T,
        from: usize,
        had: ?[]u32,
    ) !?[]u32 {
        // Byte-array values keep decodeBytes' page/dictionary lifetime handling when a window crosses page boundaries.
        const present = from + if (T != []const u8 and self.levels.max_def == 1 and had == null)
            try r.decodeAllPresent(values[from..])
        else
            0;
        const def = had orelse if (self.levels.max_def > 0 and present != values.len) blk: {
            const all = try a.alloc(u32, values.len);
            @memset(all[0..present], @as(u32, @intCast(self.levels.max_def)));
            break :blk all;
        } else null;
        const levels = if (def) |d| d[present..] else null;
        const got = present + if (T == []const u8)
            try self.decodeBytes(r, a, values[present..], levels)
        else
            try decodeSome(T, r, values[present..], levels);
        return if (got == values.len) def else error.ShortDecode;
    }

    fn decodeSome(comptime T: type, r: *column_mod.ColumnChunkReader(T), values: []T, def: ?[]u32) !usize {
        var got: usize = 0;
        while (got < values.len) {
            const k = if (def) |d|
                try r.decodeWithLevels(values[got..], d[got..])
            else
                try r.decode(values[got..]);
            if (k == 0) break;
            got += k;
        }
        return got;
    }

    /// Byte arrays a page at a time: each page's values are copied onto `a` before the next page is read, and a
    /// drained page's bytes are freed, so the reader holds one page however many the slice spans. With `borrow_page`
    /// neither the values of the last page are copied, which stays until the next slice, nor those in the dictionary.
    fn decodeBytes(
        self: *SliceReader,
        r: *column_mod.ColumnChunkReader([]const u8),
        a: std.mem.Allocator,
        values: [][]const u8,
        def: ?[]u32,
    ) !usize {
        var got: usize = 0;
        while (got < values.len) {
            if (r.pageValuesLeft() == 0) {
                self.resetPages();
                r.releaseExpansion();
                self.armBytePage(r);
                if (!try r.nextPage()) break;
                try self.holdDictionary(r);
                continue;
            }
            const want = @min(values.len - got, r.pageValuesLeft());
            const dst = values[got..][0..want];
            const k = if (def) |d| try r.decodeWithLevels(dst, d[got..][0..want]) else try r.decode(dst);
            if (k != want) return error.ShortDecode;
            if (r.pages.retained) |owner| {
                for (dst) |*value| if (!owner.contains(value.*)) {
                    // Expanded strings have a different capacity bound. Refuse the retained layout rather than
                    // misreporting its ownership limit as corrupt input; the rescannable scan retries normally.
                    return error.RetainedEncodingUnsupported;
                };
            } else if (self.fused) |f| {
                try self.copyWanted(a, f, dst, if (def) |d| d[got..][0..want] else null, f.row0 + got);
            } else if (!self.borrow_page or got + want != values.len and r.active != .rle_dict) {
                _ = try copyBytes(a, dst);
            }
            got += k;
        }
        return got;
    }

    /// Decompression of a retained column replaces two scratch buffers: the dictionary, then each data page.
    /// Decoder allocations stay on the page arena. Set before `nextPage`, which installs both in one call.
    pub fn armBytePage(self: *SliceReader, r: *column_mod.ColumnChunkReader([]const u8)) void {
        if (!self.retained) return;
        r.pages.scratch = self.scratch;
    }

    /// Before anything else is read: whether the chunk begins with a dictionary, which `dictionary` then has.
    pub fn takeDictionary(self: *SliceReader) !bool {
        return self.takeIt(false);
    }

    /// The same, but only if every data page is coded by it, as all their headers say.
    pub fn takeDictionaryOfEveryPage(self: *SliceReader) !bool {
        return self.takeIt(true);
    }

    fn takeIt(self: *SliceReader, of_every_page: bool) !bool {
        switch (self.raw.*) {
            inline else => |*r| {
                if (@TypeOf(r.*).Value == []const u8) {
                    self.resetPages();
                    r.releaseExpansion();
                    self.armBytePage(r);
                }
                const taken = if (of_every_page) try r.dictionaryOfEveryPage() else try r.takeDictionary();
                if (taken == null) return false;
                if (@TypeOf(r.*).Value == []const u8) try self.holdDictionary(r);
                return true;
            },
        }
    }

    /// A byte-array chunk reads on `held` until its dictionary is in, which so lives as long as the reader without a
    /// copy (a copy off `pages` held it twice while it was made); its pages after that read on `pages`. The
    /// dictionary page comes first, so once a data page is in there is none to come, unless it was put off.
    pub fn holdDictionary(self: *SliceReader, r: *column_mod.ColumnChunkReader([]const u8)) !void {
        if (self.dict_held) return;
        self.dict_held = r.dictionary != null or (r.data_page_seen and r.dictionary_at == null);
        if (!self.dict_held) return;
        r.arena = self.pages.allocator();
        r.pages.arena = self.pages.allocator();
        // Under `chargePages`, what is on `held` stays drawn until `deinit`: its pages, and the dictionary's slices
        // (drawn as it was installed).
        if (r.pages.budget != null) {
            self.held_drawn = r.pages.drawn;
            r.pages.drawn = 0;
        }
    }

    /// A byte-array chunk's pages on `raw`, each drawn from `budget` before it is decompressed (its inflated size)
    /// and given back as `pages` is reset, rather than on an arena that draws a node half again past each one. Right
    /// after `init`, before any page is read.
    pub fn chargePages(self: *SliceReader, raw: std.mem.Allocator, budget: *core_memory.SharedBudget) void {
        // Replacing `pages` would drop a retained slot's buffers without returning their charge.
        std.debug.assert(!self.retained);
        switch (self.raw.*) {
            .bytes => |*r| {
                self.pages.* = .init(raw);
                r.pages.budget = budget;
                self.page_budget = budget;
            },
            else => {},
        }
    }

    /// Reset `pages`, giving back what its pages drew. The dictionary store is the chunk's and stays.
    pub fn resetPages(self: *SliceReader) void {
        _ = self.pages.reset(.retain_capacity);
        if (self.retained) return;
        if (self.page_budget) |b| switch (self.raw.*) {
            .bytes => |*r| {
                b.release(r.pages.drawn);
                r.pages.drawn = 0;
            },
            else => {},
        };
    }

    /// Pass over the next page by its header, or over what is left of the one at hand, if that is at most `most` rows.
    /// Nothing of it is decompressed or decoded, so nobody learns of damage in it. Returns the rows passed over, or null
    /// if there are more.
    pub fn passPage(self: *SliceReader, most: usize) !?usize {
        const rows = switch (self.raw.*) {
            inline else => |*r| try self.passPageOf(r, @min(most, self.left)),
        } orelse return null;
        self.left -= rows;
        self.taken += rows;
        return rows;
    }

    /// Whether the next row is the first of a page, or there is none left.
    pub fn betweenPages(self: *const SliceReader) bool {
        return switch (self.raw.*) {
            inline else => |*r| r.pageValuesLeft() == 0,
        };
    }

    fn passPageOf(self: *SliceReader, r: anytype, most: usize) !?usize {
        if (most == 0) return null;
        const rest = r.pageValuesLeft();
        if (rest > most) return null;
        if (rest > 0) {
            r.leavePage();
            return rest;
        }
        if (@TypeOf(r.*).Value == []const u8) {
            self.resetPages();
            r.releaseExpansion();
            self.armBytePage(r);
        }
        const rows = try r.passPageWithin(most) orelse return null;
        if (@TypeOf(r.*).Value == []const u8) try self.holdDictionary(r);
        self.pages_passed += 1;
        return rows;
    }

    /// Pass over the next `n` rows: whole pages as `passPage` does, and within the last one by counting, where its
    /// encoding allows that (`passLeaves`). Otherwise those rows decode onto `a` and are dropped. Lets a few rows of a row
    /// group be read without decoding what is between them. A dictionary code that was counted hasn't been checked; one
    /// that is read afterwards is, also out of a group that the count ended in.
    pub fn skip(self: *SliceReader, a: std.mem.Allocator, n_want: usize) !void {
        const n = @min(n_want, self.left);
        var left = n;
        while (try self.passPage(left)) |rows| left -= rows;
        self.left -= left;
        self.taken += left;
        switch (self.raw.*) {
            inline else => |*r| {
                const T = @TypeOf(r.*).Value;
                var discard: []T = &.{};
                var discard_def: []u32 = &.{};
                while (left > 0) {
                    if (r.pageValuesLeft() == 0) {
                        if (T == []const u8) self.armBytePage(r);
                        if (!try r.nextPage()) return error.ShortDecode;
                        if (T == []const u8) try self.holdDictionary(r);
                        continue;
                    }
                    const k = @min(left, r.pageValuesLeft(), 4096);
                    if (self.levels_only) {
                        if (discard_def.len < k) discard_def = try a.alloc(u32, k);
                        if (try r.readLevels(discard_def[0..k]) != k) return error.ShortDecode;
                        left -= k;
                        continue;
                    }
                    const rest = @min(left, r.pageValuesLeft());
                    if (try r.passLeaves(rest)) {
                        left -= rest;
                        continue;
                    }
                    if (discard.len < k) {
                        discard = try a.alloc(T, k);
                        if (self.levels.max_def > 0) discard_def = try a.alloc(u32, k);
                    }
                    const got = if (self.levels.max_def > 0)
                        try r.decodeWithLevels(discard[0..k], discard_def[0..k])
                    else
                        try r.decode(discard[0..k]);
                    if (got != k) return error.ShortDecode;
                    left -= k;
                }
            },
        }
    }

    /// Re-point `vals` at one block of `a` holding their bytes.
    fn copyBytes(a: std.mem.Allocator, vals: [][]const u8) ![][]const u8 {
        var total: usize = 0;
        for (vals) |v| total += v.len;
        const buf = try a.alloc(u8, total);
        var off: usize = 0;
        for (vals) |*v| {
            @memcpy(buf[off..][0..v.len], v.*);
            v.* = buf[off..][0..v.len];
            off += v.len;
        }
        return vals;
    }

    /// `copyBytes` of the values this reader may be asked for: not a null, not a row `active` has rejected, and a match
    /// of `prefilter`. Every other value becomes an empty string; the filter rejects those rows as it rejects the
    /// strings, and nothing else reads a row it rejected. With `keep`, the copies go to the row-group arena and are
    /// recorded for the replay; past the cap they go to `a` as before and `keep` stops.
    fn copyWanted(self: *SliceReader, a: std.mem.Allocator, f: *Fused, vals: [][]const u8, def: ?[]const u32, row0: usize) !void {
        const max_def: u32 = @intCast(self.levels.max_def);
        // Without a predicate nothing rejects a NULL, so one that is still alive may survive and has to come back NULL.
        const track_nulls = f.keep != null and f.prefilter == null;
        var total: usize = 0;
        var entries: usize = 0;
        var null_rows: usize = 0;
        const exact_only = f.active == null and if (f.prefilter) |pf| !pf.fold and pf.kind == .exact else false;
        if (exact_only) {
            const needle = f.prefilter.?.operand;
            if (def) |d| {
                for (vals, d) |*v, dl| {
                    if (dl >= max_def and keyEql(v.*, needle)) {
                        total += v.len;
                        entries += @intFromBool(v.len != 0);
                    } else v.* = "";
                }
            } else {
                for (vals) |*v| {
                    if (keyEql(v.*, needle)) {
                        total += v.len;
                        entries += @intFromBool(v.len != 0);
                    } else v.* = "";
                }
            }
        } else {
            for (vals, 0..) |*v, i| {
                const present = if (def) |d| d[i] >= max_def else true;
                const alive = if (f.active) |s| row0 + i < s.len and s.isActive(row0 + i) else true;
                if (track_nulls and !present and alive) null_rows += 1;
                const wanted = present and alive and (if (f.prefilter) |pf| filter_ast.leafMatches(pf, v.*) else true);
                if (wanted) {
                    total += v.len;
                    entries += @intFromBool(v.len != 0);
                } else v.* = "";
            }
        }
        // `total == 0` implies `entries == 0`, so nothing is copied or recorded when no nulls need tracking either.
        if (total == 0 and null_rows == 0) return;
        var into = a;
        const keep: ?*Kept = if (f.keep) |k| if (k.overflow) null else k else null;
        if (keep) |k| {
            const cost = total +| entries *| (@sizeOf(u32) + @sizeOf([]const u8)) +| null_rows *| @sizeOf(u32);
            if (k.bytes +| cost > k.cap) {
                k.overflow = true;
                _ = test_overflows.fetchAdd(1, .monotonic);
            } else {
                k.bytes += cost;
                into = k.arena;
            }
        }
        const recording = if (keep) |k| !k.overflow else false;
        const buf = try into.alloc(u8, total);
        var off: usize = 0;
        for (vals, 0..) |*v, i| {
            if (v.len == 0) {
                if (recording and null_rows != 0 and (if (def) |d| d[i] < max_def else false) and
                    (if (f.active) |s| row0 + i < s.len and s.isActive(row0 + i) else true))
                    try keep.?.nulls.append(keep.?.arena, @intCast(row0 + i));
                continue;
            }
            @memcpy(buf[off..][0..v.len], v.*);
            v.* = buf[off..][0..v.len];
            off += v.len;
            if (recording) {
                try keep.?.rows.append(keep.?.arena, @intCast(row0 + i));
                try keep.?.vals.append(keep.?.arena, v.*);
            }
        }
    }

    /// The next `n` rows of what a first pass kept: those rows' values, a NULL for each NULL it kept, an empty string
    /// for every other.
    fn replayWindow(self: *SliceReader, f: *Fused, kept: *Kept, a: std.mem.Allocator, n: usize) !column_view.Column {
        _ = test_replays.fetchAdd(1, .monotonic);
        const lo = f.row0;
        const values = try a.alloc([]const u8, n);
        @memset(values, "");
        while (kept.cursor < kept.rows.items.len and kept.rows.items[kept.cursor] < lo + n) : (kept.cursor += 1) {
            const row = kept.rows.items[kept.cursor];
            if (row >= lo) values[row - lo] = kept.vals.items[kept.cursor];
        }
        const max_def: u32 = @intCast(self.levels.max_def);
        const def: ?[]u32 = if (max_def > 0) try a.alloc(u32, n) else null;
        if (def) |d| @memset(d, max_def);
        var has_nulls = false;
        while (kept.null_cursor < kept.nulls.items.len and kept.nulls.items[kept.null_cursor] < lo + n) : (kept.null_cursor += 1) {
            const row = kept.nulls.items[kept.null_cursor];
            if (row >= lo) if (def) |d| {
                d[row - lo] = 0;
                has_nulls = true;
            };
        }
        return .{ .string = .{ .values = values, .def_levels = def, .max_def = max_def, .has_nulls = has_nulls } };
    }

    /// A DECIMAL slice as `decimal_mod.decodeColumnExact` gives a chunk: the f64 view with the exact integers beside.
    fn exactSlice(
        comptime T: type,
        a: std.mem.Allocator,
        col: column_view.ColumnT(T),
        k: decimal_mod.Kind,
    ) !column_view.ColumnT(f64) {
        const out = try a.alloc(f64, col.values.len);
        var view: column_view.ColumnT(f64) = .{
            .values = out,
            .def_levels = col.def_levels,
            .max_def = col.max_def,
            .has_nulls = col.has_nulls,
        };
        switch (T) {
            i32, i64 => {
                decimal_mod.applyScaleSimd(T, col.values, k.scale, out);
                view.unscaled = @unionInit(column_view.Exact, @typeName(T), col.values);
            },
            []const u8 => {
                const u = try a.alloc(i128, col.values.len);
                for (col.values, out, u, 0..) |b, *o, *x, i| {
                    const present = if (col.def_levels) |d| d[i] >= col.max_def else true;
                    if (!present) {
                        o.* = 0;
                        x.* = 0;
                        continue;
                    }
                    if (k.physical == .INT96) {
                        if (b.len != int96_mod.INT96_WIDTH) return error.UnexpectedPage;
                        x.* = int96_mod.int96ToNanos(b);
                        o.* = @floatFromInt(x.*);
                        continue;
                    }
                    if (b.len > decimal_mod.MAX_FLBA_BYTE_WIDTH) return error.DecimalByteWidthTooLarge;
                    x.* = decimal_mod.flbaToI128(b);
                    o.* = decimal_mod.applyScaleI128(x.*, k.scale);
                }
                view.unscaled = .{ .i128 = u };
            },
            else => return error.UnsupportedDecimalPhysicalType,
        }
        return view;
    }
};

test "SliceReader.skip reads the rows after it as decoding every row would, passing whole pages unread" {
    const testing = std.testing;
    // V1 and V2 pages of about 40 rows, a dictionary turning PLAIN part-way through `s`, NULLs, NaN, DECIMAL
    // (tools/zpq-gen topn_gather).
    var put_off: usize = 0;
    for ([_][]const u8{ "ci/fixtures/parquet/topn_gather_a.parquet", "ci/fixtures/parquet/topn_gather_b.parquet" }) |path| {
        const bytes = metadata.readFileSlice(path, testing.allocator) catch |err| {
            if (err == error.FileNotFound) return error.SkipZigTest;
            return err;
        };
        defer testing.allocator.free(bytes);
        var meta = try metadata.open(testing.allocator, bytes);
        defer meta.deinit(testing.allocator);
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const src: RGSrc = .{ .bytes = bytes, .byte_origin = 0 };
        const rg = &meta.row_groups.items[1];
        const picks = [_]usize{ 0, 1, 39, 40, 41, 300, 301, 302, 640, 998, 999 };
        for (0..rg.columns.items.len) |ci| {
            var whole = (try SliceReader.init(a, testing.allocator, rg, &meta, src, ci, .{})).?;
            defer whole.deinit();
            const all = try whole.next(a, @intCast(rg.num_rows));
            var sparse = (try SliceReader.init(a, testing.allocator, rg, &meta, src, ci, .{})).?;
            defer sparse.deinit();
            var at: usize = 0;
            for (picks) |p| {
                try sparse.skip(a, p - at);
                const one = try sparse.next(a, 1);
                at = p + 1;
                switch (all) {
                    inline else => |want, tag| {
                        const got = @field(one, @tagName(tag));
                        const null_want = if (want.def_levels) |d| d[p] < want.max_def else false;
                        const null_got = if (got.def_levels) |d| d[0] < got.max_def else false;
                        try testing.expectEqual(null_want, null_got);
                        if (!null_want) {
                            const T = @TypeOf(want.values[0]);
                            if (T == []const u8) {
                                try testing.expectEqualStrings(want.values[p], got.values[0]);
                            } else if (T == f64 and std.math.isNan(want.values[p])) {
                                try testing.expect(std.math.isNan(got.values[0]));
                            } else try testing.expectEqual(want.values[p], got.values[0]);
                        }
                    },
                }
            }
            try testing.expect(sparse.pages_passed > 0);
            // Where no row is wanted, the dictionary isn't either.
            var none = (try SliceReader.init(a, testing.allocator, rg, &meta, src, ci, .{})).?;
            defer none.deinit();
            while (none.left > 0) try testing.expect(try none.passPage(none.left) != null);
            switch (none.raw.*) {
                inline else => |*r| {
                    try testing.expectEqual(null, r.dictionary);
                    put_off += @intFromBool(r.dictionary_at != null);
                },
            }
        }
    }
    try testing.expect(put_off > 0);
}

fn laterNullsFixture(a: std.mem.Allocator) !struct { bytes: []u8, meta: schema.FileMetaData } {
    const encoder = @import("../writer/encoder.zig");
    const n = 4096;
    var meta: schema.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = n,
        .created_by = null,
        .row_groups = .empty,
    };
    const root: schema.SchemaElement = .{
        .name = "schema",
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .num_children = 3,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    try meta.schema.append(a, root);
    var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = n };
    var bytes: std.ArrayList(u8) = .empty;
    for ([_][]const u8{ "k", "s", "v" }, 0..) |name, ci| {
        var se = root;
        se.name = name;
        se.num_children = null;
        se.type = if (ci == 1) .BYTE_ARRAY else .INT64;
        se.repetition_type = .OPTIONAL;
        try meta.schema.append(a, se);
        const defs = try a.alloc(u32, n);
        const ints = try a.alloc(i64, n);
        const strings = try a.alloc([]const u8, n);
        for (defs, ints, strings, 0..) |*d, *v, *s, i| {
            d.* = @intFromBool((i + ci) % 17 != 0 or i / 400 % 2 == 0);
            v.* = @intCast(if (ci == 0) i % 37 else i);
            s.* = try std.fmt.allocPrint(a, "dictionary-string-{d}", .{i % 23});
        }
        const plan = try encoder.plan(a, .{
            .schema_elem = &se,
            .path_in_schema = &.{name},
            .page_rows = @as(usize, 53) + ci * 44,
            .dictionary_bloom = false,
            .values = if (ci == 1)
                .{ .string = .{ .values = strings, .def_levels = defs, .max_def = 1, .has_nulls = true } }
            else
                .{ .i64 = .{ .values = ints, .def_levels = defs, .max_def = 1, .has_nulls = true } },
        });
        const built = try a.alloc(encoder.BuiltPage, plan.pageCount());
        for (0..built.len) |p| built[p] = try plan.page(a, p);
        const encoded = try plan.finish(a, built);
        var cm = encoded.meta;
        const off: i64 = @intCast(bytes.items.len);
        cm.data_page_offset += off;
        if (cm.dictionary_page_offset) |*d| d.* += off;
        try bytes.appendSlice(a, encoded.bytes);
        try rg.columns.append(a, .{ .file_path = null, .file_offset = off, .meta_data = cm });
        rg.total_byte_size += cm.total_uncompressed_size;
    }
    try meta.row_groups.append(a, rg);
    return .{ .bytes = bytes.items, .meta = meta };
}

test "a slice has levels from its first page on that has a null, whether its pages are codes or values" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var seen: SeenLevels = .initFill(0);
    const fixture = try laterNullsFixture(a);
    try expectLevels(a, fixture.bytes, &fixture.meta, &seen);
    for (seen.values) |times| try t.expect(times > 0);
    // Columns whose pages turn from codes to values, and that have a null in nearly every page.
    for ([_][]const u8{ "ci/fixtures/parquet/topn_gather_a.parquet", "ci/fixtures/parquet/dictionary_fallback.parquet" }) |path| {
        const bytes = try metadata.readFileSlice(path, a);
        const meta = try metadata.open(a, bytes);
        try expectLevels(a, bytes, &meta, &seen);
    }
}

const SeenLevels = std.EnumArray(enum { codes, codes_and_nulls, values, values_and_nulls }, usize);

fn expectLevels(a: std.mem.Allocator, bytes: []const u8, meta: *const schema.FileMetaData, seen: *SeenLevels) !void {
    const t = std.testing;
    const src: RGSrc = .{ .bytes = bytes, .byte_origin = 0 };
    for (meta.row_groups.items) |*rg| for (0..rg.columns.items.len) |ci| {
        const n: usize = @intCast(rg.num_rows);
        var whole = (try SliceReader.init(a, t.allocator, rg, meta, src, ci, .{})).?;
        defer whole.deinit();
        const all = try whole.next(a, n);
        for ([_]usize{ 7, 100, 333, 1000, n }) |len| {
            const options: DecodeOptions = .{ .encoded = true, .any_dictionary = true, .fast_levels = true };
            var some = (try SliceReader.init(a, t.allocator, rg, meta, src, ci, options)).?;
            defer some.deinit();
            var from: usize = 0;
            while (from < n) : (from += len) {
                const slice = try some.next(a, @min(len, n - from));
                switch (all) {
                    inline else => |want, tag| {
                        const got = @field(slice, @tagName(tag));
                        const nulls = got.def_levels != null;
                        seen.getPtr(if (got.codes != null)
                            if (nulls) .codes_and_nulls else .codes
                        else if (nulls) .values_and_nulls else .values).* += 1;
                        for (0..@min(len, n - from)) |i| {
                            const is_null = if (want.def_levels) |d| d[from + i] < want.max_def else false;
                            try t.expectEqual(is_null, if (got.def_levels) |d| d[i] < got.max_def else false);
                            if (is_null) {
                                try t.expect(got.has_nulls);
                                continue;
                            }
                            const x = want.values[from + i];
                            const y = if (got.codes) |codes| got.dict[codes[i]] else got.values[i];
                            try if (@TypeOf(x) == []const u8)
                                t.expectEqualStrings(x, y)
                            else
                                t.expectEqualSlices(u8, std.mem.asBytes(&x), std.mem.asBytes(&y));
                        }
                    },
                }
            }
        }
    };
}

test "row subgroups seek misaligned columns and share dictionary backing across reader lifetimes" {
    const t = std.testing;
    const subgroups = @import("../row_subgroups.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixture = try subgroups.testFixture(a);
    const rg = &fixture.meta.row_groups.items[0];
    const group = (try subgroups.Group.init(a, fixture.bytes, rg, &fixture.meta, &.{ true, true, true }, 8)).?;
    const src: RGSrc = .{ .bytes = fixture.bytes, .byte_origin = 0 };
    for (0..3) |ci| {
        var whole = (try SliceReader.init(a, t.allocator, rg, &fixture.meta, src, ci, .{})).?;
        defer whole.deinit();
        const expected = try whole.next(a, 4096);
        for (group.ranges) |range| {
            var r = (try SliceReader.init(a, t.allocator, rg, &fixture.meta, src, ci, .{})).?;
            defer r.deinit();
            try r.seekSubgroup(a, .{ .group = &group, .rows = range });
            if (ci == 1) try t.expect(r.raw.bytes.dictionary.?.ptr == group.columns[ci].?.dictionary.?.bytes.ptr);
            const got = try r.next(a, range.hi - range.lo);
            switch (expected) {
                inline .i64, .string => |want, tag| {
                    const actual = @field(got, @tagName(tag));
                    try t.expectEqual(range.hi - range.lo, actual.values.len);
                    for (actual.values, 0..) |value, i| {
                        const def = if (want.def_levels) |d| d[range.lo + i] else want.max_def;
                        try t.expectEqual(def, if (actual.def_levels) |d| d[i] else actual.max_def);
                        if (def < want.max_def) continue;
                        if (tag == .string) try t.expectEqualStrings(want.values[range.lo + i], value) else try t.expectEqual(want.values[range.lo + i], value);
                    }
                },
                else => unreachable,
            }
        }
    }
}

test "a seeked reader gates from its subgroup's first row: lead-in rows, a skipped first page, a mid-page end" {
    const t = std.testing;
    const subgroups = @import("../row_subgroups.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixture = try subgroups.testFixture(a);
    const rg = &fixture.meta.row_groups.items[0];
    const group = (try subgroups.Group.init(a, fixture.bytes, rg, &fixture.meta, &.{ true, true, true }, 8)).?;
    const src: RGSrc = .{ .bytes = fixture.bytes, .byte_origin = 0 };
    // Column `v` writes 141-row pages: row r is on page r / 141.
    const ci = 2;
    const page: usize = 141;
    var whole = (try SliceReader.init(a, t.allocator, rg, &fixture.meta, src, ci, .{})).?;
    defer whole.deinit();
    const want = (try whole.next(a, 4096)).i64;
    const present = struct {
        fn at(w: anytype, row: usize) bool {
            return if (w.def_levels) |d| d[row] == w.max_def else true;
        }
    }.at;
    const Case = struct { lo: usize, hi: usize, keep: []const usize };
    for ([_]Case{
        // Starts 50 rows into its first page, which holds selected rows: the 50 lead-in rows read past ungated.
        .{ .lo = page + 50, .hi = 3 * page, .keep = &.{ 0, 1, 90 } },
        // The first page holds no selected row of the subgroup: it is skipped, though rows before the subgroup's
        // start (the lead-in) would be selected were they counted from the page.
        .{ .lo = page + 50, .hi = 4 * page, .keep = &.{ page - 50 + 3, 2 * page - 50 + 140 } },
        // Ends mid-page, and starts on a page boundary (no lead-in).
        .{ .lo = 2 * page, .hi = 3 * page + 20, .keep = &.{ 5, page + 10, page + 19 } },
    }) |c| {
        const n = c.hi - c.lo;
        var gate = try @import("../filter/selection.zig").SelectionVector.init(a, n);
        gate.clearAll();
        for (c.keep) |k| gate.set(k, true);
        var r = (try SliceReader.init(a, t.allocator, rg, &fixture.meta, src, ci, .{ .row_gate = &gate })).?;
        defer r.deinit();
        try r.seekSubgroup(a, .{ .group = &group, .rows = .{ .lo = c.lo, .hi = c.hi } });
        const got = (try r.next(a, n)).i64;
        try t.expectEqual(n, got.values.len);
        for (0..n) |i| {
            const row = c.lo + i;
            const first = row / page * page;
            const page_kept = for (c.keep) |k| {
                if (c.lo + k >= first and c.lo + k < first + page) break true;
            } else false;
            if (!page_kept) {
                // A page the gate selects nothing in is never read: its rows stand as nulls.
                try t.expect(!present(got, i));
            } else if (gate.isActive(i)) {
                try t.expectEqual(present(want, row), present(got, i));
                if (present(want, row)) try t.expectEqual(want.values[row], got.values[i]);
            }
        }
    }
}

test "chunkDictionary gives a string chunk's dictionary only when every data page is coded by it" {
    const testing = std.testing;
    for ([_][]const u8{ "ci/fixtures/parquet/topn_gather_a.parquet", "ci/fixtures/parquet/topn_gather_b.parquet" }) |path| {
        const bytes = metadata.readFileSlice(path, testing.allocator) catch |err| {
            if (err == error.FileNotFound) return error.SkipZigTest;
            return err;
        };
        defer testing.allocator.free(bytes);
        var meta = try metadata.open(testing.allocator, bytes);
        defer meta.deinit(testing.allocator);
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const src: types.RGSrc = .{ .bytes = bytes, .byte_origin = 0 };
        for (meta.row_groups.items) |*rg| {
            // `s` outgrows its dictionary page and turns PLAIN; `c` stays coded; `id` is not a string.
            try testing.expect(try chunkDictionary(a, rg, &meta, src, 2) == null);
            try testing.expect(try chunkDictionary(a, rg, &meta, src, 0) == null);
            const dict = (try chunkDictionary(a, rg, &meta, src, 7)).?;
            // Eight values (those ending 0 or 5 fall on the rows holding '') and the empty string; NULL is no entry.
            try testing.expectEqual(@as(usize, 9), dict.len);
            var whole = (try SliceReader.init(a, testing.allocator, rg, &meta, src, 7, .{})).?;
            defer whole.deinit();
            const col = (try whole.next(a, @intCast(rg.num_rows))).string;
            for (col.values, 0..) |v, i| {
                if (col.def_levels.?[i] < col.max_def) continue;
                for (dict) |d| {
                    if (std.mem.eql(u8, d, v)) break;
                } else return error.TestValueNotInDictionary;
            }
        }
    }
}

test "SliceReader borrow_page skips slice copies inside a page and copies across pages" {
    const testing = std.testing;
    const bytes = metadata.readFileSlice("ci/fixtures/parquet/topn_gather_a.parquet", testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(bytes);
    var meta = try metadata.open(testing.allocator, bytes);
    defer meta.deinit(testing.allocator);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const src: RGSrc = .{ .bytes = bytes, .byte_origin = 0 };
    const rg = &meta.row_groups.items[1];
    // Column 2 switches from dictionary to PLAIN mid-chunk with ~40-row pages.
    var whole_reader = (try SliceReader.init(a, testing.allocator, rg, &meta, src, 2, .{})).?;
    defer whole_reader.deinit();
    const want = (try whole_reader.next(a, @intCast(rg.num_rows))).string;

    // Clamped to `pageValuesLeft()`, each slice borrows page/dictionary memory without copying to the slice arena.
    var borrowed = (try SliceReader.init(a, testing.allocator, rg, &meta, src, 2, .{})).?;
    defer borrowed.deinit();
    borrowed.borrow_page = true;
    var slice = std.heap.ArenaAllocator.init(testing.allocator);
    defer slice.deinit();
    var done: usize = 0;
    var saw_multi_page = false;
    var within_page_slices: usize = 0;
    var within_page_u8_bytes: usize = 0;
    const Counter = struct {
        inner: std.mem.Allocator,
        u8_bytes: *usize,

        fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (alignment.toByteUnits() == 1) self.u8_bytes.* += len;
            return self.inner.rawAlloc(len, alignment, ret_addr);
        }
        fn resize(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.inner.rawResize(buf, alignment, new_len, ret_addr);
        }
        fn remap(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.inner.rawRemap(buf, alignment, new_len, ret_addr);
        }
        fn free(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.inner.rawFree(buf, alignment, ret_addr);
        }
    };
    while (done < want.values.len) {
        _ = slice.reset(.free_all);
        var n: usize = @min(16, want.values.len - done);
        const left = borrowed.raw.bytes.pageValuesLeft();
        if (left > 0 and left < n) {
            n = left;
            saw_multi_page = true;
        }
        var slice_u8_bytes: usize = 0;
        var counter: Counter = .{ .inner = slice.allocator(), .u8_bytes = &slice_u8_bytes };
        const ca: std.mem.Allocator = .{
            .ptr = &counter,
            .vtable = &.{ .alloc = Counter.alloc, .resize = Counter.resize, .remap = Counter.remap, .free = Counter.free },
        };
        const got = (try borrowed.next(ca, n)).string;
        if (left > 0) {
            within_page_slices += 1;
            within_page_u8_bytes += slice_u8_bytes;
        }
        for (got.values, 0..) |v, i| {
            const null_want = want.def_levels.?[done + i] < want.max_def;
            try testing.expectEqual(null_want, got.def_levels.?[i] < got.max_def);
            if (!null_want) try testing.expectEqualStrings(want.values[done + i], v);
        }
        done += n;
    }
    try testing.expect(saw_multi_page);
    try testing.expect(within_page_slices > 0);
    try testing.expectEqual(@as(usize, 0), within_page_u8_bytes);

    // An unclamped slice spanning pages must copy out of pages before advancing so page resets never dangle.
    var cross = (try SliceReader.init(a, testing.allocator, rg, &meta, src, 2, .{})).?;
    defer cross.deinit();
    cross.borrow_page = true;
    _ = slice.reset(.free_all);
    const got_all = (try cross.next(slice.allocator(), want.values.len)).string;
    for (got_all.values, 0..) |v, i| {
        const null_want = want.def_levels.?[i] < want.max_def;
        try testing.expectEqual(null_want, got_all.def_levels.?[i] < got_all.max_def);
        if (!null_want) try testing.expectEqualStrings(want.values[i], v);
    }
}

fn expectSameColumn(want: column_view.Column, got: column_view.Column) !void {
    const testing = std.testing;
    try testing.expectEqual(std.meta.activeTag(want), std.meta.activeTag(got));
    switch (want) {
        inline else => |w, tag| {
            const g = @field(got, @tagName(tag));
            const T = @typeInfo(@TypeOf(w.values)).pointer.child;
            try testing.expectEqual(w.values.len, g.values.len);
            if (T == []const u8) {
                for (w.values, g.values) |x, y| try testing.expectEqualStrings(x, y);
                try testing.expectEqual(w.dict.len, g.dict.len);
                for (w.dict, g.dict) |x, y| try testing.expectEqualStrings(x, y);
            } else {
                try testing.expectEqualSlices(u8, std.mem.sliceAsBytes(w.values), std.mem.sliceAsBytes(g.values));
                try testing.expectEqualSlices(u8, std.mem.sliceAsBytes(w.dict), std.mem.sliceAsBytes(g.dict));
            }
            if (w.codes) |c| try testing.expectEqualSlices(u32, c, g.codes.?) else try testing.expect(g.codes == null);
            if (w.def_levels) |d|
                try testing.expectEqualSlices(u32, d, g.def_levels.?)
            else
                try testing.expect(g.def_levels == null);
        },
    }
}

test "a pooled slice reader reuses its page and decodes the same rows" {
    const testing = std.testing;
    const bytes = try metadata.readFileSlice("ci/fixtures/parquet/topn_gather_a.parquet", testing.allocator);
    defer testing.allocator.free(bytes);
    var meta = try metadata.open(testing.allocator, bytes);
    defer meta.deinit(testing.allocator);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const src: RGSrc = .{ .bytes = bytes, .byte_origin = 0 };
    const rg = &meta.row_groups.items[1];
    var pool = SliceScratch.init(testing.allocator);
    defer pool.deinit();
    try pool.reserve(1);
    for (0..rg.columns.items.len) |ci| {
        var owned = (try SliceReader.init(a, testing.allocator, rg, &meta, src, ci, .{})).?;
        defer owned.deinit();
        const n: usize = @intCast(rg.num_rows);
        const want = try owned.next(a, n);
        pool.rewind();
        var pooled = (try SliceReader.initPooled(a, testing.allocator, rg, &meta, src, ci, .{}, &pool)).?;
        const got = try pooled.next(a, n);
        try expectSameColumn(want, got);
        const page_ptr = pooled.scratch.page.ptr;
        const page_len = pooled.scratch.page.len;
        pooled.deinit();
        pool.rewind();
        if (page_len > 0) {
            const slot = pool.checkout();
            try testing.expectEqual(page_ptr, slot.scratch.page.ptr);
            if (std.debug.runtime_safety) try testing.expectEqual(SliceScratch.reuse_poison, slot.scratch.page[0]);
            pool.rewind();
        }
        var again = (try SliceReader.initPooled(a, testing.allocator, rg, &meta, src, ci, .{}, &pool)).?;
        defer again.deinit();
        try expectSameColumn(want, try again.next(a, n));
    }
}

test "retained delta pages reset under the decode ledger, including optional levels" {
    const testing = std.testing;
    const encoder = @import("../writer/encoder.zig");
    var build = std.heap.ArenaAllocator.init(testing.allocator);
    defer build.deinit();
    const arena = build.allocator();
    const value_len = 2048;
    const prefix_len = 2000;
    const per_page = (1 << 20) / (value_len + 4);
    const n = per_page * 40 * 5 / 4;
    const prefix = try arena.alloc(u8, prefix_len);
    @memset(prefix, 'p');
    const values = try arena.alloc([]const u8, n);
    const defs = try arena.alloc(u32, n);
    for (values, defs, 0..) |*v, *d, i| {
        const present = i % 5 != 0;
        d.* = @intFromBool(present);
        if (!present) {
            v.* = "";
            continue;
        }
        const buf = try arena.alloc(u8, value_len);
        @memcpy(buf[0..prefix_len], prefix);
        _ = std.fmt.bufPrint(buf[prefix_len..], "{d:0>48}", .{i}) catch unreachable;
        v.* = buf;
    }
    const elem: schema.SchemaElement = .{
        .name = "s",
        .type = .BYTE_ARRAY,
        .repetition_type = .OPTIONAL,
        .type_length = null,
        .num_children = 0,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const enc = try encoder.encodeColumn(arena, .{
        .values = .{ .string = .{
            .values = values,
            .def_levels = defs,
            .max_def = 1,
            .has_nulls = true,
        } },
        .schema_elem = &elem,
        .path_in_schema = &.{"s"},
        .codec = .UNCOMPRESSED,
        .distinct = true,
        .dictionary_bloom = false,
        .page_bytes = 1 << 20,
    });
    var delta = false;
    for (enc.meta.encodings.items) |e| if (e == .DELTA_BYTE_ARRAY) {
        delta = true;
    };
    try testing.expect(delta);
    try testing.expect(enc.pages.len >= 8);
    var present_bytes: usize = 0;
    for (values, defs) |v, d| if (d == 1) {
        present_bytes += v.len;
    };
    try testing.expect(present_bytes > core_memory.lean_decode);

    var file_meta = schema.FileMetaData{
        .version = 2,
        .schema = .empty,
        .num_rows = @intCast(n),
        .created_by = null,
        .row_groups = .empty,
    };
    try file_meta.schema.append(arena, .{
        .type = null,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "schema",
        .num_children = 1,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    try file_meta.schema.append(arena, elem);
    var columns: std.ArrayList(schema.ColumnChunk) = .empty;
    try columns.append(arena, .{ .file_path = null, .file_offset = 0, .meta_data = enc.meta });
    try file_meta.row_groups.append(arena, .{
        .columns = columns,
        .total_byte_size = @intCast(enc.bytes.len),
        .num_rows = @intCast(n),
    });

    var budget: core_memory.SharedBudget = .{ .limit = core_memory.lean_decode };
    var charged: core_memory.Charged = .{ .child = testing.allocator, .budget = &budget };
    var pool = SliceScratch.init(charged.allocator());
    var pool_live = true;
    defer if (pool_live) pool.deinit();
    try pool.reserve(1);
    const src: RGSrc = .{ .bytes = enc.bytes, .byte_origin = 0 };
    const rg = &file_meta.row_groups.items[0];
    var reader = (try SliceReader.initPooled(arena, testing.allocator, rg, &file_meta, src, 0, .{}, &pool)).?;
    var reader_live = true;
    defer if (reader_live) reader.deinit();
    const first: usize = @intCast(enc.pages[0].rows);
    var at: usize = 0;
    var after_one: usize = 0;
    const mid = n / 2;
    while (at < n) {
        const k = @min(n - at, first);
        const got = try reader.next(arena, k);
        if (at == 0) {
            try testing.expect(got.string.has_nulls);
            try testing.expectEqual(@as(u32, 1), got.string.max_def);
            try testing.expectEqual(@as(u32, 0), got.string.def_levels.?[0]);
            try testing.expectEqualStrings(values[1], got.string.values[1]);
            after_one = reader.pages.queryCapacity();
            try testing.expect(after_one > 0);
        }
        if (at <= mid and at + k > mid and defs[mid] == 1) {
            try testing.expectEqualStrings(values[mid], got.string.values[mid - at]);
        }
        at += k;
    }
    const after_all = reader.pages.queryCapacity();
    try testing.expect(after_all <= after_one * 2);
    try testing.expect(after_all < core_memory.lean_decode / 2);
    try testing.expect(reader.dict_store.?.queryCapacity() < core_memory.lean_decode / 8);
    try testing.expect(budget.used.load(.monotonic) <= core_memory.lean_decode);
    reader.deinit();
    reader_live = false;
    pool.deinit();
    pool_live = false;
    try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
}

fn singleChunkMeta(
    a: std.mem.Allocator,
    elem: schema.SchemaElement,
    bytes: []const u8,
    codec: schema.CompressionCodec,
    num_values: usize,
) !schema.FileMetaData {
    var file_meta: schema.FileMetaData = .{
        .version = 2,
        .schema = .empty,
        .num_rows = @intCast(num_values),
        .created_by = null,
        .row_groups = .empty,
    };
    try file_meta.schema.append(a, .{
        .type = null,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "schema",
        .num_children = 1,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    try file_meta.schema.append(a, elem);
    var path: std.ArrayList([]const u8) = .empty;
    try path.append(a, elem.name);
    var columns: std.ArrayList(schema.ColumnChunk) = .empty;
    try columns.append(a, .{
        .file_path = null,
        .file_offset = 0,
        .meta_data = .{
            .type = elem.type.?,
            .encodings = .empty,
            .path_in_schema = path,
            .codec = codec,
            .num_values = @intCast(num_values),
            .total_uncompressed_size = @intCast(bytes.len),
            .total_compressed_size = @intCast(bytes.len),
            .data_page_offset = 0,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = null,
            .encoding_stats = null,
            .bloom_filter_offset = null,
            .bloom_filter_length = null,
        },
    });
    try file_meta.row_groups.append(a, .{
        .columns = columns,
        .total_byte_size = @intCast(bytes.len),
        .num_rows = @intCast(num_values),
    });
    return file_meta;
}

fn decodeSingleChunk(
    a: std.mem.Allocator,
    elem: schema.SchemaElement,
    bytes: []const u8,
    codec: schema.CompressionCodec,
    num_values: usize,
) !column_view.Column {
    var meta = try singleChunkMeta(a, elem, bytes, codec, num_values);
    var reader = (try SliceReader.init(
        a,
        std.testing.allocator,
        &meta.row_groups.items[0],
        &meta,
        .{ .bytes = bytes, .byte_origin = 0 },
        0,
        .{},
    )).?;
    defer reader.deinit();
    return reader.next(a, num_values);
}

fn checkDecimalFixture(
    fixture_path: []const u8,
    expected_physical: schema.Type,
    expected_precision: i32,
    expected_byte_width: u8,
) !void {
    const testing = std.testing;
    const file_bytes = metadata.readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var meta = try metadata.open(testing.allocator, file_bytes);
    defer meta.deinit(testing.allocator);

    try testing.expect(meta.row_groups.items.len >= 1);
    const rg0 = &meta.row_groups.items[0];
    try testing.expect(rg0.columns.items.len >= 1);

    const path: [1][]const u8 = .{"value"};
    const elem = meta.settledSchema(&path) orelse return error.SchemaLookupFailed;
    const kind = decimal_mod.kindFromSchema(&elem) orelse return error.NotRecognisedAsDecimal;
    try testing.expectEqual(expected_physical, kind.physical);
    try testing.expectEqual(expected_precision, kind.precision);
    try testing.expectEqual(@as(i32, 2), kind.scale);
    try testing.expectEqual(expected_byte_width, kind.byte_width);

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var reader = (try SliceReader.init(a, testing.allocator, rg0, &meta, .{ .bytes = file_bytes, .byte_origin = 0 }, 0, .{})).?;
    defer reader.deinit();
    const col = (try reader.next(a, @intCast(rg0.num_rows))).f64;

    try testing.expectEqual(@as(usize, 24), col.values.len);
    var sum: f64 = 0;
    for (col.values, 0..) |v, i| {
        const present = if (col.def_levels) |dl| dl[i] == col.max_def else true;
        if (!present) continue;
        sum += v;
        try testing.expectApproxEqAbs(@as(f64, @floatFromInt(i + 1)), v, 1e-9);
        const raw: i128 = switch (col.unscaled.?) {
            .i32 => |s| s[i],
            .i64 => |s| s[i],
            .i128 => |s| s[i],
        };
        try testing.expectEqual(@as(i128, @intCast((i + 1) * 100)), raw);
    }
    try testing.expectApproxEqAbs(@as(f64, 300.0), sum, 1e-9);
}

test "SliceReader decodes Apache parquet-testing decimal fixtures (int32, int64, flba, legacy flba, byte_array)" {
    const cases = [_]struct { path: []const u8, physical: schema.Type, precision: i32, byte_width: u8 }{
        .{ .path = "data/parquet-testing/data/int32_decimal.parquet", .physical = .INT32, .precision = 4, .byte_width = 0 },
        .{ .path = "data/parquet-testing/data/int64_decimal.parquet", .physical = .INT64, .precision = 10, .byte_width = 0 },
        .{ .path = "data/parquet-testing/data/fixed_length_decimal.parquet", .physical = .FIXED_LEN_BYTE_ARRAY, .precision = 25, .byte_width = 11 },
        .{ .path = "data/parquet-testing/data/fixed_length_decimal_legacy.parquet", .physical = .FIXED_LEN_BYTE_ARRAY, .precision = 13, .byte_width = 6 },
        .{ .path = "data/parquet-testing/data/byte_array_decimal.parquet", .physical = .BYTE_ARRAY, .precision = 4, .byte_width = 0 },
    };
    for (cases) |c| try checkDecimalFixture(c.path, c.physical, c.precision, c.byte_width);
}

fn decimalPagesChunk(arena: std.mem.Allocator, pages: []const struct { bool, i32, []const u8 }) ![]const u8 {
    const thrift = @import("../thrift.zig");
    var chunk: std.ArrayList(u8) = .empty;
    for (pages) |pg| {
        const dictionary, const n, const body = pg;
        const header = schema.PageHeader{
            .type = if (dictionary) .DICTIONARY_PAGE else .DATA_PAGE,
            .uncompressed_page_size = @intCast(body.len),
            .compressed_page_size = @intCast(body.len),
            .crc = null,
            .data_page_header = if (dictionary) null else .{
                .num_values = n,
                .encoding = .RLE_DICTIONARY,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
            .dictionary_page_header = if (!dictionary)
                null
            else
                .{ .num_values = n, .encoding = .PLAIN, .is_sorted = null },
            .data_page_header_v2 = null,
        };
        var w = thrift.Writer.init(arena);
        try header.write(&w);
        try chunk.appendSlice(arena, w.bytes());
        try chunk.appendSlice(arena, body);
    }
    return chunk.items;
}

test "SliceReader: FLBA DECIMAL rejects width > 16 and a second dictionary page, after data or after the first" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const wide_elem: schema.SchemaElement = .{
        .type = .FIXED_LEN_BYTE_ARRAY,
        .type_length = 17,
        .repetition_type = .REQUIRED,
        .name = "d",
        .num_children = 0,
        .converted_type = null,
        .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 39 } },
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    try testing.expectError(error.DecimalByteWidthTooLarge, decodeSingleChunk(a, wide_elem, &.{0}, .UNCOMPRESSED, 1));

    const elem: schema.SchemaElement = .{
        .type = .FIXED_LEN_BYTE_ARRAY,
        .type_length = 4,
        .repetition_type = .REQUIRED,
        .name = "d",
        .num_children = 0,
        .converted_type = null,
        .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 9 } },
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const dict: [8]u8 = @splat(0); // two 4-byte entries
    const data = [_]u8{ 1, 2 << 1, 0 };
    const dict_page = .{ true, 2, @as([]const u8, &dict) };
    const data_page = .{ false, 2, @as([]const u8, &data) };
    const back_to_back = try decimalPagesChunk(a, &.{ dict_page, dict_page, data_page });
    try testing.expectError(error.UnexpectedDictionaryPage, decodeSingleChunk(a, elem, back_to_back, .UNCOMPRESSED, 2));
    const after_data = try decimalPagesChunk(a, &.{ dict_page, data_page, dict_page, data_page });
    try testing.expectError(error.UnexpectedDictionaryPage, decodeSingleChunk(a, elem, after_data, .UNCOMPRESSED, 4));
    const good = try decimalPagesChunk(a, &.{ dict_page, data_page });
    const col = (try decodeSingleChunk(a, elem, good, .UNCOMPRESSED, 2)).f64;
    try testing.expectEqual(@as(usize, 2), col.values.len);
}

test "decimal: INT32/INT64 backings decode round-trip through encoder and SliceReader" {
    const testing = std.testing;
    const encoder = @import("../writer/encoder.zig");
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    { // INT32-backed, scale 2 -> raw / 100
        const raw = [_]i32{ 12345, -6789, 100, 0, 999999 };
        const elem = schema.SchemaElement{
            .type = .INT32,
            .type_length = null,
            .repetition_type = .REQUIRED,
            .name = "value",
            .num_children = 0,
            .converted_type = .DECIMAL,
            .logical_type = null,
            .scale = 2,
            .precision = 9,
            .field_id = null,
        };
        const p = try encoder.plan(arena, .{
            .values = .{ .i32 = .{ .values = &raw } },
            .schema_elem = &elem,
            .path_in_schema = &[_][]const u8{"value"},
            .codec = .UNCOMPRESSED,
        });
        const built = try arena.alloc(encoder.BuiltPage, p.pageCount());
        for (built, 0..) |*pg, i| pg.* = try p.page(arena, i);
        const enc = try p.finish(arena, built);
        const col = (try decodeSingleChunk(arena, elem, enc.bytes, .UNCOMPRESSED, raw.len)).f64;
        const want = [_]f64{ 123.45, -67.89, 1.00, 0.0, 9999.99 };
        try testing.expectEqual(want.len, col.values.len);
        try testing.expectEqualSlices(i32, &raw, col.unscaled.?.i32);
        for (want, col.values) |w, g| try testing.expectApproxEqAbs(w, g, 1e-9);
    }

    { // INT64-backed, scale 3
        const raw = [_]i64{ 1000, -250, 0, 123456789 };
        const elem = schema.SchemaElement{
            .type = .INT64,
            .type_length = null,
            .repetition_type = .REQUIRED,
            .name = "value",
            .num_children = 0,
            .converted_type = .DECIMAL,
            .logical_type = null,
            .scale = 3,
            .precision = 18,
            .field_id = null,
        };
        const p = try encoder.plan(arena, .{
            .values = .{ .i64 = .{ .values = &raw } },
            .schema_elem = &elem,
            .path_in_schema = &[_][]const u8{"value"},
            .codec = .UNCOMPRESSED,
        });
        const built = try arena.alloc(encoder.BuiltPage, p.pageCount());
        for (built, 0..) |*pg, i| pg.* = try p.page(arena, i);
        const enc = try p.finish(arena, built);
        const col = (try decodeSingleChunk(arena, elem, enc.bytes, .UNCOMPRESSED, raw.len)).f64;
        const want = [_]f64{ 1.0, -0.25, 0.0, 123456.789 };
        try testing.expectEqual(want.len, col.values.len);
        try testing.expectEqualSlices(i64, &raw, col.unscaled.?.i64);
        for (want, col.values) |w, g| try testing.expectApproxEqAbs(w, g, 1e-6);
    }
}

test "decimal: nullable BYTE_ARRAY round-trip to FLBA preserves definition levels and exactness" {
    const testing = std.testing;
    const encoder = @import("../writer/encoder.zig");
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const elem = schema.SchemaElement{
        .type = .BYTE_ARRAY,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "balance",
        .num_children = 0,
        .converted_type = .DECIMAL,
        .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 9 } },
        .scale = 2,
        .precision = 9,
        .field_id = null,
    };
    const raw_strs = [_][]const u8{
        "",
        &[_]u8{ 0x30, 0x39 },
        &[_]u8{ 0xEC, 0x78 },
        "",
        &[_]u8{ 0x0F, 0x42, 0x3F },
        "",
        &[_]u8{0x05},
        "",
    };
    const def_levels = [_]u32{ 0, 1, 1, 0, 1, 0, 1, 0 };
    const p1 = try encoder.plan(arena, .{
        .values = .{ .string = .{ .values = &raw_strs, .def_levels = &def_levels, .max_def = 1 } },
        .schema_elem = &elem,
        .path_in_schema = &[_][]const u8{"balance"},
        .codec = .UNCOMPRESSED,
    });
    const b1 = try arena.alloc(encoder.BuiltPage, p1.pageCount());
    for (b1, 0..) |*pg, i| pg.* = try p1.page(arena, i);
    const enc = try p1.finish(arena, b1);

    const decoded = (try decodeSingleChunk(arena, elem, enc.bytes, .UNCOMPRESSED, 8)).f64;
    const raw = decoded.unscaled.?.i128;
    try testing.expectEqual(@as(usize, 8), raw.len);
    try testing.expectEqualSlices(u32, &def_levels, decoded.def_levels.?);
    try testing.expectEqualSlices(i128, &.{ 0, 12345, -5000, 0, 999999, 0, 5, 0 }, raw);

    // Filter to rows 2..6 and re-encode as FLBA(4) DECIMAL(9, 2).
    var out_elem = elem;
    out_elem.type = .FIXED_LEN_BYTE_ARRAY;
    out_elem.type_length = 4;
    const kept_vals = raw[2..6];
    const kept_defs = decoded.def_levels.?[2..6];
    const p2 = try encoder.plan(arena, .{
        .values = .{ .i128 = .{ .values = kept_vals, .def_levels = kept_defs, .max_def = 1 } },
        .schema_elem = &out_elem,
        .path_in_schema = &[_][]const u8{"balance"},
        .codec = .UNCOMPRESSED,
    });
    const b2 = try arena.alloc(encoder.BuiltPage, p2.pageCount());
    for (b2, 0..) |*pg, i| pg.* = try p2.page(arena, i);
    const re_enc = try p2.finish(arena, b2);

    const back = (try decodeSingleChunk(arena, out_elem, re_enc.bytes, .UNCOMPRESSED, 4)).f64;
    try testing.expectEqualSlices(u32, &.{ 1, 0, 1, 0 }, back.def_levels.?);
    try testing.expectEqualSlices(i128, &.{ -5000, 0, 999999, 0 }, back.unscaled.?.i128);
}
