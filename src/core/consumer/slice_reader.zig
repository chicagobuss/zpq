const std = @import("std");
const metadata = @import("../parquet/metadata.zig");
const schema = @import("../schema.zig");
const column_mod = @import("../parquet/column.zig");
const column_view = @import("../parquet/column_view.zig");
const decimal_mod = @import("../parquet/decimal.zig");
const int96_mod = @import("../parquet/int96.zig");
const core_memory = @import("../memory.zig");
const types = @import("types.zig");
const RGSrc = types.RGSrc;
const DecodeSite = types.DecodeSite;
const enterChunk = types.enterChunk;
const DecodeOptions = column_mod.DecodeOptions;
const DecodeScratch = column_mod.DecodeScratch;
const SliceScratch = @import("../parquet/page.zig").SliceScratch;
const flbaWidth = @import("column.zig").flbaWidth;
const float_list = @import("../float_list.zig");
const meaning_mod = @import("../parquet/meaning.zig");
const widen = @import("column.zig").widen;
const liftLevels = @import("column.zig").liftLevels;
const valuesCol = @import("column.zig").valuesCol;
const codedCol = @import("column.zig").codedCol;

/// One flat column chunk decoded a slice of rows at a time. Each reader keeps its own page buffers, so the memory held
/// is a slice of values plus a page per column (and a byte-array column's dictionary): fixed-width readers recycle
/// theirs (`scratch`); byte-array readers decode a page at a time onto `pages`, copy the slice's bytes out and free the
/// page once it is drained. A retained byte column keeps the dictionary on `dict_store` for the chunk and resets
/// `pages` between pages. Only decompression goes through `scratch`.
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
    /// Non-retained byte-array dictionary until `holdDictionary`.
    held: std.mem.Allocator,
    dict_held: bool = false,
    levels: schema.Levels,
    dec: ?decimal_mod.Kind,
    float16: bool,
    int96: bool,
    /// How its values widen to the type the query reads (`FileMetaData.widened`).
    wide: ?schema.FileMetaData.Widened = null,
    /// The chunk's dictionary widened, on `held`: slices share it, as they share the stored one.
    wide_dict: ?column_view.Column = null,
    left: usize,
    /// Data pages `skip` passed over without decompressing them.
    pages_passed: usize = 0,
    /// Only the levels are read (see `levelsOnly`): a count(col)'s column.
    levels_only: bool = false,
    /// The chunk it reads, re-marked as each slice starts (`enterChunk`).
    site: DecodeSite,
    /// When set, the texts of a slice's last page borrow that page's buffer, and texts from the dictionary borrow
    /// the dictionary, which lives as long as the reader. Only plain ones of the pages before the last, which are gone by
    /// then, are copied (`copyBytes`). Numbers are borrowed where one page has the whole slice (`lent`).
    borrow_page: bool = false,
    list: ?*float_list.Cursor = null,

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
        const list_info = meaning_mod.floatListAt(meta, cm.leaf);
        const is_list = list_info != null;
        if (is_list and (rg.num_rows < 0 or cm.num_values < 0 or (rg.num_rows > 0 and cm.num_values < rg.num_rows)))
            return error.BadMetadata;
        var decode_options = column_mod.chunkOptions(decode_options_in, meta, cm);
        if (is_list) {
            decode_options.list_runs = true;
            decode_options.fast_levels = true;
        }
        const levels = meta.storedLevels(cm.leaf) orelse return error.BadMetadata;
        const wide = meta.widened(cm.leaf);
        const se = meta.storedSchema(cm.leaf);
        const dec: ?decimal_mod.Kind = if (se) |e| decimal_mod.exactKind(&e.element) else null;
        if (dec) |k| {
            if (cm.type == .FIXED_LEN_BYTE_ARRAY and
                (k.byte_width == 0 or k.byte_width > decimal_mod.MAX_FLBA_BYTE_WIDTH))
                return error.DecimalByteWidthTooLarge;
        }
        const start: usize = if (cm.dictionary_page_offset) |dp| @intCast(dp) else @intCast(cm.data_page_offset);
        const len: usize = @intCast(cm.total_compressed_size);
        // Programmer invariant (stripped under ReleaseFast; never for user input): the caller framed `src` around `cm`.
        std.debug.assert(start >= @as(usize, @intCast(src.byte_origin)));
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
                const pages_alloc = if (is_list) pages.allocator() else a;
                var r = Reader.initWithOptions(chunk, cm.codec, levels, pages_alloc, decode_options, scratch);
                if (is_list) {
                    r.recycleDataPages();
                    r.pages.borrow = true;
                }
                r.value_budget = @intCast(cm.num_values);
                break :blk @unionInit(Raw, tag, r);
            },
            .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY, .INT96 => blk: {
                const Reader = column_mod.ColumnChunkReader([]const u8);
                // The dictionary is the slot's chunk store. Decoder temps stay on the page arena, which resets
                // between pages. Compressed data pages replace one scratch buffer instead of accumulating there.
                const pages_alloc = if (slot != null or is_list) pages.allocator() else a;
                var r = Reader.initWithOptions(chunk, cm.codec, levels, pages_alloc, decode_options, scratch);
                r.recycleDataPages();
                if (is_list) r.pages.borrow = true;
                if (slot) |s| {
                    r.dictionary_arena = s.dictionary.allocator();
                    r.pages.dictionary_arena = s.dictionary.allocator();
                } else if (is_list) {
                    r.dictionary_arena = a;
                    r.pages.dictionary_arena = a;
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
        const ls: ?*float_list.Cursor = if (list_info) |info| blk: {
            const p = try a.create(float_list.Cursor);
            p.* = .{ .info = info };
            break :blk p;
        } else null;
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
            .float16 = if (se) |e| schema.isFloat16(e.element) else false,
            .int96 = cm.type == .INT96,
            .wide = wide,
            .left = @intCast(if (is_list) rg.num_rows else cm.num_values),
            .site = .{ .rg = rg, .column = ci },
            .list = ls,
        };
    }

    /// The reader was given the chunk without the pages that have its first `rows` rows.
    pub fn startsAt(self: *SliceReader, rows: usize) void {
        if (self.list != null) {
            std.debug.assert(rows == 0);
            return;
        }
        self.left -= rows;
        switch (self.raw.*) {
            inline else => |*r| {
                r.value_budget -= rows;
                if (rows > 0) r.pages.ordinal = @TypeOf(r.pages).uncounted;
            },
        }
    }

    /// Jump directly to a data page located by `OffsetIndex`, leaving any leading dictionary page deferred at offset 0.
    pub fn seekPage(
        self: *SliceReader,
        byte_off: usize,
        page_ordinal: u32,
        has_dict: bool,
        first_row: usize,
    ) void {
        std.debug.assert(first_row <= self.left);
        self.left -= first_row;
        switch (self.raw.*) {
            inline else => |*r| {
                if (self.list == null) r.value_budget -= first_row;
                r.pages.pos = byte_off;
                r.pages.ordinal = page_ordinal;
                r.data_page_seen = true;
                if (has_dict) r.dictionary_at = .{ .pos = 0, .ordinal = 0 };
            },
        }
    }

    /// What this thread reads next is this column (`enterChunk`), for whoever calls more than `next`.
    pub fn enter(self: *const SliceReader) void {
        enterChunk(self.site.rg, self.site.column);
    }

    pub fn deinit(self: *SliceReader) void {
        if (self.list) |ls| ls.deinit(self.scratch.gpa);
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
        const l = meta.storedLevels(cm.leaf) orelse return false;
        return l.max_rep == 0 or (l.max_rep == 1 and meaning_mod.floatListAt(meta, cm.leaf) != null);
    }

    /// Read only definition levels from here on, for a column that only count(col) reads: no value is decoded, so one
    /// that would not decode fails no such query. A REQUIRED column has none.
    pub fn levelsOnly(self: *SliceReader) void {
        if (self.levels.max_def > 0 and (self.levels.max_rep == 0 or self.list != null)) self.levels_only = true;
    }

    /// Only these rows of the next flat slice will be used. The mask lives for this call alone.
    pub fn nextKept(self: *SliceReader, a: std.mem.Allocator, n: usize, keep: []const u64) !column_view.Column {
        if (self.list != null) return self.nextLists(a, n, keep, false);
        if (keep.len == 0) return self.next(a, n);
        switch (self.raw.*) {
            inline else => |*r| {
                // An empty byte string cannot stand in for a required fixed-width value during conversion.
                if (r.type_length != 0 and self.levels.max_def == 0) return self.next(a, n);
                r.selection = .{ .keep = keep, .len = n, .left = self.left };
                defer r.selection = null;
                return self.next(a, n);
            },
        }
    }

    /// The next `n` rows (fewer only at the chunk's end), on `a`.
    pub fn next(self: *SliceReader, a: std.mem.Allocator, n_want: usize) !column_view.Column {
        if (self.list != null) return self.nextLists(a, n_want, &.{}, false);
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
                        std.debug.assert(entries.dict.len == c.dict.len);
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
        if (self.dec == null) if (try self.lent(n)) |column| return column;
        if (n != 0 and !self.levels_only and self.dec == null and !self.float16 and !self.int96) {
            switch (self.raw.*) {
                inline .i32, .i64, .bytes => |*r| if (r.options.any_dictionary and r.options.encoded)
                    return self.nextCoded(@TypeOf(r.*).Value, r, a, n),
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

    fn nextCoded(
        self: *SliceReader,
        comptime T: type,
        r: *column_mod.ColumnChunkReader(T),
        a: std.mem.Allocator,
        n: usize,
    ) !column_view.Column {
        r.options.fast_levels = true;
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

    /// The `n` values of a slice where their page has them, if it's a page of plain numbers without NULL that has all of
    /// them. They stay until the next slice.
    fn lent(self: *SliceReader, n: usize) !?column_view.Column {
        if (!self.borrow_page or self.levels_only or n == 0) return null;
        switch (self.raw.*) {
            inline .i32, .i64, .f32, .f64 => |*r, lane| {
                if (r.pageValuesLeft() == 0 and !try r.nextPage()) return null;
                return @unionInit(column_view.Column, @tagName(lane), .{
                    .values = try r.lend(n) orelse return null,
                    .max_def = @intCast(self.levels.max_def),
                });
            },
            else => return null,
        }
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
            if (!self.borrow_page or got + want != values.len and r.active != .rle_dict) {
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
    }

    /// Reset `pages`, giving back what its pages drew. The dictionary store is the chunk's and stays.
    pub fn resetPages(self: *SliceReader) void {
        _ = self.pages.reset(.retain_capacity);
        if (self.retained) return;
    }

    /// Expect every list page (fetched and skipped stand-ins) to match these row counts from `OffsetIndex`.
    pub fn expectListPages(self: *SliceReader, rows: []const usize) void {
        self.list.?.expected_pages = rows;
    }

    /// Pass over the next page by its header, or over what is left of the one at hand, if that is at most `most` rows.
    /// Nothing of it is decompressed or decoded, so nobody learns of damage in it. Returns the rows passed over, or null
    /// if there are more.
    pub fn passPage(self: *SliceReader, most: usize) !?usize {
        if (self.list) |ls| {
            // Only an index that was checked says how many lists a page has. Its own header may be false.
            if (ls.expected_pages == null or ls.rep.left > 0) return null;
            if (ls.v2_rows) |want| if (ls.page_rows != want) return error.UnexpectedPage;
            if (ls.expected_rows) |want| if (ls.page_rows != want) return error.IndexDisagrees;
            ls.v2_rows = null;
            ls.expected_rows = null;
            ls.page_rows = 0;
            switch (self.raw.*) {
                inline else => |*r| r.leavePage(),
            }
        }
        const rows = switch (self.raw.*) {
            inline else => |*r| try self.passPageOf(r, @min(most, self.left)),
        } orelse return null;
        if (self.list) |ls| try ls.passExpected(rows);
        self.left -= rows;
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
        if (self.list != null) {
            var left = @min(n_want, self.left);
            while (left > 0) {
                if (try self.passPage(left)) |rows| {
                    left -= rows;
                    continue;
                }
                const ls = self.list.?;
                const n = if (ls.expected_pages == null) left else if (ls.rep.left > 0)
                    @min(left, ls.expected_rows.? -| ls.page_rows)
                else
                    1;
                _ = try self.nextLists(a, @max(1, n), &.{}, true);
                left -= @max(1, n);
            }
            return;
        }
        const n = @min(n_want, self.left);
        var left = n;
        while (try self.passPage(left)) |rows| left -= rows;
        self.left -= left;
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

    pub inline fn listPageImmutable(_: *const SliceReader, r: anytype) bool {
        return r.pages.codec == .UNCOMPRESSED and r.pages.more == null;
    }

    pub fn copyListBytes(_: *SliceReader, a: std.mem.Allocator, live: [][]const u8) !void {
        _ = try copyBytes(a, live);
    }

    pub fn nextListPage(self: *SliceReader, r: anytype) !bool {
        self.resetPages();
        r.releaseExpansion();
        if (@TypeOf(r.*).Value == []const u8) self.armBytePage(r);
        if (!try r.nextPage()) return false;
        if (@TypeOf(r.*).Value == []const u8) try self.holdDictionary(r);
        return true;
    }

    fn nextLists(self: *SliceReader, a: std.mem.Allocator, n_want: usize, keep: []const u64, discard: bool) !column_view.Column {
        enterChunk(self.site.rg, self.site.column);
        const n = @min(n_want, self.left);
        self.left -= n;
        const mode: float_list.SliceOpts.Mode = if (self.levels_only)
            .levels
        else if (discard)
            .skip
        else if (self.borrow_page)
            .lend
        else
            .copy;
        const opts: float_list.SliceOpts = .{
            .max_def = @intCast(self.levels.max_def),
            .mode = mode,
            .at_end = self.left == 0,
        };
        return switch (self.raw.*) {
            inline .f32, .f64, .bytes => |*r| self.list.?.nextSlice(self, r, a, self.scratch.gpa, n, keep, opts),
            else => error.UnsupportedColumn,
        };
    }

    /// A DECIMAL slice: the f64 view with the exact integers beside.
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
        const bytes = @import("../parquet/test_fixtures.zig").readFileSlice(path, testing.allocator) catch |err| {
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
        .num_children = 4,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    try meta.schema.append(a, root);
    var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = n };
    var bytes: std.ArrayList(u8) = .empty;
    for ([_][]const u8{ "k", "s", "v", "required" }, 0..) |name, ci| {
        var se = root;
        se.name = name;
        se.num_children = null;
        se.type = if (ci == 1) .BYTE_ARRAY else .INT64;
        se.repetition_type = if (ci == 3) .REQUIRED else .OPTIONAL;
        try meta.schema.append(a, se);
        const defs = try a.alloc(u32, n);
        const ints = try a.alloc(i64, n);
        const strings = try a.alloc([]const u8, n);
        for (defs, ints, strings, 0..) |*d, *v, *s, i| {
            d.* = @intFromBool((i + ci) % 17 != 0 or i / 400 % 2 == 0);
            // The last column's are in no order, and so are plain.
            v.* = if (ci == 3) @bitCast(std.hash.int(@as(u64, i))) else @intCast(if (ci == 0) i % 37 else i);
            s.* = try std.fmt.allocPrint(a, "dictionary-string-{d}", .{i % 23});
        }
        const plan = try encoder.plan(a, .{
            .schema_elem = &se,
            .path_in_schema = &.{name},
            .page_rows = @as(usize, 53) + ci * 44,
            .dictionary_bloom = false,
            .codec = if (ci == 3) .SNAPPY else .UNCOMPRESSED,
            .values = if (ci == 1)
                .{ .string = .{ .values = strings, .def_levels = defs, .max_def = 1, .has_nulls = true } }
            else if (ci == 3)
                .{ .i64 = .{ .values = ints } }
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
        cm.leaf = .of(ci);
        try bytes.appendSlice(a, encoded.bytes);
        try rg.columns.append(a, .{ .file_path = null, .file_offset = off, .meta_data = cm });
        rg.total_byte_size += cm.total_uncompressed_size;
    }
    try meta.row_groups.append(a, rg);
    return .{ .bytes = bytes.items, .meta = meta };
}

test "a slice has levels from its first page on that has a null, whether its pages are codes, values or lent" {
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
        const bytes = try @import("../parquet/test_fixtures.zig").readFileSlice(path, a);
        const meta = try metadata.open(a, bytes);
        try expectLevels(a, bytes, &meta, &seen);
    }
}

const SeenLevels = std.EnumArray(enum { codes, codes_and_nulls, values, values_and_nulls, lent }, usize);

fn expectLevels(a: std.mem.Allocator, bytes: []const u8, meta: *const schema.FileMetaData, seen: *SeenLevels) !void {
    const t = std.testing;
    const src: RGSrc = .{ .bytes = bytes, .byte_origin = 0 };
    for (meta.row_groups.items) |*rg| for (0..rg.columns.items.len) |ci| {
        const n: usize = @intCast(rg.num_rows);
        var whole = (try SliceReader.init(a, t.allocator, rg, meta, src, ci, .{})).?;
        defer whole.deinit();
        const all = try whole.next(a, n);
        for ([_]bool{ false, true }) |borrow| for ([_]usize{ 7, 100, 333, 1000, n }) |len| {
            const options: DecodeOptions = .{ .encoded = true, .any_dictionary = true, .fast_levels = true };
            var some = (try SliceReader.init(a, t.allocator, rg, meta, src, ci, options)).?;
            defer some.deinit();
            some.borrow_page = borrow;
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
                        if (tag != .string and got.values.len > 0) for ([_][]const u8{ bytes, some.scratch.page }) |page| {
                            const at = @intFromPtr(got.values.ptr) -% @intFromPtr(page.ptr);
                            seen.getPtr(.lent).* += @intFromBool(at < page.len);
                        };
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
        };
    };
}

test "SliceReader borrow_page skips slice copies inside a page and copies across pages" {
    const testing = std.testing;
    const bytes = @import("../parquet/test_fixtures.zig").readFileSlice("ci/fixtures/parquet/topn_gather_a.parquet", testing.allocator) catch |err| {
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
    const bytes = try @import("../parquet/test_fixtures.zig").readFileSlice("ci/fixtures/parquet/topn_gather_a.parquet", testing.allocator);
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
    columns.items[0].meta_data.?.leaf = .of(0);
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
            .leaf = .of(0),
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
    const file_bytes = @import("../parquet/test_fixtures.zig").readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var meta = try metadata.open(testing.allocator, file_bytes);
    defer meta.deinit(testing.allocator);

    try testing.expect(meta.row_groups.items.len >= 1);
    const rg0 = &meta.row_groups.items[0];
    try testing.expect(rg0.columns.items.len >= 1);

    const elem = metadata.leafSchemaElement(&meta, try metadata.resolveColumn(&meta, "value")) orelse return error.SchemaLookupFailed;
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

fn rleU8(a: std.mem.Allocator, vals: []const u32, bw: u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < vals.len) {
        var j = i + 1;
        while (j < vals.len and vals[j] == vals[i]) j += 1;
        try out.append(a, @intCast((j - i) << 1));
        try out.append(a, @intCast(vals[i]));
        i = j;
    }
    _ = bw;
    return out.items;
}

fn testListMeta(a: std.mem.Allocator, phys: schema.Type, type_len: ?i32, outer_opt: bool, elem_opt: bool, num_rows: i64, chunk_len: i64, num_values: i64, dict_off: ?i64) !schema.FileMetaData {
    var items: std.ArrayList(schema.SchemaElement) = .empty;
    try items.append(a, .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 1, .scale = null, .precision = null, .field_id = null });
    try items.append(a, .{ .type = null, .type_length = null, .repetition_type = if (outer_opt) .OPTIONAL else .REQUIRED, .name = "emb", .num_children = 1, .logical_type = .{ .LIST = .{} }, .converted_type = .LIST, .scale = null, .precision = null, .field_id = null });
    try items.append(a, .{ .type = null, .type_length = null, .repetition_type = .REPEATED, .name = "list", .num_children = 1, .scale = null, .precision = null, .field_id = null });
    try items.append(a, .{ .type = phys, .type_length = type_len, .repetition_type = if (elem_opt) .OPTIONAL else .REQUIRED, .name = "element", .num_children = null, .logical_type = if (phys == .FIXED_LEN_BYTE_ARRAY) .{ .FLOAT16 = .{} } else null, .scale = null, .precision = null, .field_id = null });
    var cm: schema.ColumnMetaData = .{
        .type = phys,
        .encodings = .empty,
        .path_in_schema = .empty,
        .codec = .UNCOMPRESSED,
        .num_values = num_values,
        .total_uncompressed_size = chunk_len,
        .total_compressed_size = chunk_len,
        .data_page_offset = if (dict_off) |d| d else 0,
        .index_page_offset = null,
        .dictionary_page_offset = dict_off,
        .leaf = .of(0),
    };
    try cm.path_in_schema.appendSlice(a, &.{ "emb", "list", "element" });
    var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = chunk_len, .num_rows = num_rows };
    try rg.columns.append(a, .{ .file_path = null, .file_offset = 0, .meta_data = cm });
    var meta: schema.FileMetaData = .{ .version = 2, .schema = items, .num_rows = num_rows, .created_by = null, .row_groups = .empty };
    try meta.row_groups.append(a, rg);
    try meta.indexLeaves(a);
    return meta;
}

fn appendListPage(a: std.mem.Allocator, out: *std.ArrayList(u8), reps: []const u32, defs: []const u32, raw_vals: []const u8, enc: schema.Encoding, v2_rows: ?i32) !void {
    const thrift = @import("../thrift.zig");
    const rb = try rleU8(a, reps, 1);
    const db = try rleU8(a, defs, 2);
    var w = thrift.Writer.init(a);
    if (v2_rows) |nr| {
        const len: i32 = @intCast(rb.len + db.len + raw_vals.len);
        const h: schema.PageHeader = .{ .type = .DATA_PAGE_V2, .uncompressed_page_size = len, .compressed_page_size = len, .crc = null, .data_page_header = null, .dictionary_page_header = null, .data_page_header_v2 = .{
            .num_values = @intCast(reps.len),
            .num_nulls = 0,
            .num_rows = nr,
            .encoding = enc,
            .definition_levels_byte_length = @intCast(db.len),
            .repetition_levels_byte_length = @intCast(rb.len),
            .is_compressed = false,
        } };
        try h.write(&w);
        try out.appendSlice(a, w.bytes());
        try out.appendSlice(a, rb);
        try out.appendSlice(a, db);
        try out.appendSlice(a, raw_vals);
    } else {
        const len: i32 = @intCast(8 + rb.len + db.len + raw_vals.len);
        const h: schema.PageHeader = .{ .type = .DATA_PAGE, .uncompressed_page_size = len, .compressed_page_size = len, .crc = null, .dictionary_page_header = null, .data_page_header_v2 = null, .data_page_header = .{
            .num_values = @intCast(reps.len),
            .encoding = enc,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        } };
        try h.write(&w);
        try out.appendSlice(a, w.bytes());
        var lbuf: [4]u8 = undefined;
        std.mem.writeInt(u32, &lbuf, @intCast(rb.len), .little);
        try out.appendSlice(a, &lbuf);
        try out.appendSlice(a, rb);
        std.mem.writeInt(u32, &lbuf, @intCast(db.len), .little);
        try out.appendSlice(a, &lbuf);
        try out.appendSlice(a, db);
        try out.appendSlice(a, raw_vals);
    }
}

test "SliceReader: 3-level float lists cover page-crossing V1, V2, shapes, BSS, skip, levelsOnly, and corruption" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // V1 multi-page: NULL list, empty [], [1.0, null], [2.0, 3.0] split across page 1 (nullable) and page 2 (all-present).
    var chunk: std.ArrayList(u8) = .empty;
    const v1 = [_]f32{ 1.0, 2.0 };
    const v2 = [_]f32{ 3.0, 4.0, 5.0 };
    try appendListPage(a, &chunk, &.{ 0, 0, 0, 1, 0 }, &.{ 0, 1, 3, 2, 3 }, std.mem.sliceAsBytes(&v1), .PLAIN, null);
    try appendListPage(a, &chunk, &.{ 1, 0, 1 }, &.{ 3, 3, 3 }, std.mem.sliceAsBytes(&v2), .PLAIN, null);
    var meta = try testListMeta(a, .FLOAT, null, true, true, 5, @intCast(chunk.items.len), 8, null);
    var sr = (try SliceReader.init(a, t.allocator, &meta.row_groups.items[0], &meta, .{ .bytes = chunk.items, .byte_origin = 0 }, 0, .{})).?;
    defer sr.deinit();
    sr.borrow_page = true;
    const col = (try sr.next(a, 5)).string;
    try t.expectEqualSlices(u32, &.{ 0, 3, 3, 3, 3 }, col.def_levels.?);
    try t.expectEqualStrings("", col.values[1]);
    try t.expectEqual(@as(usize, 1), col.values[2].len & 1);
    const r3 = try float_list.parse(.f32, col.values[3]);
    try t.expectEqual(@as(usize, 2), r3.len);
    try t.expectEqual(@as(f64, 2.0), float_list.readAt(.f32, r3.values, 0));
    try t.expectEqual(@as(f64, 3.0), float_list.readAt(.f32, r3.values, 1));
    const r4 = try float_list.parse(.f32, col.values[4]);
    try t.expectEqual(@as(f64, 4.0), float_list.readAt(.f32, r4.values, 0));
    try t.expectEqual(@as(f64, 5.0), float_list.readAt(.f32, r4.values, 1));

    // levelsOnly and skip + nextKept.
    var lv = (try SliceReader.init(a, t.allocator, &meta.row_groups.items[0], &meta, .{ .bytes = chunk.items, .byte_origin = 0 }, 0, .{})).?;
    defer lv.deinit();
    lv.levelsOnly();
    const lc = (try lv.next(a, 5)).string;
    try t.expectEqualSlices(u32, &.{ 0, 3, 3, 3, 3 }, lc.def_levels.?);
    try t.expectEqual(@as(usize, 5), lc.levels_only_rows);

    var sk = (try SliceReader.init(a, t.allocator, &meta.row_groups.items[0], &meta, .{ .bytes = chunk.items, .byte_origin = 0 }, 0, .{})).?;
    defer sk.deinit();
    try sk.skip(a, 3);
    const keep_mask = [_]u64{0b10};
    const kept = (try sk.nextKept(a, 2, &keep_mask)).string;
    try t.expectEqualStrings("", kept.values[0]);
    try t.expectEqual(@as(f64, 4.0), float_list.readAt(.f32, (try float_list.parse(.f32, kept.values[1])).values, 0));

    // FLOAT16 BYTE_STREAM_SPLIT on REQUIRED/REQUIRED.
    var bss_chunk: std.ArrayList(u8) = .empty;
    const hvals = [_]f16{ 1.5, -2.0 };
    const hraw = std.mem.sliceAsBytes(&hvals);
    const hplanes = [_]u8{ hraw[0], hraw[2], hraw[1], hraw[3] };
    try appendListPage(a, &bss_chunk, &.{ 0, 1 }, &.{ 1, 1 }, &hplanes, .BYTE_STREAM_SPLIT, 1);
    var bss_meta = try testListMeta(a, .FIXED_LEN_BYTE_ARRAY, 2, false, false, 1, @intCast(bss_chunk.items.len), 2, null);
    var bsr = (try SliceReader.init(a, t.allocator, &bss_meta.row_groups.items[0], &bss_meta, .{ .bytes = bss_chunk.items, .byte_origin = 0 }, 0, .{})).?;
    defer bsr.deinit();
    bsr.borrow_page = true;
    const bc = (try bsr.next(a, 1)).string;
    try t.expectEqual(@as(f64, -2.0), float_list.readAt(.f16, (try float_list.parse(.f16, bc.values[0])).values, 1));

    // Damaged V2 rep=1 at start and rep=1 on NULL list must fail cleanly.
    var bad_v2: std.ArrayList(u8) = .empty;
    try appendListPage(a, &bad_v2, &.{1}, &.{1}, hraw[0..2], .PLAIN, 1);
    var bad_v2_meta = try testListMeta(a, .FIXED_LEN_BYTE_ARRAY, 2, false, false, 1, @intCast(bad_v2.items.len), 1, null);
    var br1 = (try SliceReader.init(a, t.allocator, &bad_v2_meta.row_groups.items[0], &bad_v2_meta, .{ .bytes = bad_v2.items, .byte_origin = 0 }, 0, .{})).?;
    defer br1.deinit();
    try t.expectError(error.UnexpectedPage, br1.next(a, 1));

    var bad_null: std.ArrayList(u8) = .empty;
    const one_f = [_]f32{1.0};
    try appendListPage(a, &bad_null, &.{ 0, 1 }, &.{ 0, 3 }, std.mem.sliceAsBytes(&one_f), .PLAIN, null);
    var bad_null_meta = try testListMeta(a, .FLOAT, null, true, true, 1, @intCast(bad_null.items.len), 2, null);
    var br2 = (try SliceReader.init(a, t.allocator, &bad_null_meta.row_groups.items[0], &bad_null_meta, .{ .bytes = bad_null.items, .byte_origin = 0 }, 0, .{})).?;
    defer br2.deinit();
    try t.expectError(error.UnexpectedPage, br2.next(a, 1));
}

test "SliceReader: V2 float lists continue across pages and still reject lying num_rows" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Two V2 pages where row 1 starts on page 0 and finishes on page 1 (v2.num_rows == count(rep == 0)).
    var chunk: std.ArrayList(u8) = .empty;
    const p0v = [_]f32{ 2.0, 3.0 };
    const p1v = [_]f32{ 4.0, 5.0, 6.0 };
    try appendListPage(a, &chunk, &.{ 0, 0, 1 }, &.{ 0, 3, 3 }, std.mem.sliceAsBytes(&p0v), .PLAIN, 2);
    try appendListPage(a, &chunk, &.{ 1, 0, 1 }, &.{ 3, 3, 3 }, std.mem.sliceAsBytes(&p1v), .PLAIN, 1);
    var meta = try testListMeta(a, .FLOAT, null, true, true, 3, @intCast(chunk.items.len), 6, null);
    const src: RGSrc = .{ .bytes = chunk.items, .byte_origin = 0 };

    // Full next with borrow_page = true.
    var sr = (try SliceReader.init(a, t.allocator, &meta.row_groups.items[0], &meta, src, 0, .{})).?;
    defer sr.deinit();
    sr.borrow_page = true;
    const col = (try sr.next(a, 3)).string;
    try t.expectEqualSlices(u32, &.{ 0, 3, 3 }, col.def_levels.?);
    const r1 = try float_list.parse(.f32, col.values[1]);
    const r2 = try float_list.parse(.f32, col.values[2]);
    try t.expectEqual(@as(usize, 3), r1.len);
    try t.expectEqual(@as(f64, 2.0), float_list.readAt(.f32, r1.values, 0));
    try t.expectEqual(@as(f64, 3.0), float_list.readAt(.f32, r1.values, 1));
    try t.expectEqual(@as(f64, 4.0), float_list.readAt(.f32, r1.values, 2));
    try t.expectEqual(@as(usize, 2), r2.len);
    try t.expectEqual(@as(f64, 5.0), float_list.readAt(.f32, r2.values, 0));
    try t.expectEqual(@as(f64, 6.0), float_list.readAt(.f32, r2.values, 1));

    // Stopping right on the crossing row (next(1) + next(1)) returns the complete row, never truncated.
    var step = (try SliceReader.init(a, t.allocator, &meta.row_groups.items[0], &meta, src, 0, .{})).?;
    defer step.deinit();
    step.borrow_page = true;
    const s0 = (try step.next(a, 1)).string;
    try t.expectEqual(@as(u32, 0), s0.def_levels.?[0]);
    const s1 = (try step.next(a, 1)).string;
    const sr1 = try float_list.parse(.f32, s1.values[0]);
    try t.expectEqual(@as(usize, 3), sr1.len);
    try t.expectEqual(@as(f64, 4.0), float_list.readAt(.f32, sr1.values, 2));

    // skip(2) + next(1) and levelsOnly.
    var sk = (try SliceReader.init(a, t.allocator, &meta.row_groups.items[0], &meta, src, 0, .{})).?;
    defer sk.deinit();
    try sk.skip(a, 2);
    const sk2 = (try sk.next(a, 1)).string;
    try t.expectEqual(@as(f64, 5.0), float_list.readAt(.f32, (try float_list.parse(.f32, sk2.values[0])).values, 0));

    var lv = (try SliceReader.init(a, t.allocator, &meta.row_groups.items[0], &meta, src, 0, .{})).?;
    defer lv.deinit();
    lv.levelsOnly();
    const lc = (try lv.next(a, 3)).string;
    try t.expectEqualSlices(u32, &.{ 0, 3, 3 }, lc.def_levels.?);
    try t.expectEqual(@as(usize, 3), lc.levels_only_rows);

    // Three-page list whose middle V2 page has num_rows == 0 and all rep == 1.
    var c3: std.ArrayList(u8) = .empty;
    const a1 = [_]f32{1.0};
    const a2 = [_]f32{ 2.0, 3.0 };
    const a3 = [_]f32{4.0};
    try appendListPage(a, &c3, &.{0}, &.{3}, std.mem.sliceAsBytes(&a1), .PLAIN, 1);
    try appendListPage(a, &c3, &.{ 1, 1 }, &.{ 3, 3 }, std.mem.sliceAsBytes(&a2), .PLAIN, 0);
    try appendListPage(a, &c3, &.{1}, &.{3}, std.mem.sliceAsBytes(&a3), .PLAIN, 0);
    var m3 = try testListMeta(a, .FLOAT, null, true, true, 1, @intCast(c3.items.len), 4, null);
    const s3: RGSrc = .{ .bytes = c3.items, .byte_origin = 0 };
    var r3 = (try SliceReader.init(a, t.allocator, &m3.row_groups.items[0], &m3, s3, 0, .{})).?;
    defer r3.deinit();
    const v3 = try float_list.parse(.f32, (try r3.next(a, 1)).string.values[0]);
    try t.expectEqual(@as(usize, 4), v3.len);
    for (0..4) |k| try t.expectEqual(@as(f64, @floatFromInt(k + 1)), float_list.readAt(.f32, v3.values, k));

    // Lying v2_rows too small (caught on row start even without loading next page).
    var small: std.ArrayList(u8) = .empty;
    try appendListPage(a, &small, &.{ 0, 0 }, &.{ 3, 3 }, std.mem.sliceAsBytes(&[_]f32{ 1.0, 2.0 }), .PLAIN, 1);
    var sm_meta = try testListMeta(a, .FLOAT, null, true, true, 2, @intCast(small.items.len), 2, null);
    const sm_src: RGSrc = .{ .bytes = small.items, .byte_origin = 0 };
    var sm_r = (try SliceReader.init(a, t.allocator, &sm_meta.row_groups.items[0], &sm_meta, sm_src, 0, .{})).?;
    defer sm_r.deinit();
    try t.expectError(error.UnexpectedPage, sm_r.next(a, 2));

    // Lying v2_rows too large (caught when draining the page).
    var big: std.ArrayList(u8) = .empty;
    try appendListPage(a, &big, &.{0}, &.{3}, std.mem.sliceAsBytes(&[_]f32{1.0}), .PLAIN, 2);
    var bg_meta = try testListMeta(a, .FLOAT, null, true, true, 1, @intCast(big.items.len), 1, null);
    const bg_src: RGSrc = .{ .bytes = big.items, .byte_origin = 0 };
    var bg_r = (try SliceReader.init(a, t.allocator, &bg_meta.row_groups.items[0], &bg_meta, bg_src, 0, .{})).?;
    defer bg_r.deinit();
    try t.expectError(error.UnexpectedPage, bg_r.next(a, 1));

    // NULL list at end of V2 page 0 followed by rep == 1 continuation on V2 page 1.
    var bad_cont: std.ArrayList(u8) = .empty;
    try appendListPage(a, &bad_cont, &.{0}, &.{0}, &.{}, .PLAIN, 1);
    try appendListPage(a, &bad_cont, &.{1}, &.{3}, std.mem.sliceAsBytes(&[_]f32{1.0}), .PLAIN, 0);
    var bc_meta = try testListMeta(a, .FLOAT, null, true, true, 1, @intCast(bad_cont.items.len), 2, null);
    const bc_src: RGSrc = .{ .bytes = bad_cont.items, .byte_origin = 0 };
    var bc_r = (try SliceReader.init(a, t.allocator, &bc_meta.row_groups.items[0], &bc_meta, bc_src, 0, .{})).?;
    defer bc_r.deinit();
    try t.expectError(error.UnexpectedPage, bc_r.next(a, 1));
}

test "SliceReader: FINITE_VECTOR(3) accepts finite rows and NULLs and rejects length or non-finite values" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Valid optional FINITE_VECTOR(3): NULL, [1.0, -2.5, 0.0]
    var ok_chunk: std.ArrayList(u8) = .empty;
    const ok_vals = [_]f32{ 1.0, -2.5, 0.0 };
    try appendListPage(a, &ok_chunk, &.{ 0, 0, 1, 1 }, &.{ 0, 2, 2, 2 }, std.mem.sliceAsBytes(&ok_vals), .PLAIN, null);
    var ok_meta = try testListMeta(a, .FLOAT, null, true, false, 2, @intCast(ok_chunk.items.len), 4, null);
    ok_meta.schema.items[1].logical_type = .{ .FINITE_VECTOR = .{ .num_elements = 3 } };
    var sr = (try SliceReader.init(a, t.allocator, &ok_meta.row_groups.items[0], &ok_meta, .{ .bytes = ok_chunk.items, .byte_origin = 0 }, 0, .{})).?;
    defer sr.deinit();
    const col = (try sr.next(a, 2)).string;
    try t.expectEqualSlices(u32, &.{ 0, 2 }, col.def_levels.?);
    try t.expectEqual(@as(usize, 3), (try float_list.parse(.f32, col.values[1])).len);

    // Reject short, long, empty, NaN, +Inf, -Inf.
    const bad_cases = [_]struct { reps: []const u32, defs: []const u32, vals: []const f32 }{
        .{ .reps = &.{ 0, 1 }, .defs = &.{ 2, 2 }, .vals = &.{ 1.0, 2.0 } },
        .{ .reps = &.{ 0, 1, 1, 1 }, .defs = &.{ 2, 2, 2, 2 }, .vals = &.{ 1.0, 2.0, 3.0, 4.0 } },
        .{ .reps = &.{0}, .defs = &.{1}, .vals = &.{} },
        .{ .reps = &.{ 0, 1, 1 }, .defs = &.{ 2, 2, 2 }, .vals = &.{ 1.0, std.math.nan(f32), 3.0 } },
        .{ .reps = &.{ 0, 1, 1 }, .defs = &.{ 2, 2, 2 }, .vals = &.{ 1.0, std.math.inf(f32), 3.0 } },
        .{ .reps = &.{ 0, 1, 1 }, .defs = &.{ 2, 2, 2 }, .vals = &.{ 1.0, -std.math.inf(f32), 3.0 } },
    };
    for (bad_cases) |bc| {
        var chunk: std.ArrayList(u8) = .empty;
        try appendListPage(a, &chunk, bc.reps, bc.defs, std.mem.sliceAsBytes(bc.vals), .PLAIN, null);
        var meta = try testListMeta(a, .FLOAT, null, true, false, 1, @intCast(chunk.items.len), @intCast(bc.reps.len), null);
        meta.schema.items[1].logical_type = .{ .FINITE_VECTOR = .{ .num_elements = 3 } };
        var br = (try SliceReader.init(a, t.allocator, &meta.row_groups.items[0], &meta, .{ .bytes = chunk.items, .byte_origin = 0 }, 0, .{})).?;
        defer br.deinit();
        try t.expectError(error.InvalidBinaryValue, br.next(a, 1));
    }
}

test "SliceReader: dictionary-encoded numeric lists gather FLOAT16, FLOAT, and DOUBLE across pages" {
    const t = std.testing;
    const thrift = @import("../thrift.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const cases = [_]struct {
        pt: schema.Type,
        tlen: ?i32,
        enc: schema.Encoding,
        dict: []const u8,
        want: []const f64,
    }{
        .{
            .pt = .FIXED_LEN_BYTE_ARRAY,
            .tlen = 2,
            .enc = .RLE_DICTIONARY,
            .dict = std.mem.sliceAsBytes(&[_]f16{ 1.5, -2.0, 0.25 }),
            .want = &.{ 1.5, -2.0, 0.25 },
        },
        .{
            .pt = .FLOAT,
            .tlen = null,
            .enc = .PLAIN_DICTIONARY,
            .dict = std.mem.sliceAsBytes(&[_]f32{ 1.5, -2.0, 0.25 }),
            .want = &.{ 1.5, -2.0, 0.25 },
        },
        .{
            .pt = .DOUBLE,
            .tlen = null,
            .enc = .RLE_DICTIONARY,
            .dict = std.mem.sliceAsBytes(&[_]f64{ 1.5, -2.0, 0.25 }),
            .want = &.{ 1.5, -2.0, 0.25 },
        },
    };
    const elem_of = [_]float_list.Float{ .f16, .f32, .f64 };
    for (cases, elem_of) |c, fl| {
        var chunk: std.ArrayList(u8) = .empty;
        var w = thrift.Writer.init(a);
        const dh: schema.PageHeader = .{
            .type = .DICTIONARY_PAGE,
            .uncompressed_page_size = @intCast(c.dict.len),
            .compressed_page_size = @intCast(c.dict.len),
            .crc = null,
            .data_page_header = null,
            .dictionary_page_header = .{ .num_values = 3, .encoding = .PLAIN, .is_sorted = null },
            .data_page_header_v2 = null,
        };
        try dh.write(&w);
        try chunk.appendSlice(a, w.bytes());
        try chunk.appendSlice(a, c.dict);
        // Page 1: NULL list, [dict[1], dict[1]], first element of next row (dict[2]) split across page boundary.
        const p1 = [_]u8{ 2, 0x04, 0x01, 0x02, 0x02 }; // RLE(2x idx 1) + RLE(1x idx 2)
        try appendListPage(a, &chunk, &.{ 0, 0, 1, 0 }, &.{ 0, 3, 3, 3 }, &p1, c.enc, null);
        // Page 2: continuation (dict[0]), NULL element, then dict[2].
        const p2 = [_]u8{ 2, 0x03, 0b00_00_10_00, 0x00 }; // bit-packed: 0,2,0,0... (2 consumed)
        try appendListPage(a, &chunk, &.{ 1, 1, 1 }, &.{ 3, 2, 3 }, &p2, c.enc, null);
        var meta = try testListMeta(a, c.pt, c.tlen, true, true, 3, @intCast(chunk.items.len), 7, 0);
        const src: RGSrc = .{ .bytes = chunk.items, .byte_origin = 0 };
        var sr = (try SliceReader.init(a, t.allocator, &meta.row_groups.items[0], &meta, src, 0, .{})).?;
        defer sr.deinit();
        const col = (try sr.next(a, 3)).string;
        try t.expectEqualSlices(u32, &.{ 0, 3, 3 }, col.def_levels.?);
        const v1 = try float_list.parse(fl, col.values[1]);
        try t.expectEqual(@as(usize, 2), v1.len);
        try t.expectEqual(c.want[1], float_list.readAt(fl, v1.values, 0));
        try t.expectEqual(c.want[1], float_list.readAt(fl, v1.values, 1));
        const v2 = try float_list.parse(fl, col.values[2]);
        try t.expectEqual(@as(usize, 4), v2.len);
        try t.expectEqual(c.want[2], float_list.readAt(fl, v2.values, 0));
        try t.expectEqual(c.want[0], float_list.readAt(fl, v2.values, 1));
        try t.expect(!v2.isValid(2));
        try t.expectEqual(c.want[2], float_list.readAt(fl, v2.values, 3));

        // Bad dictionary index (3 >= 3) must error cleanly.
        var bad_chunk: std.ArrayList(u8) = .empty;
        try bad_chunk.appendSlice(a, w.bytes());
        try bad_chunk.appendSlice(a, c.dict);
        try appendListPage(a, &bad_chunk, &.{0}, &.{3}, &.{ 2, 0x02, 0x03 }, c.enc, null);
        var bad_meta = try testListMeta(a, c.pt, c.tlen, true, true, 1, @intCast(bad_chunk.items.len), 1, 0);
        const bsrc: RGSrc = .{ .bytes = bad_chunk.items, .byte_origin = 0 };
        var br = (try SliceReader.init(a, t.allocator, &bad_meta.row_groups.items[0], &bad_meta, bsrc, 0, .{})).?;
        defer br.deinit();
        try t.expectError(error.UnexpectedPage, br.next(a, 1));
    }
}

test "SliceReader: float list feed copies borrowed V1 page rows before next page invalidates buffer" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const FakeFeed = struct {
        gpa: std.mem.Allocator,
        pages: []const []const u8,
        chunk: []const u8,
        held: ?[]u8 = null,

        fn deinit(f: *@This()) void {
            if (f.held) |b| f.gpa.free(b);
            f.held = null;
        }

        fn get(ctx: *anyopaque, off: usize) error{ PageNotFetched, OutOfMemory }![]const u8 {
            const f: *@This() = @ptrCast(@alignCast(ctx));
            if (f.held) |b| {
                @memset(b, 0xAA);
                f.gpa.free(b);
                f.held = null;
            }
            if (off >= f.chunk.len) return error.PageNotFetched;
            var end = f.chunk.len;
            var at: usize = 0;
            for (f.pages) |p| {
                if (off == at) {
                    end = at + p.len;
                    break;
                }
                at += p.len;
            }
            const copy = try f.gpa.dupe(u8, f.chunk[off..end]);
            f.held = copy;
            return copy;
        }
    };

    // Case 1: whole rows in page 1, followed by page 2 (all 6 rows read in one slice).
    var p1: std.ArrayList(u8) = .empty;
    var p2: std.ArrayList(u8) = .empty;
    const vals1 = [_]f32{ 1, 2, 3, 4, 5, 6, 7, 8 };
    const vals2 = [_]f32{ 9, 10, 11, 12 };
    try appendListPage(
        a,
        &p1,
        &.{ 0, 1, 0, 1, 0, 1, 0, 1 },
        &.{ 3, 3, 3, 3, 3, 3, 3, 3 },
        std.mem.sliceAsBytes(&vals1),
        .PLAIN,
        null,
    );
    try appendListPage(a, &p2, &.{ 0, 1, 0, 1 }, &.{ 3, 3, 3, 3 }, std.mem.sliceAsBytes(&vals2), .PLAIN, null);
    const chunk1 = try std.mem.concat(a, u8, &.{ p1.items, p2.items });
    var feed1: FakeFeed = .{ .gpa = t.allocator, .pages = &.{ p1.items, p2.items }, .chunk = chunk1 };
    defer feed1.deinit();
    var meta1 = try testListMeta(a, .FLOAT, null, true, true, 6, @intCast(chunk1.len), 12, null);
    var sr1 = (try SliceReader.init(a, t.allocator, &meta1.row_groups.items[0], &meta1, .{
        .bytes = &.{},
        .byte_origin = 0,
        .more = .{ .ctx = &feed1, .len = chunk1.len, .get = FakeFeed.get },
    }, 0, .{})).?;
    defer sr1.deinit();
    sr1.borrow_page = true;
    const c1 = (try sr1.next(a, 6)).string;
    for (0..6) |i| {
        const v = try float_list.parse(.f32, c1.values[i]);
        try t.expectEqual(@as(usize, 2), v.len);
        try t.expectEqual(@as(f64, @floatFromInt(i * 2 + 1)), float_list.readAt(.f32, v.values, 0));
        try t.expectEqual(@as(f64, @floatFromInt(i * 2 + 2)), float_list.readAt(.f32, v.values, 1));
    }

    // Case 2: row 3 splits across page 1 ([7]) and page 2 ([8]).
    var s1: std.ArrayList(u8) = .empty;
    var s2: std.ArrayList(u8) = .empty;
    const sv1 = [_]f32{ 1, 2, 3, 4, 5, 6, 7 };
    const sv2 = [_]f32{ 8, 9, 10, 11, 12 };
    try appendListPage(
        a,
        &s1,
        &.{ 0, 1, 0, 1, 0, 1, 0 },
        &.{ 3, 3, 3, 3, 3, 3, 3 },
        std.mem.sliceAsBytes(&sv1),
        .PLAIN,
        null,
    );
    try appendListPage(a, &s2, &.{ 1, 0, 1, 0, 1 }, &.{ 3, 3, 3, 3, 3 }, std.mem.sliceAsBytes(&sv2), .PLAIN, null);
    const chunk2 = try std.mem.concat(a, u8, &.{ s1.items, s2.items });
    var feed2: FakeFeed = .{ .gpa = t.allocator, .pages = &.{ s1.items, s2.items }, .chunk = chunk2 };
    defer feed2.deinit();
    var meta2 = try testListMeta(a, .FLOAT, null, true, true, 6, @intCast(chunk2.len), 12, null);
    var sr2 = (try SliceReader.init(a, t.allocator, &meta2.row_groups.items[0], &meta2, .{
        .bytes = &.{},
        .byte_origin = 0,
        .more = .{ .ctx = &feed2, .len = chunk2.len, .get = FakeFeed.get },
    }, 0, .{})).?;
    defer sr2.deinit();
    sr2.borrow_page = true;
    const c2 = (try sr2.next(a, 6)).string;
    for (0..6) |i| {
        const v = try float_list.parse(.f32, c2.values[i]);
        try t.expectEqual(@as(usize, 2), v.len);
        try t.expectEqual(@as(f64, @floatFromInt(i * 2 + 1)), float_list.readAt(.f32, v.values, 0));
        try t.expectEqual(@as(f64, @floatFromInt(i * 2 + 2)), float_list.readAt(.f32, v.values, 1));
    }
}
