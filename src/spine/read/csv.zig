//! CSV. All workers together look once at all of a file (`survey`): what types its columns have, and where its records
//! are. After that each part of it is read by itself (`Reading`). A record ends at a line break outside of quotes, and
//! how many quotes come before a place says whether it is inside, so a file can be cut anywhere.
const std = @import("std");
const C = @import("../contract.zig");
const scan = @import("../../core/csv/scan.zig");
const types = @import("../../core/csv/types.zig");
const spawn = @import("../../core/spawn.zig");
const trues = @import("parquet.zig").trues;
const lanesKept = @import("cuts.zig").lanesKept;
const Failure = @import("../../engine/csv_write.zig").Failure;
const CsvConfig = @import("snapshot.zig").CsvConfig;
const A = std.mem.Allocator;

fn isNullValue(quoted: bool, bytes: []const u8, nulls: []const []const u8) bool {
    if (quoted) return false;
    if (bytes.len == 0) return true;
    for (nulls) |tok| if (std.mem.eql(u8, bytes, tok)) return true;
    return false;
}

/// The scanner's refusal under the name that a query reports.
fn named(err: anytype) (error{CsvMalformed} || @TypeOf(err)) {
    return if (err == error.MalformedCsv) error.CsvMalformed else err;
}

fn nextField(s: *scan.Scanner) !?scan.Field {
    return s.next() catch |err| return named(err);
}

/// A line with nothing on it, which is no record. In a file of one column it is one without a value.
fn blank(f: scan.Field, column: usize, columns: usize) bool {
    return f.last and column == 0 and f.start == f.end and columns > 1;
}

/// The type that a column has in the file, of what it means in a query.
pub fn typeOf(meaning: C.Meaning) types.Type {
    return switch (meaning) {
        .boolean => .{ .kind = .boolean },
        .int => .{ .kind = .int64 },
        .float => .{ .kind = .float64 },
        .decimal => |d| .{
            .kind = .decimal,
            .scale = @intCast(d.scale),
            .int_digits = d.precision - @as(u8, @intCast(d.scale)),
        },
        .date => .{ .kind = .date },
        .timestamp => |clock| .{ .kind = .timestamp, .nanos = clock.unit == .nanos, .tz = clock.utc },
        .binary => .{ .kind = .binary },
        else => .{ .kind = .string },
    };
}

pub fn meaningOf(t: types.Type) C.Meaning {
    return switch (t.kind) {
        .boolean => .boolean,
        .int64 => .int64,
        .float64 => .float64,
        .decimal => .{ .decimal = .{ .precision = @intCast(t.precision()), .scale = @intCast(t.scale) } },
        .date => .date,
        .timestamp => .{ .timestamp = .{ .unit = if (t.nanos) .nanos else .micros, .utc = t.tz } },
        .null_only, .string => .text,
        .binary => .bytes,
    };
}

fn fits(t: types.Type, bytes: []const u8) bool {
    return switch (t.kind) {
        .decimal => types.parseDecimal(bytes, t.scale, t.int_digits) != null,
        .string => true,
        else => types.fits(t, bytes, true),
    };
}

/// Whole records that one worker reads, one after the other.
pub const Part = struct { start: usize, end: usize, rows: usize };

/// Goes over records field by field.
pub const Records = struct {
    s: scan.Scanner,
    quote: u8,
    /// Where the last record ends.
    end: usize,

    fn init(bytes: []const u8, start: usize, end: usize, dialect: scan.Dialect) Records {
        return .{ .s = .init(bytes, start, true, dialect), .quote = dialect.quote, .end = end };
    }

    /// Up to `most` records, and how many there were. `to` takes each field of a column that is read, with the number
    /// of its record among these. `unread` says of each column how many from it on are not read. Of those only the
    /// quotes are looked at, since a record with quotes that don't pair up is refused whatever a query reads.
    fn take(r: *Records, a: A, unread: []const u32, to: anytype, most: usize) !usize {
        const columns = unread.len;
        var scratch: std.ArrayList(u8) = .empty;
        defer scratch.deinit(a);
        var rows: usize = 0;
        var column: usize = 0;
        while (rows < most and (column > 0 or r.s.position() < r.end)) {
            const run = if (column < columns) unread[column] else 0;
            if (run > 0) {
                const over = r.s.skipPlain(run, column + run == columns);
                column += over;
                if (over == run) {
                    if (column < columns) continue;
                    column = 0;
                    rows += 1;
                    continue;
                }
            }
            const field = try nextField(&r.s) orelse return error.CsvMalformed;
            if (blank(field, column, columns)) continue;
            if (column == columns) return error.CsvFieldCount;
            const raw = r.s.bytes[field.start..field.end];
            const text = scan.fieldText(field, raw, r.quote, &scratch, a) catch |err| return named(err);
            if (unread[column] == 0) try to.take(rows, column, text, text.bytes.ptr == scratch.items.ptr);
            column += 1;
            if (!field.last) continue;
            if (column != columns) return error.CsvFieldCount;
            column = 0;
            rows += 1;
        }
        return rows;
    }
};

/// How many columns from each one on are not read.
fn settleRuns(unread: []u32, reads: []const bool) void {
    var run: u32 = 0;
    var i = unread.len;
    while (i > 0) {
        i -= 1;
        run = if (reads[i]) 0 else run + 1;
        unread[i] = run;
    }
}

/// What a look at all of a file finds.
pub const Survey = struct {
    /// The least type of each column that holds all of its values. Of one that nobody asked for it may be only that of
    /// the values near the beginning.
    types: []const types.Type,
    /// The same of the values near the beginning alone.
    early: []const types.Type,
    /// In the order of the file, without empty ones.
    parts: []const Part,
    /// How the first record that can't be read is refused.
    broken: ?anyerror = null,
};

pub const Look = struct {
    dialect: scan.Dialect = .{},
    nulls: []const []const u8 = &.{},
    /// Where the first record is, and how many columns each has.
    from: usize,
    columns: usize,
    /// The columns whose type matters. All if null.
    asked: ?[]const bool = null,
    /// Before this place all columns are looked at.
    early: usize = 0,
    workers: usize = 1,
    /// About how much one worker takes at a time. Only tests say it.
    part: ?usize = null,
};

/// Look at all of `bytes`, with several workers if there is enough. What stays comes from `a`; all that is taken from
/// `brief` is given back.
pub fn survey(a: A, brief: A, bytes: []const u8, look_: Look) !Survey {
    // The size of a part goes by the file alone, so that nothing depends on the number of workers.
    const size = look_.part orelse @max(bytes.len / 4096, std.math.clamp(bytes.len / 64, 16 << 10, 256 << 10));
    const count = std.math.divCeil(usize, bytes.len - look_.from, size) catch unreachable;
    var arena: std.heap.ArenaAllocator = .init(brief);
    defer arena.deinit();
    const own = arena.allocator();
    var shared: Surveyor.Shared = .{
        .bytes = bytes,
        .look = look_,
        .size = size,
        .brief = brief,
        .quotes = try own.alloc(std.atomic.Value(u8), count),
        .parts = try own.alloc(Part, count),
        .failures = try own.alloc(?anyerror, count),
    };
    for (shared.quotes) |*one| one.* = .init(Surveyor.unknown);
    @memset(shared.failures, null);
    const workers = try own.alloc(Surveyor, @max(1, @min(look_.workers, count)));
    for (workers) |*w| w.* = .{
        .shared = &shared,
        .early = try .init(own, look_, null),
        .all = try .init(own, look_, look_.asked),
    };
    // Whoever starts takes the next part, so it doesn't matter how many do.
    if (workers.len == 1 or !spawn.runTree(Surveyor, workers, .{}, Surveyor.run)) workers[0].run();

    const early = try a.alloc(types.Type, look_.columns);
    const all = try a.alloc(types.Type, look_.columns);
    for (early, all, 0..) |*first, *whole, i| {
        first.* = .{};
        whole.* = .{};
        for (workers) |w| {
            first.* = first.join(w.early.types[i]);
            whole.* = whole.join(w.all.types[i]);
        }
        whole.* = whole.join(first.*);
    }
    var parts: std.ArrayList(Part) = .empty;
    try parts.ensureTotalCapacityPrecise(a, count);
    const broken: ?anyerror = for (shared.parts, shared.failures) |part, failure| {
        if (failure) |err| break err;
        if (part.rows > 0) parts.appendAssumeCapacity(part);
    } else null;
    if (broken) |err| if (err == error.OutOfMemory) return error.OutOfMemory;
    return .{ .types = all, .early = early, .parts = parts.items, .broken = broken };
}

/// `cfg` with the parts of a file that nobody has described.
pub fn framed(a: A, brief: A, bytes: []const u8, columns: usize, cfg: CsvConfig) !CsvConfig {
    var out = cfg;
    var from = try scan.bomLen(bytes);
    var arena: std.heap.ArenaAllocator = .init(brief);
    defer arena.deinit();
    const nothing = try arena.allocator().alloc(bool, columns);
    @memset(nothing, false);
    if (cfg.header) {
        const unread = try arena.allocator().alloc(u32, columns);
        settleRuns(unread, nothing);
        var records: Records = .init(bytes, from, bytes.len, cfg.dialect);
        const none: struct {
            fn take(_: @This(), _: usize, _: usize, _: scan.Text, _: bool) !void {}
        } = .{};
        if (try records.take(brief, unread, none, 1) == 0) return error.MissingHeader;
        from = records.s.position();
    }
    const found = try survey(a, brief, bytes, .{
        .dialect = cfg.dialect,
        .nulls = cfg.nulls,
        .from = from,
        .columns = columns,
        .asked = nothing,
    });
    out.parts = found.parts;
    out.broken = found.broken;
    return out;
}

/// One worker of a survey.
const Surveyor = struct {
    shared: *Shared,
    early: Types,
    all: Types,

    const unknown = 2;
    const Shared = struct {
        bytes: []const u8,
        look: Look,
        size: usize,
        brief: A,
        /// Whether the quotes in the bytes of each part are odd, once somebody has counted them.
        quotes: []std.atomic.Value(u8),
        parts: []Part,
        failures: []?anyerror,
        next: std.atomic.Value(usize) = .init(0),

        fn bound(s: *const Shared, i: usize) usize {
            return @min(s.bytes.len, s.look.from + i * s.size);
        }
        /// Counted by whoever needs it first. Two may do so at once, and nobody waits.
        fn odd(s: *Shared, i: usize) u1 {
            const known = s.quotes[i].load(.monotonic);
            if (known != unknown) return @intCast(known);
            const found = scan.chunkStats(s.bytes[s.bound(i)..s.bound(i + 1)], s.look.dialect.quote).quote_parity;
            s.quotes[i].store(found, .monotonic);
            return found;
        }
        /// The first record that begins behind `at`.
        fn after(s: *const Shared, at: usize, inside: u1) usize {
            return scan.recordStart(s.bytes, at, inside == 1, s.look.dialect.quote) orelse s.bytes.len;
        }
    };

    fn run(w: *Surveyor) void {
        const s = w.shared;
        var inside: u1 = 0;
        var at: usize = 0;
        while (true) {
            const i = s.next.fetchAdd(1, .monotonic);
            if (i >= s.parts.len) return;
            const own = s.odd(i);
            while (at < i) : (at += 1) inside ^= s.odd(at);
            const start = if (i == 0) s.look.from else s.after(s.bound(i), inside);
            const end = if (i + 1 == s.parts.len) s.bytes.len else s.after(s.bound(i + 1), inside ^ own);
            s.parts[i] = .{ .start = start, .end = end, .rows = 0 };
            if (start == end) continue;
            // Where all of it is UTF-8 every field is.
            const utf8 = std.unicode.utf8ValidateSlice(s.bytes[start..end]);
            const into = if (s.bound(i) < s.look.early) &w.early else &w.all;
            into.begin(utf8);
            var records: Records = .init(s.bytes, start, end, s.look.dialect);
            s.parts[i].rows = records.take(s.brief, into.unread, into, std.math.maxInt(usize)) catch |err| {
                s.failures[i] = err;
                continue;
            };
        }
    }

    /// The types of the columns, as far as a worker has seen them.
    const Types = struct {
        types: []types.Type,
        asked: ?[]const bool,
        /// Whose next value may still change something.
        reads: []bool,
        unread: []u32,
        nulls: []const []const u8,
        utf8: bool = true,

        fn init(a: A, look_: Look, asked: ?[]const bool) !Types {
            const own: Types = .{
                // No two workers write to the same line of the cache.
                .types = try a.alignedAlloc(types.Type, .fromByteUnits(std.atomic.cache_line), look_.columns),
                .asked = asked,
                .reads = try a.alloc(bool, look_.columns),
                .unread = try a.alloc(u32, look_.columns),
                .nulls = look_.nulls,
            };
            @memset(own.types, .{});
            return own;
        }
        fn begin(own: *Types, utf8: bool) void {
            own.utf8 = utf8;
            for (own.reads, own.types, 0..) |*reads, its, i| {
                reads.* = (if (own.asked) |asked| asked[i] else true) and !own.isSettled(its);
            }
            settleRuns(own.unread, own.reads);
        }
        /// A text stays one, whatever else comes, unless a value isn't even UTF-8.
        fn isSettled(own: *const Types, its: types.Type) bool {
            return its.kind == .binary or its.kind == .string and own.utf8;
        }
        inline fn take(own: *Types, _: usize, column: usize, text: scan.Text, _: bool) !void {
            if (isNullValue(text.quoted, text.bytes, own.nulls)) return;
            const its = &own.types[column];
            if (its.kind == .int64 and types.isPlainInt(text.bytes)) {
                if (text.bytes.len <= @min(its.int_digits, its.sig)) return;
                its.int_digits = @max(its.int_digits, @as(u8, @intCast(text.bytes.len)));
                its.sig = @max(its.sig, @as(u8, @intCast(text.bytes.len)));
                return;
            }
            const next = its.join(types.classify(text.bytes, own.utf8 or std.unicode.utf8ValidateSlice(text.bytes)));
            if (std.meta.eql(next, its.*)) return;
            its.* = next;
            if (own.isSettled(next)) {
                own.reads[column] = false;
                settleRuns(own.unread, own.reads);
            }
        }
    };
};

/// What a query reads of the records of a file, for all workers.
pub const Reading = struct {
    bytes: []const u8,
    schema: C.Schema,
    cfg: CsvConfig,
    plan: C.ReadPlan,
    /// By column of the file.
    unread: []const u32,
    /// Of each column of the plan the first one that is the same in the file, or a later one if only that wants values.
    leads: []const usize,

    /// The most rows in a tile. More of them would leave the cache before the next step comes to them.
    const most_rows = 4 << 10;

    pub fn init(a: A, bytes: []const u8, schema: C.Schema, cfg: CsvConfig, plan: C.ReadPlan) !Reading {
        const reads = try a.alloc(bool, schema.len);
        const unread = try a.alloc(u32, schema.len);
        const leads = try a.alloc(usize, plan.columns.len);
        @memset(reads, false);
        for (plan.columns, leads) |slot, *lead| {
            if (slot.column.index() >= schema.len) return error.BadColumn;
            reads[slot.column.index()] = true;
            lead.* = for (plan.columns, 0..) |other, i| {
                if (other.column == slot.column and other.wants != .presence) break i;
            } else for (plan.columns, 0..) |other, i| {
                if (other.column == slot.column) break i;
            } else unreachable;
        }
        settleRuns(unread, reads);
        return .{ .bytes = bytes, .schema = schema, .cfg = cfg, .plan = plan, .unread = unread, .leads = leads };
    }

    pub fn records(r: *const Reading, part: Part) Records {
        return .init(r.bytes, part.start, part.end, r.cfg.dialect);
    }

    /// The next rows of a part that has `left` more, from row `first` of it on. No tile has more than `most`.
    pub fn offer(
        r: *const Reading,
        a: A,
        from: *Records,
        first: usize,
        left: usize,
        most: usize,
        cuts: []const C.Cut,
    ) !C.Offer {
        // They are counted already.
        const n = @min(left, most, if (r.plan.columns.len == 0) most else most_rows);
        if (r.plan.columns.len == 0) return .{ .tile = .{ .columns = &.{}, .len = n, .first = first } };
        const fill: Fill = .{ .a = a, .reading = r, .into = try a.alloc(Fill.Into, r.schema.len) };
        const columns = try a.alloc(C.Column, r.plan.columns.len);
        for (r.plan.columns, r.leads, columns, 0..) |slot, lead, *column, i| {
            if (lead == i) column.* = try fill.begin(slot, n);
        }
        for (r.plan.columns, r.leads, columns, 0..) |slot, lead, *column, i| if (lead != i) {
            column.* = columns[lead];
            if (slot.wants == .presence) column.data = .{ .boolean = trues(n) };
        };
        if (try from.take(a, r.unread, &fill, n) != n) return error.CsvFieldCount;
        const keep = try lanesKept(a, r.plan, columns, n, cuts);
        return .{ .tile = .{ .columns = columns, .len = n, .first = first, .keep = keep } };
    }

    /// The column in which `offer` found a value that isn't of its type, in this part.
    pub fn unfitColumn(r: *const Reading, a: A, part: Part) ?C.ColumnId {
        var first: ?Failure = null;
        var cfg = r.cfg;
        cfg.header = false;
        for (r.plan.columns) |slot| {
            if (slot.wants == .presence) continue;
            const found = firstFailure(a, r.bytes[part.start..part.end], r.schema, cfg, slot.column) orelse continue;
            if (first == null or found.offset < first.?.offset) first = found;
        }
        return .of((first orelse return null).column orelse return null);
    }
};

/// The columns of a tile while its values come in.
const Fill = struct {
    a: A,
    reading: *const Reading,
    /// By column of the file. Those that aren't read have none.
    into: []Into,

    const Into = struct { valid: []u64, to: To };
    /// A lane without a value gets one too: a step may load it along with others, as long as it doesn't go by it.
    const To = union(enum) {
        presence,
        whole: []i64,
        narrow: Narrow,
        wide: struct { x: []i128, its: types.Type },
        date: []i64,
        instant: Narrow,
        boolean: []bool,
        double: []f64,
        text: []C.Text,

        const Narrow = struct { x: []i64, its: types.Type };
    };

    fn begin(f: *const Fill, slot: C.ReadSlot, n: usize) !C.Column {
        const i = slot.column.index();
        const valid = try f.a.alloc(u64, (n + 63) / 64);
        @memset(valid, 0);
        const its = typeOf(f.reading.schema[i].meaning);
        const to: To, const data: @FieldType(C.Column, "data") = if (slot.wants == .presence)
            .{ .presence, .{ .boolean = trues(n) } }
        else switch (f.reading.schema[i].lane()) {
            .int => int: {
                const x = try f.a.alloc(i64, n);
                break :int .{ switch (its.kind) {
                    .int64 => .{ .whole = x },
                    .decimal => .{ .narrow = .{ .x = x, .its = its } },
                    .date => .{ .date = x },
                    .timestamp => .{ .instant = .{ .x = x, .its = its } },
                    else => unreachable,
                }, .{ .int = x } };
            },
            .wide => wide: {
                const x = try f.a.alloc(i128, n);
                break :wide .{ .{ .wide = .{ .x = x, .its = its } }, .{ .wide = x } };
            },
            .double => double: {
                const x = try f.a.alloc(f64, n);
                break :double .{ .{ .double = x }, .{ .double = x } };
            },
            .boolean => boolean: {
                const x = try f.a.alloc(bool, n);
                break :boolean .{ .{ .boolean = x }, .{ .boolean = x } };
            },
            .bytes => text: {
                const x = try f.a.alloc(C.Text, n);
                break :text .{ .{ .text = x }, .{ .bytes = x } };
            },
        };
        f.into[i] = .{ .valid = valid, .to = to };
        return .{ .valid = valid, .data = data };
    }

    /// `brief`: the text is gone when the next one comes.
    inline fn take(f: *const Fill, row: usize, column: usize, text: scan.Text, brief: bool) !void {
        const into = &f.into[column];
        const bytes = text.bytes;
        if (isNullValue(text.quoted, bytes, f.reading.cfg.nulls)) return switch (into.to) {
            .presence => {},
            .whole, .date => |x| x[row] = 0,
            .narrow, .instant => |to| to.x[row] = 0,
            .wide => |to| to.x[row] = 0,
            .boolean => |x| x[row] = false,
            .double => |x| x[row] = 0,
            .text => |x| x[row] = "",
        };
        into.valid[row / 64] |= @as(u64, 1) << @intCast(row % 64);
        switch (into.to) {
            .presence => {},
            .whole => |x| x[row] = types.parseInt(bytes) orelse return f.unfit(column),
            .narrow => |to| to.x[row] = @intCast(decimal(to.its, bytes) orelse return f.unfit(column)),
            .wide => |to| to.x[row] = decimal(to.its, bytes) orelse return f.unfit(column),
            .date => |x| x[row] = types.parseDate(bytes) orelse return f.unfit(column),
            .instant => |to| to.x[row] = types.timestampValue(to.its, bytes) orelse return f.unfit(column),
            .boolean => |x| x[row] = types.parseBool(bytes) orelse return f.unfit(column),
            .double => |x| x[row] = types.parseFloat(bytes) orelse return f.unfit(column),
            .text => |x| x[row] = if (brief) try f.a.dupe(u8, bytes) else bytes,
        }
    }

    fn decimal(its: types.Type, bytes: []const u8) ?i128 {
        return types.parseDecimal(bytes, its.scale, its.int_digits);
    }

    /// A value isn't of its column's type.
    fn unfit(f: *const Fill, column: usize) error{ CsvPinnedType, CsvTypeChanged } {
        const pinned = f.reading.cfg.pinned;
        return if (column < pinned.len and pinned[column]) error.CsvPinnedType else error.CsvTypeChanged;
    }
};

/// What is wrong first in a file, for the message: a quote, how many fields a record has, or a value of `column` that
/// isn't of its type. Null if nothing is, or if there is no memory to find out.
pub fn firstFailure(a: A, bytes: []const u8, schema: C.Schema, cfg: CsvConfig, column: ?C.ColumnId) ?Failure {
    var failure = look(a, bytes, schema, cfg, column) orelse return null;
    failure.line = 1 + scan.countNewlines(bytes[0..@min(bytes.len, @as(usize, @intCast(failure.offset)))]);
    return failure;
}

fn look(a: A, bytes: []const u8, schema: C.Schema, cfg: CsvConfig, column: ?C.ColumnId) ?Failure {
    var s = scan.Scanner.init(bytes, scan.bomLen(bytes) catch return null, true, cfg.dialect);
    var scratch: std.ArrayList(u8) = .empty;
    defer scratch.deinit(a);
    var header = cfg.header;
    var record = s.position();
    var i: usize = 0;
    while (true) {
        const f = (s.next() catch return .{ .kind = .malformed, .malformed = s.failure.kind, .offset = s.failure.offset, .column = i }) orelse return null;
        if (blank(f, i, schema.len)) {
            record = s.position();
            continue;
        }
        const raw = bytes[f.start..f.end];
        const v = scan.decodeField(raw, cfg.dialect.quote, &scratch, a) catch |err| return switch (err) {
            error.MalformedCsv => .{ .kind = .malformed, .malformed = scan.fieldMalformation(raw, cfg.dialect.quote), .offset = f.start, .column = i },
            else => null,
        };
        if (!header and i < schema.len and column != null and column.?.index() == i and !isNullValue(v.quoted, v.bytes, cfg.nulls)) {
            const its = typeOf(schema[i].meaning);
            if (!fits(its, v.bytes)) {
                var failure: Failure = .{ .kind = .type_changed, .offset = f.start, .column = i, .type = its };
                failure.value_len = @min(failure.value.len, v.bytes.len);
                @memcpy(failure.value[0..failure.value_len], v.bytes[0..failure.value_len]);
                return failure;
            }
        }
        i += 1;
        if (!f.last) continue;
        // The column is the first one missing, or the first past the header's.
        if (i != schema.len) return .{ .kind = .field_count, .offset = record, .column = @min(i, schema.len), .expected_fields = schema.len, .got_fields = i };
        header = false;
        record = s.position();
        i = 0;
    }
}
