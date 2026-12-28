//! CSV. All workers together look once at all of a file (`survey`): what types its columns have, and where its records
//! are. After that each part of it is read by itself (`Reading`). A record ends at a line break outside of quotes, and
//! how many quotes come before a place says whether it is inside, so a file can be cut anywhere.
const std = @import("std");
const C = @import("../contract.zig");
const scan = @import("../../core/csv/scan.zig");
const types = @import("../../core/csv/types.zig");
const spawn = @import("../../core/spawn.zig");
const fs = @import("host.zig").Fs;
const Coming = @import("readahead.zig");
const trues = @import("parquet.zig").trues;
const Span = @import("parquet.zig").Span;
const lanesKept = @import("cuts.zig").lanesKept;
const Failure = @import("../../core/csv/plan.zig").Failure;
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
        .string => std.unicode.utf8ValidateSlice(bytes),
        else => types.fits(t, bytes, true),
    };
}

/// The type that the values of a column have to be of in this file. Where files disagree on it, `schema` has another's.
fn typeIn(cfg: CsvConfig, schema: C.Schema, column: usize) types.Type {
    return typeOf(if (column < cfg.types.len) meaningOf(cfg.types[column]) else schema[column].meaning);
}

fn mayNotFit(cfg: CsvConfig, column: usize) bool {
    return column < cfg.may_not_fit.len and cfg.may_not_fit[column];
}

/// Whole records that one worker reads, one after the other.
pub const Part = struct { start: usize, end: usize, rows: usize };

/// Goes over records field by field.
pub const Records = struct {
    s: scan.Scanner,
    marks: scan.Marks = .{},
    quote: u8,
    /// Where the last record ends.
    end: usize,

    fn init(bytes: []const u8, start: usize, end: usize, dialect: scan.Dialect) Records {
        return .{ .s = .init(bytes, start, true, dialect), .quote = dialect.quote, .end = end };
    }

    /// Up to `most` records, and how many there were. `to` takes each field of a column that is read, with the number
    /// of its record among these. `unread` says of each column how many from it on are not read. Those are gone past:
    /// that their quotes pair up is known since the survey.
    fn take(r: *Records, a: A, unread: []const u32, to: *const Fill, most: usize) !usize {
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
            if (run == 0) if (field.has_quote) {
                const text = try r.decoded(field, &scratch, a);
                const own = text.bytes.ptr == scratch.items.ptr;
                // A long one isn't held twice: it stays where it is, and the next one gets other memory.
                const stays = own and text.bytes.len >= scan.long;
                if (stays) scratch = .empty;
                try to.take(rows, column, text, own and !stays);
            } else try to.plain(rows, column, field.start, field.end);
            column += 1;
            if (!field.last) continue;
            if (column != columns) return error.CsvFieldCount;
            column = 0;
            rows += 1;
        }
        return rows;
    }

    /// Tell `into` what fields the records have, up to `most` records, and return how many those are. Most fields add
    /// nothing to what it knows already, and those are gone past many at a time.
    fn learn(r: *Records, a: A, into: *Types, most: usize) !usize {
        const columns = into.seen.len;
        var scratch: std.ArrayList(u8) = .empty;
        defer scratch.deinit(a);
        var rows: usize = 0;
        var column: usize = 0;
        while (rows < most and (column > 0 or r.s.position() < r.end)) {
            if (column < columns and most == std.math.maxInt(usize)) {
                rows += r.s.skim(&r.marks, into.seen, &column, r.end);
                if (column == 0 and r.s.position() >= r.end) break;
            }
            const field = try nextField(&r.s) orelse return error.CsvMalformed;
            if (blank(field, column, columns)) continue;
            if (column == columns) return error.CsvFieldCount;
            if (field.has_quote and into.seen[column].at == .quotes)
                scan.checkField(r.s.bytes[field.start..field.end], r.quote) catch |err| return named(err)
            else
                try into.take(column, try r.decoded(field, &scratch, a));
            column += 1;
            if (!field.last) continue;
            if (column != columns) return error.CsvFieldCount;
            column = 0;
            rows += 1;
        }
        return rows;
    }

    inline fn decoded(r: *const Records, field: scan.Field, scratch: *std.ArrayList(u8), a: A) !scan.Text {
        const raw = r.s.bytes[field.start..field.end];
        return scan.fieldText(field, raw, r.quote, scratch, a) catch |err| return named(err);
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
    /// The file that the bytes are mapped from, to tell the kernel what is looked at next.
    file: ?fs.Mapped = null,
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
    const most = @max(1, @min(look_.workers, count));
    var shared: Surveyor.Shared = .{
        .bytes = bytes,
        .look = look_,
        .size = size,
        .brief = brief,
        .quotes = try own.alloc(std.atomic.Value(u8), count),
        .parts = try own.alloc(Part, count),
        .failures = try own.alloc(?anyerror, count),
        .coming = if (look_.file == null) .{} else try .init(own, count, most),
    };
    for (shared.quotes) |*one| one.* = .init(Surveyor.unknown);
    @memset(shared.failures, null);
    const workers = try own.alloc(Surveyor, most);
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
        whole.* = plainest(whole.join(first.*));
        first.* = plainest(first.*);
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

/// Whatever was seen before a column turned out to be text says nothing any more, and depends on who saw it.
fn plainest(t: types.Type) types.Type {
    return switch (t.kind) {
        .string, .binary => .{ .kind = t.kind },
        else => t,
    };
}

/// `cfg` with the parts of a file that nobody has described.
pub fn framed(a: A, brief: A, bytes: []const u8, columns: usize, cfg: CsvConfig) !CsvConfig {
    var out = cfg;
    var from = try scan.bomLen(bytes);
    var arena: std.heap.ArenaAllocator = .init(brief);
    defer arena.deinit();
    const nothing = try arena.allocator().alloc(bool, columns);
    @memset(nothing, false);
    var look_: Look = .{
        .dialect = cfg.dialect,
        .nulls = cfg.nulls,
        .from = from,
        .columns = columns,
        .asked = nothing,
    };
    if (cfg.header) {
        var into: Types = try .init(arena.allocator(), look_, nothing);
        into.begin(true);
        var records: Records = .init(bytes, from, bytes.len, cfg.dialect);
        if (try records.learn(brief, &into, 1) == 0) return error.MissingHeader;
        from = records.s.position();
        look_.from = from;
    }
    const found = try survey(a, brief, bytes, look_);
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
        coming: Coming,
        next: std.atomic.Value(usize) = .init(0),

        /// Part `i` is looked at now. If the disk has to bring it, the kernel should know of the next ones too.
        fn tell(s: *Shared, i: usize) void {
            const file = s.look.file orelse return;
            if (!s.coming.pays(file, s.size)) return;
            const again = s.coming.begin(i);
            if (!s.coming.now(i, file, &.{s.spanOf(i)}, .deciding, again) and !again) return;
            const ahead = s.coming.look() orelse return;
            defer ahead.done();
            while (ahead.segment()) |next| if (!ahead.tell(file, &.{s.spanOf(next)})) return;
        }
        fn spanOf(s: *const Shared, i: usize) Span {
            return .{ .start = s.bound(i), .len = s.bound(i + 1) - s.bound(i) };
        }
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
        /// How many records begin from `start` to `end`. The last one ends at `stop`.
        fn learn(s: *const Shared, into: *Types, start: usize, end: usize, stop: *usize) !usize {
            // Where all bytes are UTF-8 every field is. No character is cut in two for that.
            var whole = end;
            while (whole > start and whole < s.bytes.len and s.bytes[whole] & 0xc0 == 0x80) whole -= 1;
            var utf8 = std.unicode.utf8ValidateSlice(s.bytes[start..whole]);
            while (true) {
                into.begin(utf8);
                var records: Records = .init(s.bytes, start, end, s.look.dialect);
                const rows = try records.learn(s.brief, into, std.math.maxInt(usize));
                stop.* = records.s.position();
                // How far the last record goes is only known now. What `into` has learned stays right.
                if (!utf8 or std.unicode.utf8ValidateSlice(s.bytes[whole..@max(whole, stop.*)])) return rows;
                utf8 = false;
            }
        }
    };

    fn run(w: *Surveyor) void {
        const s = w.shared;
        var inside: u1 = 0;
        var at: usize = 0;
        // Whoever has read a part to its end knows where the next one begins.
        var follows: usize = 0;
        var start = s.look.from;
        while (true) {
            const i = s.next.fetchAdd(1, .monotonic);
            if (i >= s.parts.len) return;
            s.tell(i);
            if (i != follows) {
                while (at < i) : (at += 1) inside ^= s.odd(at);
                start = s.after(s.bound(i), inside);
            }
            // A record that begins right at the next bound is the last one of this part, see `after`.
            const end = @min(s.bound(i + 1) + 1, s.bytes.len);
            s.parts[i] = .{ .start = start, .end = start, .rows = 0 };
            follows = i + 1;
            if (start >= end) continue;
            const into = if (s.bound(i) < s.look.early) &w.early else &w.all;
            s.parts[i].rows = s.learn(into, start, end, &s.parts[i].end) catch |err| {
                s.failures[i] = err;
                follows = s.parts.len;
                continue;
            };
            start = s.parts[i].end;
        }
    }
};

/// The types of a file's columns, as far as a worker has seen them.
const Types = struct {
    types: []types.Type,
    asked: ?[]const bool,
    /// By column: which fields still have to be looked at.
    seen: []scan.Seen,
    nulls: []const []const u8,
    /// Whether a field that is no more than looked past is certain to be UTF-8.
    utf8: bool = true,

    fn init(a: A, look_: Look, asked: ?[]const bool) !Types {
        const own: Types = .{
            // No two workers write to the same line of the cache.
            .types = try a.alignedAlloc(types.Type, .fromByteUnits(std.atomic.cache_line), look_.columns),
            .asked = asked,
            .seen = try a.alignedAlloc(scan.Seen, .fromByteUnits(std.atomic.cache_line), look_.columns),
            .nulls = look_.nulls,
        };
        @memset(own.types, .{});
        return own;
    }

    fn begin(own: *Types, utf8: bool) void {
        own.utf8 = utf8;
        for (0..own.types.len) |column| own.settle(column);
    }

    fn settle(own: *Types, column: usize) void {
        const its = own.types[column];
        const asked = if (own.asked) |asked| asked[column] else true;
        own.seen[column] = if (!asked) .{ .at = .quotes } else switch (its.kind) {
            .binary => .{ .at = .quotes },
            // A text stays one, whatever else comes, unless a value isn't even UTF-8.
            .string => .{ .at = if (own.utf8) .quotes else .all },
            // Only up to 18 digits are certain to fit.
            .int64 => .{ .at = .numbers, .plain = @min(its.int_digits, its.sig, 18) },
            .decimal => .{
                .at = .numbers,
                .plain = @min(its.int_digits, its.sig),
                .whole = its.int_digits,
                .part = its.scale,
                .digits = its.sig,
            },
            .date => .{ .at = .days },
            .timestamp => .{ .at = if (its.tz) .all else .times },
            else => .{ .at = .all },
        };
    }

    inline fn take(own: *Types, column: usize, text: scan.Text) !void {
        if (own.seen[column].at == .quotes or isNullValue(text.quoted, text.bytes, own.nulls)) return;
        const its = &own.types[column];
        const utf8 = own.utf8 or std.unicode.utf8ValidateSlice(text.bytes);
        const one = types.classifyAs(its.kind, text.bytes, utf8);
        if (its.holds(one)) return;
        its.* = its.join(one);
        own.settle(column);
    }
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
            // Nobody counts a CSV file's rows before they are read. After this no slot asks for a position.
            const id = (slot.physical() orelse return error.UnsupportedColumn).id;
            if (id.index() >= schema.len) return error.BadColumn;
            reads[id.index()] = true;
            lead.* = for (plan.columns, 0..) |other, i| {
                if (other.reads(id) and other.column.wants != .presence) break i;
            } else for (plan.columns, 0..) |other, i| {
                if (other.reads(id)) break i;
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
        if (try from.take(a, r.unread, &fill, n) != n) return error.CsvFieldCount;
        for (r.plan.columns, r.leads, columns, 0..) |slot, lead, *column, i| {
            if (lead != i) column.data = if (slot.column.wants == .presence) .{ .boolean = trues(n) } else columns[lead].data;
            const into = fill.into[slot.column.id.index()];
            column.valid = if (into.nulls) into.valid else &.{};
        }
        const keep = try lanesKept(a, r.plan, columns, n, cuts, null, null);
        return .{ .tile = .{ .columns = columns, .len = n, .first = first, .keep = keep } };
    }

    /// The column in which `offer` found a value that isn't of its type, in this part.
    pub fn unfitColumn(r: *const Reading, a: A, part: Part) ?C.ColumnId {
        var first: ?Failure = null;
        var cfg = r.cfg;
        cfg.header = false;
        for (r.plan.columns) |slot| {
            const i = slot.column.id.index();
            const looks = slot.column.wants != .presence and r.schema[i].lane() != .bytes;
            if (!looks and !mayNotFit(cfg, i)) continue;
            const found = firstFailure(a, r.bytes[part.start..part.end], r.schema, cfg, slot.column.id) orelse continue;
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

    /// `valid` says that all have a value until one comes that has none. `check`: the type a value has to be of, if
    /// writing it down doesn't show whether it is.
    const Into = struct { valid: []u64, nulls: bool = false, to: To, check: ?types.Type = null };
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
        const i = slot.column.id.index();
        const valid = try f.a.alloc(u64, (n + 63) / 64);
        @memset(valid, std.math.maxInt(u64));
        if (n % 64 != 0) valid[n / 64] = (@as(u64, 1) << @intCast(n % 64)) - 1;
        const its = typeOf(f.reading.schema[i].meaning);
        const to: To, const data: @FieldType(C.Column, "data") = if (slot.column.wants == .presence)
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
        const cfg = f.reading.cfg;
        const shows = to != .presence and to != .text;
        f.into[i] = .{
            .valid = valid,
            .to = to,
            .check = if (!shows and mayNotFit(cfg, i)) typeIn(cfg, f.reading.schema, i) else null,
        };
        return .{ .valid = valid, .data = data };
    }

    /// A field without quotes, which is most of them. Numbers are the quicker for what stands before them.
    inline fn plain(f: *const Fill, row: usize, column: usize, start: usize, end: usize) !void {
        const bytes = f.reading.bytes;
        if (f.reading.cfg.nulls.len == 0 and start < end) switch (f.into[column].to) {
            .whole => |x| {
                x[row] = types.parseIntAt(bytes, start, end) orelse return f.unfit(column);
                return;
            },
            .narrow => |to| {
                const its = to.its;
                const x = types.parseDecimalAt(bytes, start, end, its.scale, its.int_digits);
                to.x[row] = @intCast(x orelse return f.unfit(column));
                return;
            },
            else => {},
        };
        return f.take(row, column, .{ .bytes = bytes[start..end], .quoted = false }, false);
    }

    /// `brief`: the text is gone when the next one comes.
    fn take(f: *const Fill, row: usize, column: usize, text: scan.Text, brief: bool) !void {
        const into = &f.into[column];
        const bytes = text.bytes;
        if (isNullValue(text.quoted, bytes, f.reading.cfg.nulls)) {
            into.nulls = true;
            into.valid[row / 64] &= ~(@as(u64, 1) << @intCast(row % 64));
            return switch (into.to) {
                .presence => {},
                .whole, .date => |x| x[row] = 0,
                .narrow, .instant => |to| to.x[row] = 0,
                .wide => |to| to.x[row] = 0,
                .boolean => |x| x[row] = false,
                .double => |x| x[row] = 0,
                .text => |x| x[row] = "",
            };
        }
        if (into.check) |its| if (!fits(its, bytes)) return f.unfit(column);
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
            const its = typeIn(cfg, schema, i);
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
