//! What a failed query was about, beyond its error tag. The parsers, the scan and the engine record it here instead
//! of printing, and each frontend reports it its own way: the CLI as the prose it prints, the Lambda as JSON fields.
//! A caller passes one per query (`?*Diag`, null to skip) and reads it only after an error; the first failure ends the
//! query, so it describes that one.

const std = @import("std");
const remote_url = @import("remote_url.zig");

pub const Diag = struct {
    /// The column or output name the error is about.
    column: Text = .{},
    /// The last name that `UnknownColumn` was returned for, as written.
    unknown: Text = .{},
    /// The input file the error is about. Borrowed from the query's input list, which the caller owns, or from
    /// `own_input`.
    input: ?[]const u8 = null,
    own_input: [1024]u8 = undefined,
    own_first: [1024]u8 = undefined,
    /// The lower-level error behind the one returned: why `input` could not be opened or read as Parquet.
    cause: ?anyerror = null,
    detail: Detail = .none,
    /// Binding errors can share tags with failures caused by decoded data.
    execution_started: bool = false,
    /// First mismatched vector lengths recorded on `ListLengthMismatch`.
    list_mismatch: ListMismatch = .{},

    pub fn setColumn(diag: ?*Diag, name: []const u8) void {
        const d = diag orelse return;
        d.column.set(name);
    }

    pub fn setInput(diag: ?*Diag, name: []const u8, cause: ?anyerror) void {
        const d = diag orelse return;
        d.input = remote_url.stripQuery(name);
        d.cause = cause;
    }

    /// As `setInput`, for a name that goes with the query. What is past the buffer is cut off. A copy of this `Diag`
    /// still names the buffer of the original.
    pub fn keepInput(diag: ?*Diag, name: []const u8, cause: ?anyerror) void {
        const d = diag orelse return;
        d.input = keep(&d.own_input, name);
        d.cause = cause;
    }

    /// `set` for a detail about a column in which input `other` disagrees with the `first` one. Both go with the query.
    pub fn disagree(diag: ?*Diag, name: []const u8, first: []const u8, other: []const u8, detail: Detail) void {
        const d = diag orelse return;
        d.set(name, detail);
        d.keepInput(other, null);
        const own = keep(&d.own_first, first);
        switch (d.detail) {
            .schema_mismatch => |*m| m.first_input = own,
            .column_types => |*t| t.first_input = own,
            else => unreachable,
        }
    }

    fn keep(buffer: []u8, name: []const u8) []const u8 {
        const clean = remote_url.stripQuery(name);
        const own = buffer[0..@min(clean.len, buffer.len)];
        @memcpy(own, clean[0..own.len]);
        return own;
    }

    /// `column` and `detail` together, for a detail about a named column.
    pub fn set(diag: ?*Diag, name: []const u8, detail: Detail) void {
        const d = diag orelse return;
        d.column.set(name);
        d.detail = sanitizeDetail(detail);
    }

    /// Say why with `Detail.refused`. A sentence that is too long is cut off.
    pub fn refuse(diag: ?*Diag, comptime sentence: []const u8, args: anytype) void {
        const d = diag orelse return;
        d.detail = .{ .refused = .{} };
        const text = &d.detail.refused;
        text.len = if (std.fmt.bufPrint(&text.buf, sentence, args)) |all| all.len else |_| text.buf.len;
    }
};

fn sanitizeDetail(detail: Detail) Detail {
    var out = detail;
    switch (out) {
        .schema_mismatch => |*m| m.first_input = remote_url.stripQuery(m.first_input),
        .column_types => |*t| t.first_input = remote_url.stripQuery(t.first_input),
        .decode => |*d| d.input = remote_url.stripQuery(d.input),
        else => {},
    }
    return out;
}

/// First-writer-wins pair of mismatched vector lengths, using a 32-bit atomic state so wasm32 compiles.
pub const ListMismatch = struct {
    state: std.atomic.Value(u32) = .init(0),
    left: u32 = 0,
    right: u32 = 0,

    pub fn record(self: *ListMismatch, left: usize, right: usize) void {
        if (self.state.cmpxchgStrong(0, 1, .acq_rel, .monotonic) != null) return;
        self.left = @intCast(@min(left, std.math.maxInt(u32)));
        self.right = @intCast(@min(right, std.math.maxInt(u32)));
        self.state.store(2, .release);
    }

    pub fn get(self: *const ListMismatch) ?[2]u32 {
        return if (self.state.load(.acquire) == 2) .{ self.left, self.right } else null;
    }
};

/// A name copied into fixed storage, so it outlives the arenas of the query that failed. Truncated past the buffer.
pub const Text = struct {
    buf: [256]u8 = undefined,
    len: usize = 0,

    pub fn set(self: *Text, s: []const u8) void {
        self.len = @min(s.len, self.buf.len);
        @memcpy(self.buf[0..self.len], s[0..self.len]);
    }

    pub fn get(self: *const Text) []const u8 {
        return self.buf[0..self.len];
    }

    /// `s` after what is held, truncated at the buffer's end.
    pub fn append(self: *Text, s: []const u8) void {
        const n = @min(s.len, self.buf.len - self.len);
        @memcpy(self.buf[self.len..][0..n], s[0..n]);
        self.len += n;
    }

    pub fn of(s: []const u8) Text {
        var t: Text = .{};
        t.set(s);
        return t;
    }
};

/// Context the error tag and names alone do not carry. Strings here are static or owned by `Text`.
pub const Detail = union(enum) {
    none,
    /// The environment variable `name` (static) has to be a whole number between these.
    setting: struct { name: []const u8, least: usize, most: usize },
    /// `Diag.column` names several columns, and two of them are called this in full. If that is one name, two tables have
    /// it, unless `same_table` is true (one subquery has two fields of that path, with `other` how to name one behind a
    /// table alias).
    ambiguous_column: struct { one: Text, other: Text, same_table: bool = false },
    /// Input `file` (`Diag.input`) has `other` where input 0, `first_input`, has `Diag.column`.
    schema_mismatch: struct { file: usize, first_input: []const u8, other: Text },
    /// `Diag.column` is `first_type` in `first_input` and `other_type` in `Diag.input`, which one query cannot read as
    /// one column: two unlike types, or TIME in two units, which no CAST brings together.
    /// `fanout`: workers print the two types' values unlike.
    column_types: struct {
        first_input: []const u8,
        first_type: Text,
        other_type: Text,
        why: enum { types, times, too_many_digits },
    },
    /// A filter follows IS with something other than NULL or NOT NULL.
    is_operand,
    /// A filter applies LIKE to `Diag.column`, whose type (static) is `type_name`.
    like_non_string: struct { type_name: []const u8 },
    /// A filter compares the string column `Diag.column` with something other than a literal.
    non_literal_value,
    /// An expression names `Diag.column`, a STRUCT, LIST or MAP, where a value is wanted. `example` is its first leaf's
    /// path; `repeated` says it is a LIST or MAP, whose rows hold several values each.
    nested_selected: struct { example: Text, repeated: bool },
    /// A filter names `Diag.column` alone as a predicate, which only a BOOLEAN column is; `type_name` (static) is its
    /// type.
    bare_non_boolean: struct { type_name: []const u8 },
    /// An operator, function, cast or aggregate met operands of types it does not take: `what` is it over those
    /// types (`DATE - TIMESTAMP`, `date_diff(VARCHAR, DATE, DATE)`), `hint` (static, may be empty) what to write
    /// instead.
    type_mismatch: struct { what: Text, hint: []const u8 = "" },
    /// The query uses `Diag.column`, whose type can't be read yet. The type is named as its file names it.
    unsupported_type: Text,
    /// The query asks for something that can't be run yet: a clause or a function, by its name in SQL.
    unsupported: Text,
    /// The query asks for something that has no answer here: a sentence that says what is in the way.
    refused: Text,
    /// The query's memory limit refused a request that the query could not go on without.
    memory: MemoryStop,
    /// A TIME column holds a value outside 00:00:00..24:00:00 in its unit.
    invalid_time: struct { value: i128 },
    /// Where this thread last decoded when the query failed: input `input`, row group `row_group` (0 the first), leaf
    /// `column`, page `page` (0 the first, a dictionary page counted) when known. Set on any failure past the first
    /// decode, so a frontend reads it only for a decode error (`consumer.isDecodeError`); it leaves `Diag.column` and
    /// `Diag.input` to the error they describe.
    decode: struct {
        input: []const u8,
        row_group: usize,
        column: Text,
        page: ?u32,
        encoding: ?@import("schema.zig").Encoding = null,
        value: ?i128 = null,
    },
    /// The S3 request behind the error failed: which one, at what point, and how.
    s3_request: S3Failure,
    local_io: LocalIoFailure,
    /// A CSV input (`Diag.input`) refused at `line` (from 1, quoted newlines counted) and `byte` (from 0), in
    /// `Diag.column` when a field is at fault: `reason` (static) says why; a record's field counts, or a value and the
    /// type it does not fit.
    csv: struct {
        reason: []const u8,
        line: u64,
        byte: u64,
        expected: usize = 0,
        got: usize = 0,
        value: Text = .{},
        type_name: Text = .{},
        has_column: bool = false,
        /// A type change was refused by `--csv-strict`; otherwise its output could not start again (a pipe).
        strict: bool = false,
    },
};

pub const LocalIoFailure = struct {
    op: enum { pread, io_uring },
    errno: u16,
    offset: u64,
};

/// Where a query ran out of the memory it may use. It says how far the query came, not how much it needs, which nobody
/// knows.
pub const MemoryStop = struct {
    limit: usize,
    /// What the query held then, and what was asked for on top of it.
    held: usize,
    requested: usize,
    /// What it was doing, such as "grouping" (static, may be empty).
    doing: []const u8 = "",
    /// How many row groups were done, of those it had to go through. Null if that isn't known.
    row_groups: ?struct { done: u64, of: u64 } = null,
    /// It copies row groups of a remote file as they are, and holds each of them whole.
    whole: bool = false,
    /// It was making the table of a join, or reading what goes into one. A JSON join has its own name for that.
    join_table: bool = false,
    page: ?Page = null,

    /// The page of a column that there was no room for, and a limit that has room for a page of each column as well.
    pub const Page = struct { column: Text, size: usize, enough: usize };

    /// Two or three lines, those after the first indented as a frontend indents that one.
    pub fn format(self: MemoryStop, w: *std.Io.Writer) std.Io.Writer.Error!void {
        try w.print("This attempt hit the {f} limit", .{Size{ .bytes = self.limit }});
        if (self.doing.len > 0) try w.print(" while {s}", .{self.doing});
        if (self.row_groups) |groups| if (groups.of > 1) {
            if (groups.done == 0) {
                try w.print(", in the first of {d} row groups", .{groups.of});
            } else try w.print(", after {d} of {d} row groups", .{ groups.done, groups.of });
        };
        try w.print(".\n  It held {f} and requested another {f}.", .{ Size{ .bytes = self.held }, Size{ .bytes = self.requested } });
        if (self.whole) try w.writeAll("\n  A remote row group that is copied as it is has to fit whole. Raise --max-memory.");
        if (self.page) |page| {
            const mb = 1 << 20;
            const enough = page.enough / mb + @intFromBool(page.enough % mb > 0);
            const size: Size = .{ .bytes = page.size };
            try w.print("\n  Column {s} has a page of {f}, which has to fit whole.", .{ page.column.get(), size });
            try w.print(" Raise --max-memory to about {d}MB.", .{enough});
        }
    }

    /// Rounded down, so that what was held never looks like more than the limit.
    const Size = struct {
        bytes: usize,

        pub fn format(self: Size, w: *std.Io.Writer) std.Io.Writer.Error!void {
            const units = [_][]const u8{ "KiB", "MiB", "GiB", "TiB" };
            if (self.bytes < 1024) return w.print("{d} byte{s}", .{ self.bytes, if (self.bytes == 1) "" else "s" });
            var unit: usize = 0;
            var one: usize = 1024;
            while (unit + 1 < units.len and self.bytes / one >= 1024) : (unit += 1) one *= 1024;
            try w.print("{d}", .{self.bytes / one});
            const tenths = self.bytes % one / (one / 1024) * 10 / 1024;
            if (tenths > 0) try w.print(".{d}", .{tenths});
            try w.print(" {s}", .{units[unit]});
        }
    };
};

test "the message of a memory limit says what is known and leaves out the rest" {
    const mb = 1 << 20;
    const cases = [_]struct { MemoryStop, []const u8 }{
        .{
            .{ .limit = 64 * mb, .held = 60 * mb, .requested = 8 * mb, .doing = "grouping", .row_groups = .{ .done = 31, .of = 64 } },
            "This attempt hit the 64 MiB limit while grouping, after 31 of 64 row groups.\n  It held 60 MiB and requested another 8 MiB.",
        },
        .{
            .{ .limit = 1536 * mb, .held = 1536 * mb - 1, .requested = 4097, .doing = "sorting", .row_groups = .{ .done = 0, .of = 2 } },
            "This attempt hit the 1.5 GiB limit while sorting, in the first of 2 row groups.\n  It held 1.4 GiB and requested another 4 KiB.",
        },
        .{
            .{ .limit = 1024, .held = 1, .requested = 1023, .doing = "reading", .row_groups = .{ .done = 0, .of = 1 } },
            "This attempt hit the 1 KiB limit while reading.\n  It held 1 byte and requested another 1023 bytes.",
        },
        .{
            .{ .limit = 40 * mb, .held = mb, .requested = 128 * mb, .doing = "reading", .row_groups = .{ .done = 2, .of = 3 }, .whole = true },
            "This attempt hit the 40 MiB limit while reading, after 2 of 3 row groups.\n  It held 1 MiB and requested another 128 MiB.\n" ++
                "  A remote row group that is copied as it is has to fit whole. Raise --max-memory.",
        },
        .{
            .{ .limit = 40 * mb, .held = 25 * mb, .requested = 24 * mb, .doing = "reading", .page = .{
                .column = .of("s2"),
                .size = 24 * mb,
                .enough = 90 * mb + 1,
            } },
            "This attempt hit the 40 MiB limit while reading.\n  It held 25 MiB and requested another 24 MiB.\n" ++
                "  Column s2 has a page of 24 MiB, which has to fit whole. Raise --max-memory to about 91MB.",
        },
        .{
            .{ .limit = 10 * mb + 111 * 1024, .held = 0, .requested = std.math.maxInt(usize) },
            "This attempt hit the 10.1 MiB limit.\n  It held 0 bytes and requested another 16777215.9 TiB.",
        },
    };
    for (cases) |case| {
        var buf: [300]u8 = undefined;
        try std.testing.expectEqualStrings(case[1], try std.fmt.bufPrint(&buf, "{f}", .{case[0]}));
    }
}

/// A failed S3 request, as reported to the user: the operation, the bucket and key, the phase it failed in, and the
/// error or the status and S3 error code and message it was answered with.
pub const S3Failure = struct {
    op: Op,
    phase: Phase,
    provider: remote_url.Provider = .s3,
    bucket: Text = .{},
    key: Text = .{},
    /// The error, for the `connect` and `request` phases.
    err: ?anyerror = null,
    /// The HTTP status, S3 error code (`<Code>`) and message, for the `response` phase.
    status: u16 = 0,
    code: Text = .{},
    message: Text = .{},
    /// The bucket's region S3 named, when it answered from the wrong one.
    region: Text = .{},
    /// Connections tried; only a connect failure is tried again.
    attempts: u8 = 1,
    /// True when the final publish RPC (`CompleteMultipartUpload` / `Put Block List`) was sent
    /// and its outcome could not be confirmed: the object or blob may already be complete.
    unconfirmed_complete: bool = false,

    pub const Op = enum {
        GetObject,
        HeadObject,
        ListObjectsV2,
        PutObject,
        UploadPart,
        CreateMultipartUpload,
        CompleteMultipartUpload,
        AbortMultipartUpload,
        ListMultipartUploads,

        /// The request as a user names it: `GET`, `PUT part`, or the operation's tag.
        pub fn name(self: Op) []const u8 {
            return switch (self) {
                .GetObject => "GET",
                .HeadObject => "HEAD",
                .ListObjectsV2 => "LIST",
                .PutObject => "PUT",
                .UploadPart => "PUT part",
                else => @tagName(self),
            };
        }
    };

    pub const Phase = enum {
        /// Resolving the host, connecting, or the TLS handshake: nothing was sent.
        connect,
        /// Sending the request or awaiting its answer: the server may have applied it.
        request,
        /// S3 answered with an error status.
        response,
    };

    /// One line: `GET s3://bucket/key: 404 NoSuchKey: The specified key does not exist.`; for a failure before the
    /// answer, `GET s3://bucket/key: failed while connecting (3 attempts): ConnectTimeout`.
    pub fn format(self: S3Failure, w: *std.Io.Writer) std.Io.Writer.Error!void {
        if (self.err) |e| if (e == error.NoCredentials) {
            if (self.provider == .azure) {
                try w.writeAll("Azure credentials are missing");
                if (self.bucket.len > 0) {
                    try w.print(" for az://{s}", .{self.bucket.get()});
                    if (self.key.len > 0) try w.print("/{s}", .{remote_url.stripQuery(self.key.get())});
                }
                try w.writeAll(";\n  set AZURE_STORAGE_KEY, AZURE_STORAGE_SAS_TOKEN, AZURE_STORAGE_ACCESS_TOKEN,\n" ++
                    "  or AZURE_STORAGE_CONNECTION_STRING (or pass a ?sas query on the URL, or set\n" ++
                    "  AZURE_STORAGE_ANONYMOUS=1 for a public container)");
            } else {
                try w.writeAll("S3 credentials are missing; set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY,\n" ++
                    "  or S3_NO_SIGN_REQUEST=1 for a public bucket");
            }
            return;
        };
        try w.writeAll(self.op.name());
        if (self.bucket.len > 0) {
            const prefix = if (self.provider == .azure) "az://" else "s3://";
            try w.print(" {s}{s}", .{ prefix, self.bucket.get() });
            if (self.key.len > 0) try w.print("/{s}", .{remote_url.stripQuery(self.key.get())});
        }
        try w.writeAll(": ");
        switch (self.phase) {
            .connect => try w.writeAll("failed while connecting"),
            .request => try w.writeAll("failed after the request was sent"),
            .response => {
                const no_code = if (self.provider == .azure) "(no Azure error code)" else "(no S3 error code)";
                const code = if (self.code.len > 0) self.code.get() else no_code;
                try w.print("{d} {s}", .{ self.status, code });
                if (self.message.len > 0) try w.print(": {s}", .{self.message.get()});
            },
        }
        if (self.attempts > 1) try w.print(" ({d} attempts)", .{self.attempts});
        if (self.err) |e| try w.print(": {s}", .{@errorName(e)});
        if (self.region.len > 0) try w.print("; the bucket is in region {s}", .{self.region.get()});
        if (self.unconfirmed_complete) {
            const thing = if (self.provider == .azure) "blob" else "object";
            try w.print("; the service did not confirm the write; the {s} may already be complete, check it before running the query again", .{thing});
        }
    }
};

/// Record `failure` unless the query already has a more specific detail.
pub fn setS3Failure(diag: ?*Diag, failure: S3Failure) void {
    const d = diag orelse return;
    if (d.detail == .none) d.detail = .{ .s3_request = failure };
}

test "S3Failure.format never reports NoCredentials as failed after the request was sent and strips SAS" {
    var f: S3Failure = .{
        .op = .HeadObject,
        .phase = .request,
        .provider = .azure,
        .bucket = .of("c"),
        .key = .of("file.parquet?sv=2022-11-02&sig=SECRET_KEY_123"),
        .err = error.NoCredentials,
    };
    var buf: [512]u8 = undefined;
    const az_msg = try std.fmt.bufPrint(&buf, "{f}", .{f});
    try std.testing.expect(std.mem.indexOf(u8, az_msg, "Azure credentials are missing for az://c/file.parquet;") != null);
    try std.testing.expect(std.mem.indexOf(u8, az_msg, "AZURE_STORAGE_KEY") != null);
    try std.testing.expect(std.mem.indexOf(u8, az_msg, "failed after the request was sent") == null);
    try std.testing.expect(std.mem.indexOf(u8, az_msg, "SECRET_KEY_123") == null);

    f.provider = .s3;
    const s3_msg = try std.fmt.bufPrint(&buf, "{f}", .{f});
    try std.testing.expect(std.mem.indexOf(u8, s3_msg, "S3 credentials are missing") != null);
    try std.testing.expect(std.mem.indexOf(u8, s3_msg, "failed after the request was sent") == null);
}
