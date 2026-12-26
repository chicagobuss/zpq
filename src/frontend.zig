//! Frontend paths and diagnostics shared by the CLI and in-process SQL requests.
const std = @import("std");
const zpq = @import("zpq.zig");
const local_fs = zpq.local_fs;
const s3 = zpq.io.s3;
const Diag = zpq.core.diag.Diag;
const syntax = @import("core/expr/syntax.zig");

fn buildHasLeft(build: syntax.Build) bool {
    for (build.dims) |d| if (d.left or buildHasLeft(d.build)) return true;
    for (build.semis) |s| if (buildHasLeft(s.build)) return true;
    return false;
}

/// Retry only a failed direct build and only when no LEFT edge pins the original probe.
pub fn retryJoinRoot(join: syntax.Join, failed: ?[]const u8) ?[]const u8 {
    const path = failed orelse return null;
    if (join.kind != .inner or buildHasLeft(join.build)) return null;
    for (join.semis) |s| if (buildHasLeft(s.build)) return null;
    var matches: usize = @intFromBool(std.mem.eql(u8, join.build.path, path));
    for (join.dims) |d| {
        if (d.left or buildHasLeft(d.build)) return null;
        if (std.mem.eql(u8, d.build.path, path)) matches += 1;
    }
    return if (matches == 1) path else null;
}

/// What one bind leaves for the next bind of the same query (`engine.sql_open` binds a join again): the S3 listings and
/// read policies, in the query's arena, and the remote footers with the tails kept for the scan, in `remote_arena`.
pub const JoinMemo = struct {
    listed: std.StringHashMapUnmanaged(anyerror![][]const u8) = .empty,
    remote: @import("engine/types.zig").RemoteFooters = .empty,
    tail_bytes: u64 = 0,
    read_policies: @import("engine/types.zig").RemoteReadPolicies = .empty,
    remote_arena: std.heap.ArenaAllocator,

    /// Frees the remote footers and their tails for a bind from fresh ones, which may keep tails up to the whole cap.
    pub fn resetRemote(self: *JoinMemo) void {
        self.remote = .empty;
        self.tail_bytes = 0;
        _ = self.remote_arena.reset(.free_all);
    }
};

/// The top-level column names of the first file a table path or glob names, for `COLUMNS(...)`.
pub const ColumnNames = struct {
    schemas: *zpq.engine.join.LocalSchemas,
    io: std.Io,
    env: std.process.Environ,
    diag: ?*Diag,
    mem_store: ?*zpq.engine.mem_stage.Store = null,

    pub fn of(self: *ColumnNames, arena: std.mem.Allocator, table: []const u8) anyerror![]const []const u8 {
        if (self.mem_store) |store| if (store.get(table)) |tbl| {
            const out = try arena.alloc([]const u8, tbl.names.len);
            for (tbl.names, out) |n, *dst| dst.* = try arena.dupe(u8, n);
            return out;
        };
        const matches = try expandGlob(arena, self.io, table, self.env, self.diag);
        if (matches.len == 0) return error.NoMatches;
        const meta = zpq.engine.join.LocalSchemas.footer(self.schemas, matches[0]) catch |err| return if (err == error.JoinNotLocal) error.ColumnsNotSupported else err;
        const items = meta.schema.items;
        var out: std.ArrayList([]const u8) = .empty;
        var i: usize = 1;
        while (i < items.len) {
            try out.append(arena, items[i].name);
            // A group's descendants are not top-level columns.
            var pending: usize = @intCast(items[i].num_children orelse 0);
            i += 1;
            while (pending > 0 and i < items.len) : (i += 1) pending = pending - 1 + @as(usize, @intCast(items[i].num_children orelse 0));
        }
        return out.items;
    }
};

/// Resolve a table pattern for join planning while keeping the footer mappings alive through binding.
pub const JoinSchemas = struct {
    arena: std.mem.Allocator,
    io: std.Io,
    env: std.process.Environ,
    diag: ?*Diag,
    local: zpq.engine.join.LocalSchemas,
    /// Each S3 pattern's listing, error included, so a glob is listed once per query and its diagnostic printed once.
    listed: std.StringHashMapUnmanaged(anyerror![][]const u8) = .empty,
    /// The CLI's tables staged in memory: one a join names is written to its file before its footer is read.
    staged: ?zpq.engine.sql_open.Staged = null,

    /// What `expandGlob` says of `pattern`; an S3 pattern is listed the first time only. The listing names objects and
    /// nothing else (no ETag or size is kept), and the engine opens each one itself, so there is no check to carry.
    pub fn listing(self: *JoinSchemas, pattern: []const u8) ![][]const u8 {
        if (!zpq.core.remote_url.isRemoteUrl(pattern)) return expandGlob(self.arena, self.io, pattern, self.env, self.diag);
        if (self.listed.get(pattern)) |names| return names;
        const names = expandGlob(self.arena, self.io, pattern, self.env, self.diag);
        // The map outlives this bind (`JoinMemo`), and `pattern` may not outlive the parse.
        try self.listed.put(self.arena, try self.arena.dupe(u8, pattern), names);
        return names;
    }

    /// `Schemas.prefetch`: the footers of every S3 file the join's tables name, in one batch. A failure leaves them to
    /// `footer`, which reads them one by one and reports the first bad object by name, as it always did.
    pub fn prefetch(raw: *const anyopaque, paths: []const []const u8) error{AlignedJoinSnapshotChanged}!void {
        const self: *JoinSchemas = @ptrCast(@alignCast(@constCast(raw)));
        var want: std.ArrayList([]const u8) = .empty;
        var dedup: std.StringHashMapUnmanaged(void) = .empty;
        for (paths) |path| {
            if (!zpq.core.remote_url.isRemoteUrl(path)) continue;
            const names = self.listing(path) catch return;
            for (names) |name| {
                if (self.local.remote.contains(name) or dedup.contains(name)) continue;
                dedup.put(self.arena, name, {}) catch return;
                want.append(self.arena, name) catch return;
            }
        }
        if (want.items.len > 0) self.local.fetchMany(want.items) catch |err| {
            // Rebind the whole join if a split footer changed while the batch was being fetched.
            if (err == error.AlignedJoinSnapshotChanged) return error.AlignedJoinSnapshotChanged;
        };
    }

    pub fn footer(raw: *const anyopaque, path: []const u8) anyerror!*const zpq.core.schema.FileMetaData {
        const self: *JoinSchemas = @ptrCast(@alignCast(@constCast(raw)));
        if (self.staged) |st| _ = try st.store.materializeToDisk(self.io, path, st.threads);
        const files = try self.listing(path);
        if (files.len == 0) {
            noSqlMatches(path);
            return error.NoMatches;
        }
        var total: i64 = 0;
        var first: ?*const zpq.core.schema.FileMetaData = null;
        for (files) |file| {
            const m = zpq.engine.join.LocalSchemas.footer(&self.local, file) catch |err| {
                if (self.diag) |d| d.input = zpq.core.remote_url.stripQuery(file);
                // A CSV is no table of a join: name that, not the Parquet reader's complaint about its bytes.
                if ((err == error.NotParquet or err == error.BadMagic or err == error.TooSmall) and
                    (zpq.engine.csv_write.inputFormat(file, .auto) catch .parquet) == .csv) return error.CsvJoinNotSupported;
                return err;
            };
            if (first == null) first = m;
            total = std.math.add(i64, total, m.num_rows) catch return error.Overflow;
        }
        if (files.len == 1) return first.?;
        const combined = try self.arena.create(zpq.core.schema.FileMetaData);
        combined.* = first.?.*;
        combined.num_rows = total;
        return combined;
    }

    pub fn restore(self: *JoinSchemas, memo: *JoinMemo) void {
        self.local.remote_arena = memo.remote_arena.allocator();
        self.listed = memo.listed;
        self.local.remote = memo.remote;
        self.local.tail_bytes = memo.tail_bytes;
        self.local.read_policies = memo.read_policies;
    }

    pub fn save(self: *const JoinSchemas, memo: *JoinMemo) void {
        memo.listed = self.listed;
        memo.remote = self.local.remote;
        memo.tail_bytes = self.local.tail_bytes;
        memo.read_policies = self.local.read_policies;
    }

    pub fn deinit(self: *JoinSchemas) void {
        self.local.deinit();
    }
};

/// Receives each diagnostic, bounded to 16 KiB; a longer one is dropped, so the receiver falls back to the error
/// name. Unset, diagnostics print to stderr whole.
pub threadlocal var diagnostic_fn: ?*const fn ([]const u8) void = null;
/// `message` without the CLI's "zpq query: " prefix, for a machine-readable message: a JSON error or a response.
pub fn withoutCommand(message: []const u8) []const u8 {
    const prefix = "zpq query: ";
    return if (std.mem.startsWith(u8, message, prefix)) message[prefix.len..] else message;
}

pub fn failureMessage(err: anyerror) []const u8 {
    return switch (err) {
        // Only with `ZPQ_EXPR_PARITY` set: a refusal no case declares, so a case that expects one cannot pass over it.
        error.ProgramMismatch => "an expression program differs from the tree it was built beside (ZPQ_EXPR_PARITY); " ++
            "this is a zpq bug",
        error.FileNotFound => "file not found; check the path and spelling",
        error.NotAFile, error.IsDir => "the path is a directory; give a Parquet file",
        error.AccessDenied, error.PermissionDenied => "permission denied; check file and directory permissions",
        error.OpenFailed => "cannot open the file; check its path and read permissions",
        error.EmptyFile => "the file is empty; give a complete Parquet file",
        error.TooSmall, error.ShortRead, error.TruncatedPage, error.UnexpectedEndOfStream => "the file is truncated or too short for Parquet; obtain a complete copy",
        error.BadMagic, error.NotParquet => "not a valid Parquet file; check the format or download a complete copy",
        error.EncryptedFile, error.EncryptedMetadataUnsupported => "encrypted Parquet is unsupported; decrypt the file with another reader first",
        error.BadMetadata,
        error.FooterTooLarge,
        error.InvalidRange,
        error.BadColumnChunkRange,
        error.NegativeRowCount,
        error.RowCountTooLarge,
        error.BadSchemaElement,
        error.EmptySchema,
        error.TruncatedFlat,
        error.DuplicatePath,
        error.ColumnChunkCountMismatch,
        error.ColumnChunkRowCountMismatch,
        error.ColumnChunkTypeMismatch,
        error.ColumnChunkPathMismatch,
        => "the Parquet footer or schema is invalid; obtain a complete, valid copy",
        error.SchemaTooDeep => "the Parquet schema nests too deeply; rewrite it with fewer nesting levels",
        error.NoCredentials => "S3 credentials are missing; set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY,\n" ++
            "  or S3_NO_SIGN_REQUEST=1 for a public bucket",
        error.NoRegion => "the S3 region is missing; set AWS_REGION (or S3_REGION)",
        error.DirectoryBucketInvalidPrefix => "S3 Express directory bucket listing prefixes must be empty or end in /",
        error.DirectoryBucketOperationUnsupported => "this S3 operation is not supported for directory buckets",
        error.InputChanged => "an input changed during the query",
        error.BadRangeResponse => "S3 did not return the requested byte range; check the endpoint and access",
        error.OutOfMemory => "not enough memory; reduce workers with -j 1 or use a host with more memory",
        error.NoSpaceLeft => "output storage is full; free space or choose another output path",
        error.NoScratchDir => "no writable scratch directory; set TMPDIR to a writable directory, or give -o in one",
        error.PathTooLong, error.NameTooLong => "the path is too long; use a shorter file or directory name",
        error.ExternalColumnChunk => "column data is in another file; rewrite it as a self-contained Parquet file",
        else => "the operation failed; check the input, permissions and available storage,\n" ++
            "  then report the command if the failure persists",
    };
}

/// `failureMessage` for a file whose name is known, because what to do depends on where it is.
pub fn failureMessageFor(name: []const u8, err: anyerror) []const u8 {
    if (zpq.core.remote_url.isGsUrl(name)) return "zpq doesn't read gs:// URLs;\n" ++
        "  use s3://<bucket>/<key> with S3_ENDPOINT_URL=https://storage.googleapis.com,\n" ++
        "  S3_REGION=auto and an HMAC key in S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY";
    if (zpq.core.remote_url.isAzureUrl(name)) switch (err) {
        error.NoCredentials => return "Azure credentials are missing;\n" ++
            "  set AZURE_STORAGE_KEY, AZURE_STORAGE_SAS_TOKEN or AZURE_STORAGE_ACCESS_TOKEN,\n" ++
            "  or AZURE_STORAGE_ANONYMOUS=1 for a public container",
        error.BadS3Url, error.BadInputUrl => return "an Azure URL needs an account, a container and a blob;\n" ++
            "  set AZURE_STORAGE_ACCOUNT, or write\n" ++
            "  abfss://<container>@<account>.dfs.core.windows.net/<blob>",
        error.DamagedAzureSas => return "the SAS in the URL is damaged; copy it again, with all of its signature",
        error.DnsFailed => return "can't find the storage account's host;\n" ++
            "  check AZURE_STORAGE_ACCOUNT, or the account in the URL",
        else => {},
    };
    return failureMessage(err);
}

test "frontend: a file on Azure or Google Cloud never asks for AWS keys" {
    const expect = std.testing.expect;
    for ([_][]const u8{ "az://c/f.parquet", "abfss://c@a.dfs.core.windows.net/f.parquet" }) |name| {
        try expect(std.mem.indexOf(u8, failureMessageFor(name, error.NoCredentials), "AZURE_STORAGE_KEY") != null);
        for ([_]anyerror{ error.BadS3Url, error.BadInputUrl, error.DnsFailed }) |err|
            try expect(std.mem.indexOf(u8, failureMessageFor(name, err), "AZURE_STORAGE_ACCOUNT") != null);
        try std.testing.expectEqualStrings(failureMessage(error.BadMagic), failureMessageFor(name, error.BadMagic));
    }
    for ([_]anyerror{ error.FileNotFound, error.NoCredentials }) |err|
        try expect(std.mem.indexOf(u8, failureMessageFor("gs://b/f.parquet", err), "storage.googleapis.com") != null);
    for ([_][]const u8{ "s3://b/f.parquet", "f.parquet" }) |name|
        try std.testing.expectEqualStrings(failureMessage(error.NoCredentials), failureMessageFor(name, error.NoCredentials));
}

test "frontend: first-five-minutes failures explain recovery without bare error names" {
    const Capture = struct {
        var bytes: [2048]u8 = undefined;
        var len: usize = 0;
        fn write(message: []const u8) void {
            const n = @min(message.len, bytes.len - len);
            @memcpy(bytes[len..][0..n], message[0..n]);
            len += n;
        }
    };
    const saved = diagnostic_fn;
    diagnostic_fn = Capture.write;
    defer diagnostic_fn = saved;
    Capture.len = 0;
    queryError(error.TruncatedPage, &.{});
    const truncated = Capture.bytes[0..Capture.len];
    try std.testing.expect(std.mem.indexOf(u8, truncated, "complete copy") != null);
    try std.testing.expect(std.mem.indexOf(u8, truncated, "TruncatedPage") == null);
    Capture.len = 0;
    queryError(error.NoCredentials, &.{});
    const credentials = Capture.bytes[0..Capture.len];
    try std.testing.expect(std.mem.indexOf(u8, credentials, "AWS_ACCESS_KEY_ID") != null);
    try std.testing.expect(std.mem.indexOf(u8, credentials, "S3_NO_SIGN_REQUEST=1") != null);
    Capture.len = 0;
    queryError(error.NoSpaceLeft, &.{});
    const full = Capture.bytes[0..Capture.len];
    try std.testing.expect(std.mem.indexOf(u8, full, "free space") != null);
    try std.testing.expect(std.mem.indexOf(u8, full, "NoSpaceLeft") == null);
    Capture.len = 0;
    queryError(error.NoScratchDir, &.{});
    const scratch = Capture.bytes[0..Capture.len];
    try std.testing.expect(std.mem.indexOf(u8, scratch, "set TMPDIR to a writable directory") != null);
    try std.testing.expect(std.mem.indexOf(u8, scratch, "NoScratchDir") == null);

    // What a sentence says isn't followed by the name of the error.
    var diag: Diag = .{};
    Diag.refuse(&diag, "a SELECT needs a FROM", .{});
    Capture.len = 0;
    queryError(error.UnsupportedQuery, &diag);
    try std.testing.expectEqualStrings("sql: a SELECT needs a FROM\n", Capture.bytes[0..Capture.len]);
    diag = .{};
    Diag.setInput(&diag, "none.parquet", error.FileNotFound);
    Capture.len = 0;
    queryError(error.OpenFailed, &diag);
    try std.testing.expectEqualStrings(
        "zpq query: none.parquet: file not found; check the path and spelling\n",
        Capture.bytes[0..Capture.len],
    );
}

test "frontend: WindowArgumentType message lists FLOAT and DOUBLE for SUM and AVG" {
    const Capture = struct {
        var bytes: [512]u8 = undefined;
        var len: usize = 0;
        fn write(message: []const u8) void {
            const n = @min(message.len, bytes.len - len);
            @memcpy(bytes[len..][0..n], message[0..n]);
            len += n;
        }
    };
    const saved = diagnostic_fn;
    diagnostic_fn = Capture.write;
    defer diagnostic_fn = saved;
    Capture.len = 0;
    queryError(error.WindowArgumentType, &.{});
    const msg = Capture.bytes[0..Capture.len];
    try std.testing.expect(std.mem.indexOf(u8, msg, "signed integers, DECIMAL, FLOAT and DOUBLE") != null);
    try std.testing.expect(std.mem.indexOf(u8, msg, "TIMESTAMP, including INT96, is unsupported") != null);
}

test "frontend: an S3 refusal prints the request, status, code and message once" {
    const Capture = struct {
        var bytes: [2048]u8 = undefined;
        var len: usize = 0;
        fn write(message: []const u8) void {
            const n = @min(message.len, bytes.len - len);
            @memcpy(bytes[len..][0..n], message[0..n]);
            len += n;
        }
    };
    const saved = diagnostic_fn;
    diagnostic_fn = Capture.write;
    defer diagnostic_fn = saved;
    Capture.len = 0;
    var failure: Diag = .{};
    failure.detail = .{ .s3_request = .{
        .op = .GetObject,
        .phase = .response,
        .status = 404,
    } };
    failure.detail.s3_request.bucket.set("bkt");
    failure.detail.s3_request.key.set("key");
    failure.detail.s3_request.code.set("NoSuchKey");
    failure.detail.s3_request.message.set("The specified key does not exist.");
    queryError(error.NoSuchKey, &failure);
    try std.testing.expectEqualStrings("zpq query: GET s3://bkt/key: 404 NoSuchKey: The specified key does not exist.\n", Capture.bytes[0..Capture.len]);
}

pub fn diagnosticPrint(comptime fmt: []const u8, args: anytype) void {
    zpq.core.remote_url.redactPrintTo(diagnostic_fn, fmt, args);
}

pub fn noSqlMatches(table_name: []const u8) void {
    diagnosticPrint("zpq query: no files matched FROM table: {s}\n", .{zpq.core.remote_url.stripQuery(table_name)});
}

pub fn queryError(err: anyerror, diag: *const Diag) void {
    if (diag.detail == .decode and zpq.core.consumer.isDecodeError(err)) return decodeError(err, diag);
    if (csvError(err, diag)) return;
    const s3_err: ?anyerror = if (diag.detail == .s3_request) diag.detail.s3_request.err else null;
    if (err == error.NoCredentials or s3_err == @as(?anyerror, error.NoCredentials)) {
        if (isAzureDiag(diag))
            printAzureNoCredentials(diag)
        else
            diagnosticPrint("zpq query: {s}\n", .{failureMessage(error.NoCredentials)});
        return;
    }
    if ((err == error.DnsFailed or s3_err == @as(?anyerror, error.DnsFailed)) and isAzureDiag(diag)) {
        printAzureDnsFailed(diag);
        return;
    }
    if (diag.detail == .s3_request) {
        const failure = diag.detail.s3_request;
        diagnosticPrint("zpq query: {f}\n", .{failure});
        const code = failure.code.get();
        if (std.mem.eql(u8, code, "InvalidAccessKeyId") or std.mem.eql(u8, code, "SignatureDoesNotMatch") or
            std.mem.eql(u8, code, "InvalidToken") or std.mem.eql(u8, code, "ExpiredToken"))
            diagnosticPrint("  check AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (or S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY)\n", .{});
        return;
    }
    printDetail(diag);
    if (querySetupError(err, diag)) return;
    switch (err) {
        error.EmptyExpr => diagnosticPrint("zpq query: empty expression\n", .{}),
        error.UnexpectedChar => diagnosticPrint("zpq query: unexpected character in expression\n", .{}),
        error.ModuloNotSupported => diagnosticPrint("zpq query: operator % is not supported\n", .{}),
        error.NestedColumnSelected => switch (diag.detail) {
            .nested_selected => |n| diagnosticPrint(
                "zpq query: column `{s}` is {s}; row output takes its leaves (e.g. `{s}`){s}. A SELECT of\n" ++
                    "  bare columns in the file's order written with -o keeps it whole\n",
                .{
                    diag.column.get(),
                    if (n.repeated) "repeated (a LIST or MAP)" else "nested (a STRUCT)",
                    n.example.get(),
                    if (n.repeated) ", though not repeated ones yet" else "",
                },
            ),
            else => diagnosticPrint("zpq query: a nested column is selected where a value is wanted\n", .{}),
        },
        error.ExpressionInPredicate => if (diag.column.len > 0) diagnosticPrint(
            "zpq query: `{s}` is an expression; a predicate compares a column with a literal\n",
            .{diag.column.get()},
        ) else diagnosticPrint(
            "zpq query: a predicate comparison over an expression is not supported; compare a column with a literal\n",
            .{},
        ),
        error.FileNotFound => if (cleanInput(diag)) |in| {
            if (zpq.core.remote_url.isGsUrl(in))
                printGsUnsupported(in)
            else
                diagnosticPrint("zpq query: Parquet input {s} was not found; check its path or glob pattern\n", .{in});
        } else diagnosticPrint("zpq query: Parquet input file was not found; check its path or glob pattern\n", .{}),
        error.UnsupportedFromClause => diagnosticPrint(
            "zpq query: this FROM clause is not supported; joins require supported table and join forms\n",
            .{},
        ),
        error.UnexpectedEnd => diagnosticPrint("zpq query: unexpected end of expression\n", .{}),
        error.BadNumber => diagnosticPrint("zpq query: invalid number in expression\n", .{}),
        error.UnsupportedCodec => diagnosticPrint(
            "zpq query: input uses a compression codec zpq cannot decompress\n",
            .{},
        ),
        error.UnknownColumn => if (diag.column.len > 0)
            diagnosticPrint("zpq query: unknown column `{s}`\n", .{diag.column.get()})
        else
            diagnosticPrint("zpq query: unknown column referenced in expression\n", .{}),
        // A parser's ambiguity was named in full by `printDetail`.
        error.AmbiguousColumn => if (diag.column.len > 0 and diag.detail != .ambiguous_column)
            diagnosticPrint("zpq query: ambiguous column name `{s}`\n", .{diag.column.get()})
        else
            diagnosticPrint("zpq query: ambiguous column name\n", .{}),
        error.UnsupportedColumnType => diagnosticPrint("zpq query: unsupported column type\n", .{}),
        error.UnterminatedString => diagnosticPrint("zpq query: unterminated string literal in expression\n", .{}),
        error.TypeMismatch, error.UnsupportedAggType => switch (diag.detail) {
            .type_mismatch => |m| diagnosticPrint("zpq query: type mismatch in expression `{s}`:\n  {s}\n", .{
                m.what.get(),
                if (m.hint.len > 0) m.hint else "not supported for these types",
            }),
            .refused => {},
            else => diagnosticPrint("zpq query: type mismatch in expression\n", .{}),
        },
        error.UnknownFunction => switch (diag.detail) {
            .type_mismatch => |m| diagnosticPrint("zpq query: unsupported expression `{s}`\n", .{m.what.get()}),
            else => diagnosticPrint("zpq query: unknown scalar function in expression\n", .{}),
        },
        error.UnsupportedDatePart => switch (diag.detail) {
            .type_mismatch => |m| diagnosticPrint("zpq query: unsupported part in `{s}`\n", .{m.what.get()}),
            else => diagnosticPrint("zpq query: unsupported part for date_trunc/date_part\n", .{}),
        },
        error.DateOutOfRange => diagnosticPrint("zpq query: make_date is outside DATE's range, or not a date\n", .{}),
        error.TimestampOutOfRange => diagnosticPrint("zpq query: timestamp outside the TIMESTAMP range\n", .{}),
        error.InfiniteDate => diagnosticPrint("zpq query: an infinite DATE has no calendar fields\n", .{}),
        error.InvalidRegex => diagnosticPrint("zpq query: invalid regular expression or replacement\n", .{}),
        error.UnsupportedRegex => diagnosticPrint(
            "zpq query: regular expression uses syntax zpq does not support\n" ++
                "(\\p classes, \\C, \\Q..\\E, backreferences, or case-insensitive\n" ++
                "non-ASCII text)\n",
            .{},
        ),
        error.RegexTooBig => diagnosticPrint("zpq query: regular expression is too large\n", .{}),
        error.UnknownAggFunc => diagnosticPrint("zpq query: unknown aggregate function in expression\n", .{}),
        error.WrongArity => diagnosticPrint("zpq query: wrong number of arguments for function\n", .{}),
        error.BadAggArg => diagnosticPrint("zpq query: invalid argument for aggregate function\n", .{}),
        error.ExpectedLParen => diagnosticPrint("zpq query: expected '(' in expression\n", .{}),
        error.ExpectedRParen => diagnosticPrint("zpq query: expected ')' in expression\n", .{}),
        error.ExpressionTooDeep => diagnosticPrint(
            "zpq query: expression nests too deeply (limit {d}). Each nesting level\n" ++
                "materializes another full intermediate column, so very deep expressions\n" ++
                "can exhaust memory; split the expression or precompute part of it.\n",
            .{zpq.core.expr.parser.MAX_EXPR_DEPTH},
        ),
        error.Unsigned64Operand => diagnosticPrint(
            "zpq query: arithmetic and functions over a UINT64 column are not\n" ++
                "supported (values >= 2^63 do not fit the signed 64-bit expression\n" ++
                "type). Select, filter, group by or aggregate the column directly.\n",
            .{},
        ),
        error.ExpectedIdentifier => diagnosticPrint("zpq query: expected column identifier in expression\n", .{}),
        error.ExpectedWhere => diagnosticPrint("zpq query: expected WHERE keyword in expression\n", .{}),
        error.ExpectedAggFunc => diagnosticPrint("zpq query: expected aggregate function\n", .{}),
        error.StarOnlyValidInCount => diagnosticPrint("zpq query: '*' is only valid inside count(*)\n", .{}),
        error.TrailingTokens => diagnosticPrint("zpq query: trailing tokens after expression\n", .{}),
        error.GroupKeyAliasRequired => diagnosticPrint("zpq query: non-trivial GROUP BY key requires AS alias\n", .{}),
        error.BadGroupKey => diagnosticPrint("zpq query: corrupted GROUP BY key framing\n", .{}),
        error.DuplicateBuildKey => diagnosticPrint(
            "zpq query: '{s}' holds a key of {s} twice: this build joins N:1 only\n",
            .{ diag.input orelse "the build", diag.column.get() },
        ),
        error.JoinNonUnique => diagnosticPrint(
            "zpq query: join lookup keys are not unique after re-rooting; a many-to-many join takes inner joins of local files, with no subquery beside them\n",
            .{},
        ),
        error.JoinBuildExceedsBudget => diagnosticPrint(
            "zpq query: the join's build of '{s}' on {s} does not fit --max-memory\n",
            .{ diag.input orelse "the build", diag.column.get() },
        ),
        error.JoinNotLocal => diagnosticPrint(
            "zpq query: a join reads local Parquet files in this release, not {s}\n",
            .{diag.input orelse "S3"},
        ),
        error.UnsupportedJoin => if (diag.detail != .refused)
            diagnosticPrint("zpq query: this form of join isn't supported\n", .{}),
        error.JoinTooManyTables => diagnosticPrint(
            "zpq query: a join reads at most {d} tables\n",
            .{zpq.core.limits.default.join_tables},
        ),
        error.JoinKeyNotFound => diagnosticPrint(
            "zpq query: a join needs one key equality between its tables; expression join keys are not supported\n",
            .{},
        ),
        error.JoinMultiFileBuild => diagnosticPrint(
            "zpq query: a glob table can only be the scanned side of a join, not a lookup build\n",
            .{},
        ),
        error.UsingJoinNotSupported => diagnosticPrint(
            "zpq query: JOIN USING supports one column between two tables in this release\n",
            .{},
        ),
        error.JoinResidualNotSupported => diagnosticPrint(
            "zpq query: a join condition reads both tables beyond its one key equality\n",
            .{},
        ),
        error.LeftJoinOn => diagnosticPrint(
            "zpq query: a LEFT JOIN's ON is one key equality with the largest table the joins keep, and conditions on its own table\n",
            .{},
        ),
        error.LeftJoinWhere => diagnosticPrint(
            "zpq query: a condition outside a LEFT JOIN's ON reads its table; this release reads it only in SELECT, GROUP BY and ORDER BY\n",
            .{},
        ),
        error.AmbiguousJoinColumn => diagnosticPrint("zpq query: a column name is in both tables of the join; qualify it\n", .{}),
        error.JoinColumnsShareName => diagnosticPrint(
            "zpq query: two tables of the join have a column of one name the query reads\n" ++
                "  (a self join's a.w < b.w); a join carries one column per name in this release\n",
            .{},
        ),
        error.JoinRowsNotSupported => diagnosticPrint("zpq query: a join or an IN (SELECT ...) must aggregate (or GROUP BY) in this release\n", .{}),
        error.SubqueryLimitNotSupported => diagnosticPrint(
            "zpq query: an IN (SELECT ...) with LIMIT or OFFSET is not supported in this release\n",
            .{},
        ),
        error.CorrelatedSubqueryNotSupported => diagnosticPrint(
            "zpq query: an IN (SELECT ...) that reads the outer query (a correlated subquery) is not supported in this release\n",
            .{},
        ),
        error.ExistsSubquery => diagnosticPrint(
            "zpq query: [NOT] EXISTS takes (SELECT ... FROM one table WHERE its_column = outer_alias.column AND\n" ++
                "  conditions on its own table): key equalities with one table of the outer query, each outer column\n" ++
                "  qualified, and no aggregate, GROUP BY, HAVING or LIMIT\n",
            .{},
        ),
        error.JoinColumnNeedsAlias => diagnosticPrint(
            "zpq query: a select item computes over a column whose name another table of the join has too;\n" ++
                "  name the item with AS\n",
            .{},
        ),
        error.JoinNestedColumn => diagnosticPrint(
            "zpq query: a join or an IN (SELECT ...) does not read a struct's field by a three-part name (t.s.v) in this release\n",
            .{},
        ),
        error.JoinRowsShape => diagnosticPrint(
            "zpq query: the rows of a join name their columns: SELECT * is not supported in this one, and an expression needs AS\n",
            .{},
        ),
        error.JoinRowsFloat => diagnosticPrint(
            "zpq query: the rows of a join do not show a FLOAT or DOUBLE column in this release ({s}):\n" ++
                "  that needs rows grouped by a float's exact bits. Aggregate it, CAST it to a DECIMAL, or leave it out\n",
            .{diag.column.get()},
        ),
        error.JoinRowsExceedBudget => diagnosticPrint(
            "zpq query: the rows of a join are held in memory in this release, and these do not fit --max-memory;\n" ++
                "  add a filter or a LIMIT, or aggregate\n",
            .{},
        ),
        error.JoinKeyType => diagnosticPrint(
            "zpq query: the join's key {s} is not an integer, DATE, TIME or TIMESTAMP column stored as INT32 or INT64,\n" ++
                "  nor a string\n",
            .{diag.column.get()},
        ),
        error.JoinKeyRange => diagnosticPrint(
            "zpq query: the join's key columns in '{s}' span more values together than fit 63 bits\n",
            .{diag.input orelse "the build"},
        ),
        error.JoinNotInComposite => diagnosticPrint(
            "zpq query: NOT IN over more than one key column is not supported; NOT EXISTS is\n",
            .{},
        ),
        error.JoinPayloadType => diagnosticPrint(
            "zpq query: a column the query reads from '{s}' holds NULLs or a type a join does not carry in this release\n",
            .{diag.input orelse "the build"},
        ),
        error.JoinIntervalUse => diagnosticPrint(
            "zpq query: this join can show the INTERVAL column {s}, count it and test it for NULL, but not compare, sort,\n" ++
                "  group or compute with it, nor hand it to an outer query\n",
            .{diag.column.get()},
        ),
        error.JoinBytesUse => diagnosticPrint(
            "zpq query: this join can't compute with the UUID or fixed-length binary column {s}, nor hand it to an outer\n" ++
                "  query; it can show, compare, sort, group and count it\n",
            .{diag.column.get()},
        ),
        error.JoinKeyTypeMismatch => switch (diag.detail) {
            .type_mismatch => |m| diagnosticPrint("zpq query: the join compares {s} with a key of another SQL type, `{s}`:\n  {s}\n", .{
                diag.column.get(),
                m.what.get(),
                if (m.hint.len > 0) m.hint else "CAST one of them to the type of the other",
            }),
            else => diagnosticPrint(
                "zpq query: the join compares {s} with a key of another SQL type; a join's keys must share one\n",
                .{diag.column.get()},
            ),
        },
        error.WindowTimestampDefault => diagnosticPrint("zpq query: LAG and LEAD on TIMESTAMP (including Parquet INT96) require a NULL default\n", .{}),
        error.WindowDefaultType => diagnosticPrint("zpq query: the default of lag / lead does not fit the type of its column\n", .{}),
        error.WindowSumOverflow => diagnosticPrint("zpq query: a window SUM is out of range for its result type\n", .{}),
        error.WindowRangeOverflow => diagnosticPrint(
            "zpq query: an ORDER BY key plus its RANGE offset leaves the key's type\n" ++
                "  (38 digits for a DECIMAL, the range of the days a DATE holds)\n",
            .{},
        ),
        error.WindowRangeCast => diagnosticPrint(
            "zpq query: an ORDER BY key or its RANGE offset needs more than 38 digits once\n" ++
                "  both are at one scale (DuckDB's Conversion Error)\n",
            .{},
        ),
        error.WindowRangeOffset => diagnosticPrint(
            "zpq query: a RANGE offset reaches the wrong way from the ORDER BY key\n" ++
                "  (DuckDB's Invalid RANGE PRECEDING value)\n",
            .{},
        ),
        error.WindowRangeKey => diagnosticPrint(
            "zpq query: a RANGE offset needs one ORDER BY key whose type it reaches\n" ++
                "  (an integer, DECIMAL, DOUBLE, DATE or TIMESTAMP), and an offset that key\n" ++
                "  takes: a number, or an INTERVAL on a DATE or TIMESTAMP\n",
            .{},
        ),
        error.WindowColumnType => diagnosticPrint("zpq query: a column of a window query has a type zpq does not carry through a window (nested, INT96, INTERVAL)\n", .{}),
        error.WindowTooManyRows => diagnosticPrint("zpq query: a window over more than 4294967294 rows is not supported\n", .{}),
        error.WindowArgumentType => diagnosticPrint("zpq query: this window function does not take that type (SUM and AVG take signed integers, DECIMAL, FLOAT and DOUBLE; TIMESTAMP, including INT96, is unsupported)\n", .{}),
        error.ForcedRowSortUnsupported => diagnosticPrint("zpq query: forced row sort cannot serve this query\n", .{}),
        error.ExceededMemoryBudget => {
            diagnosticPrint("zpq query: the query needs more memory than --max-memory allows\n", .{});
            if (diag.detail == .memory) diagnosticPrint("  {f}\n", .{diag.detail.memory});
        },
        error.DecodeExceededBudget => diagnosticPrint("zpq query: column decode exceeded --max-memory budget\n", .{}),
        error.NullableNotSupported => diagnosticPrint(
            "zpq query: nullable values are not supported in this expression\n",
            .{},
        ),
        error.IntegerOverflowAdd => diagnosticPrint("zpq query: integer overflow in +\n", .{}),
        error.IntegerOverflowSub => diagnosticPrint("zpq query: integer overflow in -\n", .{}),
        error.IntegerOverflowMul => diagnosticPrint("zpq query: integer overflow in *\n", .{}),
        error.IntegerOverflowDiv => diagnosticPrint("zpq query: integer overflow in /\n", .{}),
        error.DecimalOverflow => diagnosticPrint(
            "zpq query: a DECIMAL value needs more digits than its type holds (at\n" ++
                "most 38): a result, or an operand of + or - brought to their common\n" ++
                "type; zpq stops rather than return a rounded or wrapped value\n",
            .{},
        ),
        error.AvgDecimalOverflow => diagnosticPrint(
            "zpq query: an expression over avg() of a DECIMAL needs more digits than its type holds (at\n" ++
                "most 38); avg() answers its input's type widened by up to four digits. Average a DOUBLE\n" ++
                "(avg(CAST(x AS DOUBLE))) or a DECIMAL of fewer digits (avg(CAST(x AS DECIMAL(p, s))))\n",
            .{},
        ),
        error.AvgDecimalScaleTooLarge => diagnosticPrint(
            "zpq query: a DECIMAL product over avg() would have more than 38 digits after the point;\n" ++
                "average a DOUBLE (avg(CAST(x AS DOUBLE))) or a DECIMAL of fewer digits\n" ++
                "(avg(CAST(x AS DECIMAL(p, s)))), or divide by 1.0 to compute it as a DOUBLE\n",
            .{},
        ),
        error.TooLarge => diagnosticPrint(
            "zpq query: the output would hold a value, record or footer larger\n" ++
                "than Parquet can describe (a page holds at most 2 GiB)\n",
            .{},
        ),
        error.TruncatedPage => diagnosticPrint("zpq query: {s}\n", .{failureMessage(err)}),
        error.NoSpaceLeft, error.OutOfMemory, error.NoScratchDir => diagnosticPrint("zpq query: {s}\n", .{failureMessage(err)}),
        error.SqlParseError => diagnosticPrint("zpq query: invalid SQL\n", .{}),
        error.RowGroupTooLarge => diagnosticPrint(
            "zpq query: a row group needs more memory to decode than --max-memory\n" ++
                "allows, even one aggregate or slice of rows at a time; raise\n" ++
                "--max-memory or rewrite the file with smaller row groups\n",
            .{},
        ),
        error.IntegerOverflowRound => diagnosticPrint("zpq query: integer overflow in round\n", .{}),
        error.IntegerOverflowAbs => diagnosticPrint("zpq query: integer overflow in abs\n", .{}),
        error.ConversionOutOfRange => diagnosticPrint("zpq query: a CAST value does not fit the type it casts to\n", .{}),
        error.FloatArithmeticComparison => diagnosticPrint(
            "zpq query: a WHERE comparison of FLOAT arithmetic is not supported in this release: SQL rounds each\n" ++
                "step to FLOAT, and zpq computes in DOUBLE; CAST the FLOAT column to DOUBLE to compare in DOUBLE\n",
            .{},
        ),
        error.ComparisonValueOutOfRange => diagnosticPrint(
            "zpq query: a value in a WHERE comparison does not fit the DECIMAL type both sides convert to\n",
            .{},
        ),
        error.ConversionInvalid => diagnosticPrint(
            "zpq query: a text that has to be a number isn't one, or doesn't fit its type;\n" ++
                "  quote the number to compare as text ('5'), or use TRY_CAST to get NULL\n",
            .{},
        ),
        error.DecodeInvalidUtf8 => diagnosticPrint("zpq query: decode() input is not valid UTF-8\n", .{}),
        error.InsufficientPadding => diagnosticPrint("zpq query: lpad/rpad needs padding and its pad text is empty\n", .{}),
        error.PostAggTypeUnknown => diagnosticPrint(
            "zpq query: arithmetic on the min or max of an expression or of a FLOAT column is not supported: its\n" ++
                "SQL type is not one zpq resolves. Use a column of another type, or sum() the expression\n",
            .{},
        ),
        error.DecimalScaleTooLarge => diagnosticPrint(
            "zpq query: a DECIMAL product would have more than 38 digits after the\n" ++
                "point; cast an operand to DOUBLE (divide by 1.0) to compute it inexactly\n",
            .{},
        ),
        error.InvalidDecimalType => diagnosticPrint(
            "zpq query: a DECIMAL column declares a precision/scale no DECIMAL can\n" ++
                "have (precision 1..38, scale 0..precision)\n",
            .{},
        ),
        error.NestedNotSupported => diagnosticPrint(
            "zpq query: nested columns are not supported in GROUP BY keys\n",
            .{},
        ),
        error.DivisionByZero => diagnosticPrint("zpq query: division by zero\n", .{}),
        error.LengthsOnlyColumn => diagnosticPrint(
            "zpq query: a string function read a column decoded to its lengths only; this is a zpq\n" ++
                "fault, not the query's: please report it with the query (LengthsOnlyColumn)\n",
            .{},
        ),
        error.UnbalancedParentheses => diagnosticPrint("zpq query: unbalanced parentheses in filter\n", .{}),
        error.UnsupportedCase => diagnosticPrint(
            "zpq query: CASE takes the searched form (CASE WHEN cond THEN v ... END) or a column and\n" ++
                "literals (CASE c WHEN 1 THEN v ... END), with branches of one common type (DECIMAL\n" ++
                "branches of one DECIMAL type)\n",
            .{},
        ),
        error.HavingTypeMismatch => diagnosticPrint(
            "zpq query: HAVING compares a result with a value of another type: a number compares with numbers, text with\n" ++
                "text, and a date or time with one of its own type and unit, as in max(ts) > TIMESTAMP '2024-01-31 12:00:00'\n" ++
                "or max(CAST(d AS TIMESTAMP)) = max(ts); for a TIME, count the rows instead:\n" ++
                "count(*) FILTER (WHERE t > '12:00:00') > 0\n",
            .{},
        ),
        error.FilterTooDeep => diagnosticPrint(
            "zpq query: filter parentheses nest too deeply (limit {d})\n",
            .{zpq.core.filter.parser.MAX_GROUP_DEPTH},
        ),
        error.PostAggregateTooDeep => diagnosticPrint(
            "zpq query: arithmetic over aggregates nests too deeply (limit {d})\n",
            .{zpq.core.limits.default.post_aggregate_depth},
        ),
        error.BadOperator => diagnosticPrint("zpq query: invalid operator in filter\n", .{}),
        error.BadValue => diagnosticPrint("zpq query: invalid value in filter\n", .{}),
        error.IlikePatternNotAscii => diagnosticPrint(
            "zpq query: ILIKE folds ASCII letters only, and the pattern for `{s}` has another character\n",
            .{diag.column.get()},
        ),
        error.TypedLiteralColumn => diagnosticPrint(
            "zpq query: a DATE, TIMESTAMP or DECIMAL literal compares with a column of its own kind, and `{s}` is not one\n",
            .{diag.column.get()},
        ),
        error.TemporalOutOfRange => diagnosticPrint(
            "zpq query: the DATE or TIMESTAMP literal does not convert to `{s}`'s timestamp type (TIMESTAMP reaches\n" ++
                "year 294247, TIMESTAMP_NS year 2262), so it compares with no value\n",
            .{diag.column.get()},
        ),
        error.UnsupportedType => diagnosticPrint("zpq query: unsupported type in filter\n", .{}),
        error.BloomFilterUnsupportedColumn => diagnosticPrint(
            "zpq query: --bloom-filter cannot apply to `{s}`: BOOLEAN, INT96, repeated (LIST/MAP)\n" ++
                "  and FIXED_LEN_BYTE_ARRAY DECIMAL columns take no Bloom filter\n",
            .{diag.column.get()},
        ),
        error.BloomFilterNeedsRows => diagnosticPrint(
            "zpq query: --bloom-filter applies to written rows, not to an aggregate\n",
            .{},
        ),
        else => switch (diag.detail) {
            .refused, .unsupported => {}, // `printDetail` has said it in a sentence
            else => if (diag.input) |in| {
                const name = zpq.core.remote_url.stripQuery(in);
                diagnosticPrint("zpq query: {s} (input file {s})\n", .{ @errorName(err), name });
            } else diagnosticPrint("zpq query: {s}\n", .{@errorName(err)}),
        },
    }
}

/// A column chunk that failed to decode, by where (`Diag.detail.decode`) and why, the error's name last for a script.
fn querySetupError(err: anyerror, diag: *const Diag) bool {
    switch (err) {
        // RollbackFailed: UPDATE printed where the files are.
        // QueryTooDeep: the parse printed what nests too deeply and the limit.
        error.BadArgs, error.NoMatches, error.SqlNotCompiledIn, error.RollbackFailed, error.QueryTooDeep => {},
        error.BadSetting => {}, // `Diag.detail` says which
        error.NoInputs => diagnosticPrint("zpq query: no input files specified\n", .{}),
        error.NoFiles => if (cleanInput(diag)) |pattern| {
            if (zpq.core.remote_url.isGsUrl(pattern))
                printGsUnsupported(pattern)
            else
                diagnosticPrint("zpq query: no files matched: {s}\n", .{pattern});
        } else diagnosticPrint("zpq query: no input files specified\n", .{}),
        error.InputOutputSame => diagnosticPrint("zpq query: input and output must be different files\n", .{}),
        error.OutputNotRegular => diagnosticPrint("zpq query: output must be a regular file\n", .{}),
        error.Unsigned64OutOfRange => diagnosticPrint(
            "zpq query: an unsigned 64-bit value of 2^63 or more cannot be used in\n" ++
                "  integer arithmetic; mix in a float (e.g. `col * 1.0`) to compute in DOUBLE\n",
            .{},
        ),
        error.DuplicateOutputColumn => diagnosticPrint(
            "zpq query: output column `{s}` is defined more than once;\n" ++
                "  give each output column (aggregate, GROUP BY key or select item) a distinct name\n",
            .{diag.column.get()},
        ),
        error.AmbiguousOutputColumn => diagnosticPrint(
            "zpq query: output column `{s}` names both a GROUP BY key\n" ++
                "  and an aggregate; rename the aggregate alias\n",
            .{diag.column.get()},
        ),
        error.EmptyAggregate => diagnosticPrint("zpq query: empty aggregate expression\n", .{}),
        error.EmptyColumnList => diagnosticPrint("zpq query: --columns names no column\n", .{}),
        error.AggregateMutexWithSelect => diagnosticPrint(
            "zpq query: aggregate functions are mutually exclusive with --select / --columns\n",
            .{},
        ),
        error.MissingOutputOrAggregate => diagnosticPrint("zpq query: missing --output or --aggregate\n", .{}),
        error.SelectAliasRequired => diagnosticPrint("zpq query: a computed select item needs an alias (AS name)\n", .{}),
        error.SchemaMismatch => diagnosticPrint("zpq query: schema mismatch across inputs\n", .{}),
        error.StatisticsMismatch => diagnosticPrint(
            "zpq query: a join key lies outside the bounds that its file's footer gives; --scan-all uses no statistics\n",
            .{},
        ),
        error.InvalidUtf8 => diagnosticPrint(
            "zpq query: column `{s}` holds a STRING value that is not valid UTF-8;\n" ++
                "  the file is invalid (a STRING, ENUM or JSON column must be UTF-8)\n",
            .{diag.column.get()},
        ),
        error.InvalidBinaryValue => diagnosticPrint(
            "zpq query: column `{s}` holds a UUID or INTERVAL value of the wrong width;\n" ++
                "  the file is invalid (UUID is 16 bytes, INTERVAL 12)\n",
            .{diag.column.get()},
        ),
        error.InvalidTimeValue => switch (diag.detail) {
            .invalid_time => |t| diagnosticPrint(
                "zpq query: column `{s}` holds TIME value {d}, outside 00:00:00..24:00:00;\n" ++
                    "  the file is invalid\n",
                .{ diag.column.get(), t.value },
            ),
            else => diagnosticPrint(
                "zpq query: column `{s}` holds a TIME value outside 00:00:00..24:00:00;\n" ++
                    "  the file is invalid\n",
                .{diag.column.get()},
            ),
        },
        error.NestedRowOutputNotSupported => if (diag.column.len > 0) diagnosticPrint(
            "zpq query: column `{s}` is repeated\n" ++
                "  (in a LIST or MAP, or a legacy REPEATED field); row output does not\n" ++
                "  support repeated columns yet\n",
            .{diag.column.get()},
        ) else diagnosticPrint(
            "zpq query: repeated columns (LIST, MAP or legacy REPEATED) are not\n" ++
                "  supported in row output yet\n",
            .{},
        ),
        error.NestedFilterNotSupported => diagnosticPrint(
            "zpq query: filter column `{s}` is repeated\n" ++
                "  (in a LIST or MAP, or a legacy REPEATED field); filtering on list\n" ++
                "  elements is not supported\n",
            .{diag.column.get()},
        ),
        error.NestedAggregateNotSupported => diagnosticPrint(
            "zpq query: aggregate argument column `{s}` is repeated\n" ++
                "  (in a LIST or MAP, or a legacy REPEATED field); aggregating list\n" ++
                "  elements is not supported\n",
            .{diag.column.get()},
        ),
        error.NestedGroupKeyNotSupported => diagnosticPrint(
            "zpq query: GROUP BY key column `{s}` is repeated\n" ++
                "  (in a LIST or MAP, or a legacy REPEATED field); grouping by list\n" ++
                "  elements is not supported\n",
            .{diag.column.get()},
        ),
        error.UnlabelledColumn => diagnosticPrint(
            "zpq query: nested column {s} has no output name of its own:\n" ++
                "  a top-level column is named like it; name it with --select and AS\n",
            .{diag.column.get()},
        ),
        error.NestedReencodeNotSupported => diagnosticPrint(
            "zpq query: nested re-encoding is not supported yet\n",
            .{},
        ),
        error.INT96ReencodeNotSupported => diagnosticPrint("zpq query: INT96 re-encoding is not supported yet\n", .{}),
        error.LevelOutOfRange => diagnosticPrint(
            "zpq query: a page holds a repetition or definition level past its\n" ++
                "  column's maximum (corrupt file)\n",
            .{},
        ),
        error.IntOutOfRange => diagnosticPrint(
            "zpq query: a page holds a value past its column's 8- or 16-bit integer\n" ++
                "  type (corrupt file)\n",
            .{},
        ),
        error.InputChanged, error.SourceChanged => if (diag.input) |path| diagnosticPrint(
            "zpq query: input '{s}' changed or its generation could not be verified while reading it\n",
            .{path},
        ) else diagnosticPrint(
            "zpq query: an input file was truncated or rewritten while the query read it\n",
            .{},
        ),
        error.Int96OutOfRange => diagnosticPrint(
            "zpq query: an INT96 timestamp outside 1677-2262 cannot be written as\n" ++
                "  64-bit nanoseconds\n",
            .{},
        ),
        error.Int96CastDateOutOfRange => diagnosticPrint("zpq query: CAST(INT96 AS DATE) is outside the DATE range\n", .{}),
        error.Int96CastTimestampOutOfRange,
        error.Int96CastVarcharOutOfRange,
        error.Int96DateTruncOutOfRange,
        error.Int96DatePartOutOfRange,
        error.Int96StrftimeOutOfRange,
        error.Int96DateDiffOutOfRange,
        error.Int96DateNameOutOfRange,
        error.Int96EpochOutOfRange,
        => diagnosticPrint("zpq query: {s} has an INT96 instant outside the TIMESTAMP range\n", .{switch (err) {
            error.Int96CastTimestampOutOfRange => "CAST AS TIMESTAMP",
            error.Int96CastVarcharOutOfRange => "CAST AS VARCHAR",
            error.Int96DateTruncOutOfRange => "date_trunc",
            error.Int96DatePartOutOfRange => "date_part (EXTRACT)",
            error.Int96StrftimeOutOfRange => "strftime",
            error.Int96DateDiffOutOfRange => "date_diff",
            error.Int96DateNameOutOfRange => "dayname, monthname or last_day",
            error.Int96EpochOutOfRange => "epoch, epoch_us or epoch_ms",
            else => unreachable,
        }}),
        error.Int96EpochNsOutOfRange => diagnosticPrint("zpq query: epoch_ns(INT96) is outside the BIGINT range\n", .{}),
        error.UnsupportedDecimalPrecision => diagnosticPrint(
            "zpq query: column `{s}` has unsupported decimal precision (> 38)\n",
            .{diag.column.get()},
        ),
        error.DecimalValueExceedsPrecision => diagnosticPrint(
            "zpq query: column `{s}` has a decimal value exceeding its declared precision\n",
            .{diag.column.get()},
        ),
        error.UnsupportedLogicalTypeReencode => diagnosticPrint(
            "zpq query: cannot preserve the logical annotation while changing its physical type\n",
            .{},
        ),
        error.FooterSchemaChunkMismatch => diagnosticPrint("zpq query: footer schema chunk mismatch\n", .{}),
        error.CrossBucketNotSupported => diagnosticPrint("zpq query: cross-bucket queries are not supported\n", .{}),
        error.BadS3Url => if (cleanInput(diag)) |in| {
            if (zpq.core.remote_url.isAzureUrl(in)) {
                printAzureInvalidUrl(in);
            } else if (zpq.core.remote_url.isGsUrl(in)) {
                printGsUnsupported(in);
            } else return false;
        } else return false,
        error.BadInputUrl => if (cleanInput(diag)) |in| {
            if (zpq.core.remote_url.isAzureUrl(in))
                printAzureInvalidUrl(in)
            else if (zpq.core.remote_url.isGsUrl(in))
                printGsUnsupported(in)
            else
                diagnosticPrint("zpq query: invalid input S3 URL\n", .{});
        } else diagnosticPrint("zpq query: invalid input S3 URL\n", .{}),
        error.BadOutputUrl => if (cleanInput(diag)) |in| {
            if (zpq.core.remote_url.isAzureUrl(in))
                printAzureInvalidUrl(in)
            else if (zpq.core.remote_url.isGsUrl(in))
                printGsUnsupported(in)
            else
                diagnosticPrint("zpq query: invalid output S3 URL\n", .{});
        } else diagnosticPrint("zpq query: invalid output S3 URL\n", .{}),
        error.DamagedAzureSas => if (diag.input) |in| diagnosticPrint(
            "zpq query: damaged Azure SAS query on {s} (the signature looks incomplete or contains unencoded characters)\n",
            .{zpq.core.remote_url.stripQuery(in)},
        ) else diagnosticPrint(
            "zpq query: damaged Azure SAS query (the signature looks incomplete or contains unencoded characters)\n",
            .{},
        ),
        error.NoCredentials => diagnosticPrint("zpq query: {s}\n", .{failureMessage(err)}),
        error.NoRegion => diagnosticPrint("zpq query: no S3 region; set AWS_REGION (or S3_REGION)\n", .{}),
        error.BadResponse => diagnosticPrint("zpq query: bad S3 HTTP response\n", .{}),
        error.TailTooSmall => diagnosticPrint("zpq query: file footer metadata tail too small\n", .{}),
        error.EncryptedFile => if (diag.input) |in| diagnosticPrint(
            "zpq query: input file {s}\n" ++
                "  is encrypted Parquet; zpq does not decrypt, so it neither reads nor\n" ++
                "  copies encrypted files\n",
            .{in},
        ) else diagnosticPrint(
            "zpq query: an input file is encrypted Parquet; zpq does not decrypt,\n" ++
                "  so it neither reads nor copies encrypted files\n",
            .{},
        ),
        error.ExternalColumnChunk => if (diag.input) |in| diagnosticPrint(
            "zpq query: input file {s}\n" ++
                "  keeps column data in another file (ColumnChunk.file_path); zpq\n" ++
                "  reads only self-contained files and never follows such a path\n",
            .{in},
        ) else diagnosticPrint(
            "zpq query: an input file keeps column data in another file\n" ++
                "  (ColumnChunk.file_path); zpq reads only self-contained files\n",
            .{},
        ),
        error.NotParquet, error.BadMagic => if (diag.input) |in| diagnosticPrint(
            "zpq query: input file {s} is not a valid Parquet file ({s})\n",
            .{ in, causeName(diag) },
        ) else diagnosticPrint("zpq query: input file is not a valid Parquet file\n", .{}),
        error.AggSumOverflow => diagnosticPrint("zpq query: aggregate sum overflowed integer limits\n", .{}),
        error.AggIntTooWide => diagnosticPrint(
            "zpq query: a SUM over integers exceeds INT64 (AggIntTooWide), the type of its typed output;\n" ++
                "use SUM(CAST(x AS DECIMAL(38,0))) for a wider result.\n",
            .{},
        ),
        error.OpenFailed => if (cleanInput(diag)) |in| {
            if (zpq.core.remote_url.isGsUrl(in))
                printGsUnsupported(in)
            else if (diag.cause != null and diag.cause.? == error.FileNotFound)
                diagnosticPrint("zpq query: {s}: {s}\n", .{ in, failureMessage(error.FileNotFound) })
            else
                diagnosticPrint("zpq query: failed to open input file {s} ({s})\n", .{ in, causeName(diag) });
        } else diagnosticPrint("zpq query: failed to open input file\n", .{}),
        error.EmptyFile => if (diag.input) |in|
            diagnosticPrint("zpq query: input file {s} is empty\n", .{zpq.core.remote_url.stripQuery(in)})
        else
            diagnosticPrint("zpq query: input file is empty\n", .{}),
        error.PathTooLong => if (diag.input) |in|
            diagnosticPrint("zpq query: input file path {s} too long\n", .{zpq.core.remote_url.stripQuery(in)})
        else
            diagnosticPrint("zpq query: input file path too long\n", .{}),
        error.RowGroupOutOfRange => if (cleanInput(diag)) |in|
            diagnosticPrint("zpq query: row group range is past the end of {s}\n", .{in})
        else
            diagnosticPrint("zpq query: row group range is past the end of the input\n", .{}),
        else => return false,
    }
    return true;
}

fn decodeError(err: anyerror, diag: *const Diag) void {
    const at = diag.detail.decode;
    const input = zpq.core.remote_url.stripQuery(at.input);
    var page_buf: [24]u8 = undefined;
    const page = if (at.page) |p| std.fmt.bufPrint(&page_buf, ", page {d}", .{p}) catch "" else "";
    if (err == error.UnsupportedEncoding) if (at.encoding) |encoding| {
        const name = std.enums.tagName(zpq.core.schema.Encoding, encoding) orelse "UNKNOWN";
        diagnosticPrint("zpq query: cannot decode input file {s}\n" ++
            "  row group {d}, column `{s}`{s}:\n" ++
            "  unsupported encoding {s} (id {d}) (UnsupportedEncoding)\n", .{
            input, at.row_group, at.column.get(), page, name, @backingInt(encoding),
        });
        return;
    };
    if (at.value) |value| {
        const why: ?[]const u8 = if (err == error.IntegerNotDouble)
            "  and a DOUBLE cannot hold it exactly;\n" ++
                "  its files store integers and DOUBLEs, which one query reads as DOUBLE: read each file in its own\n "
        else if (err == error.IntegerNotBigint)
            "  which is past the BIGINT maximum;\n" ++
                "  its files store signed integers and UBIGINTs, which one query reads as BIGINT: read each file\n" ++
                "  in its own"
        else
            null;
        if (why) |text| return diagnosticPrint("zpq query: column `{s}` holds {d} in {s} (row group {d}),\n{s}" ++
            " SELECT, CAST the column to one type, and combine them with UNION ALL ({s})\n", .{
            at.column.get(), value, input, at.row_group, text, @errorName(err),
        });
    }
    diagnosticPrint("zpq query: cannot decode input file {s}\n  row group {d}, column `{s}`{s}:\n  {s} ({s})\n", .{
        input, at.row_group, at.column.get(), page, decodeCause(err), @errorName(err),
    });
}

fn decodeCause(err: anyerror) []const u8 {
    const causes = [_]struct { []const u8, []const u8 }{
        .{ "UnexpectedPage", "the page's encoded data is invalid" },
        .{ "DictionaryMissing", "a dictionary-encoded page has no dictionary page" },
        .{ "UnexpectedDictionaryPage", "a second dictionary page, or one after a data page" },
        .{ "ShortDecode", "a page holds fewer values than its header declares" },
        .{ "DefLevelsMismatch", "the definition levels disagree with the value count" },
        .{ "BadPageHeader", "the page header cannot be parsed" },
        .{ "BadPageCount", "the page header's value, null or row count is invalid" },
        .{ "DecompressionFailed", "the page does not decompress with the chunk's codec" },
        .{ "SizeMismatch", "the page decompresses to another size than its header says" },
        .{ "NegativeSize", "the page header declares a negative size" },
        .{ "MissingChunkBytes", "the column chunk lies outside the file" },
        .{ "UnexpectedEndOfChunk", "the column chunk ends inside a page" },
        .{ "LevelOutOfRange", "a level is past the column's maximum" },
        .{ "IntOutOfRange", "a value is past the column's 8- or 16-bit integer type" },
        .{ "PageLargerThanChunk", "the pages inflate past the chunk's size in the footer" },
        .{ "UnsupportedEncoding", "the page uses an encoding zpq does not read" },
        .{ "UnsupportedPageType", "the chunk holds a page type zpq does not read" },
        .{ "PageValueCountExceedsChunk", "a page claims more values than the chunk holds" },
        .{ "DictionaryLargerThanPage", "the dictionary claims more entries than its page holds" },
        .{ "UnsupportedCodec", "the chunk's compression codec is one zpq cannot decompress" },
        .{ "InvalidColumnOffsets", "the chunk's offsets lie outside the file" },
        .{ "ColumnMetaMissing", "the chunk has no column metadata" },
        .{ "IntegerNotDouble", "an integer that its column's type, DOUBLE, cannot hold exactly" },
        .{ "IntegerNotBigint", "an integer past the maximum of its column's type, BIGINT" },
    };
    for (causes) |c| if (std.mem.eql(u8, c[0], @errorName(err))) return c[1];
    return "the chunk cannot be read";
}

/// The line a failed query's `Diag.detail` adds before the error's own message.
/// A CSV input's refusal: where (line, byte, column) and why, and what to do. False for any other error.
fn csvError(err: anyerror, diag: *const Diag) bool {
    const path = diag.input orelse "the input";
    switch (err) {
        error.CsvMalformed, error.CsvFieldCount, error.CsvTypeChanged, error.CsvPinnedType => {},
        error.CsvQueryNotSupported => {
            diagnosticPrint(
                "zpq query: a CSV input is written to Parquet: zpq query data.csv -o data.parquet,\n" ++
                    "  whole, by column, filtered or with expressions (--filter, --select, or\n" ++
                    "  SELECT a, b + 1 AS c FROM 'data.csv' WHERE ...), or aggregated, with or without\n" ++
                    "  GROUP BY and HAVING; ORDER BY, LIMIT and joins read the Parquet it writes\n",
                .{},
            );
            return true;
        },
        error.CsvJoinNotSupported => {
            diagnosticPrint(
                "zpq query: a join over a CSV input is not supported ({s}); write it to Parquet first\n" ++
                    "  (zpq query data.csv -o data.parquet) and join that\n",
                .{path},
            );
            return true;
        },
        error.CsvOneInput, error.CsvMixedInputs => {
            diagnosticPrint("zpq query: give one CSV input per query, and no other input with it\n", .{});
            return true;
        },
        error.CsvRemoteInput => {
            diagnosticPrint("zpq query: zpq can't read CSV from cloud storage yet; copy the file to a local disk\n", .{});
            return true;
        },
        error.CsvUtf16 => {
            diagnosticPrint("zpq query: {s} is UTF-16 or UTF-32 text; zpq reads UTF-8 CSV\n", .{path});
            return true;
        },
        error.CsvEmpty => {
            diagnosticPrint("zpq query: {s} is empty; a CSV input has at least a header\n", .{path});
            return true;
        },
        else => return false,
    }
    const c = switch (diag.detail) {
        .csv => |c| c,
        else => return false,
    };
    var where_buf: [512]u8 = undefined;
    const where = if (c.has_column)
        std.fmt.bufPrint(&where_buf, "{s} line {d}, byte {d}, column `{s}`", .{ path, c.line, c.byte, diag.column.get() })
    else
        std.fmt.bufPrint(&where_buf, "{s} line {d}, byte {d}", .{ path, c.line, c.byte });
    const at = where catch path;
    switch (err) {
        error.CsvMalformed => diagnosticPrint(
            "zpq query: {s}: {s};\n  zpq reads RFC 4180 CSV (a quote inside a field is doubled), and refuses\n" ++
                "  rather than guess\n",
            .{ at, c.reason },
        ),
        error.CsvFieldCount => diagnosticPrint(
            "zpq query: {s}: the record has {d} fields where the first has {d}\n",
            .{ at, c.got, c.expected },
        ),
        error.CsvTypeChanged => if (c.strict) diagnosticPrint(
            "zpq query: {s}: `{s}` is not a {s}, the type the sample gave the column;\n" ++
                "  without --csv-strict the column widens and the write starts again\n",
            .{ at, c.value.get(), c.type_name.get() },
        ) else diagnosticPrint(
            "zpq query: {s}: `{s}` is not a {s}, the type the sample gave the column;\n" ++
                "  a write to a pipe cannot widen it and start again: write to a file, or give the\n" ++
                "  column's type with --csv-types\n",
            .{ at, c.value.get(), c.type_name.get() },
        ),
        error.CsvPinnedType => diagnosticPrint(
            "zpq query: {s}: `{s}` is not a {s}, the type --csv-types gives the column\n",
            .{ at, c.value.get(), c.type_name.get() },
        ),
        else => unreachable,
    }
    return true;
}

fn printDetail(diag: *const Diag) void {
    const name = diag.column.get();
    switch (diag.detail) {
        .none => {},
        .ambiguous_column => |a| diagnosticPrint(
            "{s}: column `{s}` has a name collision: {s}\n",
            .{ @tagName(a.parser), name, a.hint },
        ),
        .schema_mismatch => |m| diagnosticPrint("schema mismatch: file 0 ({s}) vs file {d} ({s}): '{s}' vs '{s}'\n", .{
            zpq.core.remote_url.stripQuery(m.first_input), m.file, zpq.core.remote_url.stripQuery(diag.input.?), name, m.other.get(),
        }),
        .column_types => |*t| {
            diagnosticPrint("column `{s}` is {s} in {s} but {s} in {s}", .{
                name, t.first_type.get(), zpq.core.remote_url.stripQuery(t.first_input), t.other_type.get(), zpq.core.remote_url.stripQuery(diag.input.?),
            });
            diagnosticPrint("{s}\n", .{switch (t.why) {
                .types => ";\n" ++
                    "  read each file in its own SELECT, CAST the column to one type, and combine them with UNION ALL",
                .too_many_digits => ": one DECIMAL for all files needs more than 38 digits;\n" ++
                    "  read each file in its own SELECT, CAST the column to one type, and combine them with UNION ALL",
                .times => ": one query cannot read both as one type;\n  query the files separately",
                .over_bigint => ": a UBIGINT may hold a value over the BIGINT maximum;\n  query the files separately",
            }});
        },
        .is_operand => diagnosticPrint("filter: only `IS NULL` / `IS NOT NULL` are supported after IS\n", .{}),
        .like_non_string => |l| diagnosticPrint(
            "filter: LIKE applies only to string columns (got {s} for `{s}`)\n",
            .{ l.type_name, name },
        ),
        .non_literal_value => diagnosticPrint(
            "filter: `{s}` can be compared only with a literal (not a column, an\n" ++
                "  expression or LIKE ... ESCAPE)\n",
            .{name},
        ),
        .unsupported_type => |ty| diagnosticPrint("column `{s}` has the type {s}, which can't be read yet\n", .{ name, ty.get() }),
        .unsupported => |what| diagnosticPrint("zpq query: {s} can't be run here yet\n", .{what.get()}),
        .refused => |why| diagnosticPrint("sql: {s}\n", .{why.get()}),
        .setting => |s| diagnosticPrint(
            "zpq query: {s} has to be a whole number from {d} to {d}\n",
            .{ s.name, s.least, s.most },
        ),
        // Printed with the error itself.
        .nested_selected, .type_mismatch, .invalid_time, .memory => {},
        .bare_non_boolean => |b| diagnosticPrint(
            "filter: `{s}` alone is a predicate only if it is BOOLEAN (it is {s}); compare it, e.g. `{s} != 0`\n",
            .{ name, b.type_name, name },
        ),
        // The upload logged it to stderr when it happened.
        .s3_request => {},
        .local_io => |f| diagnosticPrint("local I/O: {s}: {s}, offset {d}, errno {d}\n", .{
            diag.input orelse "(input)", @tagName(f.op), f.offset, f.errno,
        }),
        // Printed with the error itself (`csvError`).
        .csv => {},
        // `decodeError` prints it whole, for a decode error; any other error's message stands alone.
        .decode => {},
    }
}

fn cleanInput(diag: *const Diag) ?[]const u8 {
    const in = diag.input orelse return null;
    return zpq.core.remote_url.stripQuery(in);
}

fn isAzureDiag(diag: *const Diag) bool {
    if (diag.input) |in| if (zpq.core.remote_url.isAzureUrl(in)) return true;
    return diag.detail == .s3_request and diag.detail.s3_request.provider == .azure;
}

fn printAzureInvalidUrl(in: []const u8) void {
    diagnosticPrint(
        "zpq query: invalid Azure URL '{s}';\n" ++
            "  an Azure URL needs an account, a container, and a blob; set\n" ++
            "  AZURE_STORAGE_ACCOUNT or write\n" ++
            "  abfss://<container>@<account>.dfs.core.windows.net/<blob>\n",
        .{zpq.core.remote_url.stripQuery(in)},
    );
}

fn printAzureNoCredentials(diag: *const Diag) void {
    if (cleanInput(diag)) |in| {
        diagnosticPrint(
            "zpq query: Azure credentials are missing for {s};\n" ++
                "  set AZURE_STORAGE_KEY, AZURE_STORAGE_SAS_TOKEN, AZURE_STORAGE_ACCESS_TOKEN,\n" ++
                "  or AZURE_STORAGE_CONNECTION_STRING (or pass a ?sas query on the URL, or set\n" ++
                "  AZURE_STORAGE_ANONYMOUS=1 for a public container)\n",
            .{in},
        );
        return;
    }
    if (diag.detail == .s3_request) {
        const f = diag.detail.s3_request;
        if (f.bucket.len > 0) {
            if (f.key.len > 0) {
                diagnosticPrint(
                    "zpq query: Azure credentials are missing for az://{s}/{s};\n" ++
                        "  set AZURE_STORAGE_KEY, AZURE_STORAGE_SAS_TOKEN, AZURE_STORAGE_ACCESS_TOKEN,\n" ++
                        "  or AZURE_STORAGE_CONNECTION_STRING (or pass a ?sas query on the URL, or set\n" ++
                        "  AZURE_STORAGE_ANONYMOUS=1 for a public container)\n",
                    .{ f.bucket.get(), zpq.core.remote_url.stripQuery(f.key.get()) },
                );
            } else {
                diagnosticPrint(
                    "zpq query: Azure credentials are missing for az://{s};\n" ++
                        "  set AZURE_STORAGE_KEY, AZURE_STORAGE_SAS_TOKEN, AZURE_STORAGE_ACCESS_TOKEN,\n" ++
                        "  or AZURE_STORAGE_CONNECTION_STRING (or pass a ?sas query on the URL, or set\n" ++
                        "  AZURE_STORAGE_ANONYMOUS=1 for a public container)\n",
                    .{f.bucket.get()},
                );
            }
            return;
        }
    }
    diagnosticPrint(
        "zpq query: Azure credentials are missing;\n" ++
            "  set AZURE_STORAGE_KEY, AZURE_STORAGE_SAS_TOKEN, AZURE_STORAGE_ACCESS_TOKEN,\n" ++
            "  or AZURE_STORAGE_CONNECTION_STRING (or pass a ?sas query on the URL, or set\n" ++
            "  AZURE_STORAGE_ANONYMOUS=1 for a public container)\n",
        .{},
    );
}

fn printAzureDnsFailed(diag: *const Diag) void {
    if (cleanInput(diag)) |in| {
        diagnosticPrint(
            "zpq query: could not resolve the Azure storage host for {s} (DnsFailed);\n" ++
                "  check AZURE_STORAGE_ACCOUNT (or the account in the URL) and AZURE_STORAGE_ENDPOINT\n",
            .{in},
        );
    } else {
        diagnosticPrint(
            "zpq query: could not resolve the Azure storage host (DnsFailed);\n" ++
                "  check AZURE_STORAGE_ACCOUNT (or the account in the URL) and AZURE_STORAGE_ENDPOINT\n",
            .{},
        );
    }
}

fn printGsUnsupported(in: []const u8) void {
    diagnosticPrint(
        "zpq query: gs:// URLs are not supported directly ({s}); read Google Cloud Storage\n" ++
            "  through its S3-compatible endpoint using s3://<bucket>/<key> with\n" ++
            "  S3_ENDPOINT_URL=https://storage.googleapis.com, S3_REGION=auto, and HMAC\n" ++
            "  keys in S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY\n",
        .{zpq.core.remote_url.stripQuery(in)},
    );
}

test "frontend: Azure and gs:// first-impression error messages name what to set, keep typed URL, and strip SAS" {
    const Capture = struct {
        var bytes: [4096]u8 = undefined;
        var len: usize = 0;
        fn write(message: []const u8) void {
            const n = @min(message.len, bytes.len - len);
            @memcpy(bytes[len..][0..n], message[0..n]);
            len += n;
        }
        fn run(err: anyerror, diag: *const Diag) []const u8 {
            len = 0;
            queryError(err, diag);
            return bytes[0..len];
        }
    };
    const saved = diagnostic_fn;
    diagnostic_fn = Capture.write;
    defer diagnostic_fn = saved;

    const secret = "TOPSECRET_SAS_MARKER_999";

    // 1. Missing Azure account (BadS3Url / BadOutputUrl) for az://, azure://, abfss://, and SAS-bearing URLs.
    for ([_][]const u8{
        "az://my-container/file.parquet",
        "azure://my-container/file.parquet",
        "abfs://my-container/file.parquet",
        "abfss://my-container/file.parquet",
    }) |url| {
        var d: Diag = .{};
        d.input = url;
        const msg = Capture.run(error.BadS3Url, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "invalid Azure URL '") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, url) != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ACCOUNT") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "abfss://<container>@<account>.dfs.core.windows.net/<blob>") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "BadS3Url") == null);
    }
    {
        var d: Diag = .{};
        d.input = "az://my-container/file.parquet?sv=2022-11-02&sig=" ++ secret;
        const msg = Capture.run(error.BadOutputUrl, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "invalid Azure URL 'az://my-container/file.parquet'") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, secret) == null);
    }

    // 2. Missing Azure credentials (both plain and with a legacy .s3_request carrying .phase = .request).
    {
        var d: Diag = .{};
        d.input = "abfss://c@acct.dfs.core.windows.net/file.parquet";
        d.detail = .{ .s3_request = .{
            .op = .HeadObject,
            .phase = .request,
            .provider = .azure,
            .bucket = .of("c"),
            .key = .of("file.parquet"),
            .err = error.NoCredentials,
        } };
        const msg = Capture.run(error.NoCredentials, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "Azure credentials are missing for abfss://c@acct.dfs.core.windows.net/file.parquet;") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_KEY") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_SAS_TOKEN") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ACCESS_TOKEN") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_CONNECTION_STRING") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ANONYMOUS=1") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "failed after the request was sent") == null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "az://c/file.parquet") == null);
    }
    {
        var d: Diag = .{};
        d.input = "https://acct.blob.core.windows.net/c/file.parquet?sv=2022-11-02&sig=" ++ secret;
        const msg = Capture.run(error.NoCredentials, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "Azure credentials are missing for https://acct.blob.core.windows.net/c/file.parquet;") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, secret) == null);
    }

    // 3. Azure DnsFailed: keeps typed URL, explains what to check, strips SAS.
    {
        var d: Diag = .{};
        d.input = "az://my-container/file.parquet";
        d.detail = .{ .s3_request = .{
            .op = .HeadObject,
            .phase = .connect,
            .provider = .azure,
            .bucket = .of("my-container"),
            .key = .of("file.parquet"),
            .err = error.DnsFailed,
        } };
        const msg = Capture.run(error.DnsFailed, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "could not resolve the Azure storage host for az://my-container/file.parquet (DnsFailed)") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ACCOUNT") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ENDPOINT") != null);
    }
    {
        var d: Diag = .{};
        d.input = "abfss://c@nonexistent.dfs.core.windows.net/file.parquet?sv=2022-11-02&sig=" ++ secret;
        const msg = Capture.run(error.DnsFailed, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "abfss://c@nonexistent.dfs.core.windows.net/file.parquet") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, secret) == null);
    }

    // 4. gs:// URLs: explains S3-compatible endpoint on OpenFailed, FileNotFound, NoFiles, and BadOutputUrl.
    for ([_]anyerror{ error.OpenFailed, error.FileNotFound, error.NoFiles, error.BadOutputUrl }) |err| {
        var d: Diag = .{};
        d.input = "gs://my-bucket/file.parquet";
        d.cause = error.FileNotFound;
        const msg = Capture.run(err, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "gs:// URLs are not supported directly (gs://my-bucket/file.parquet)") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "S3_ENDPOINT_URL=https://storage.googleapis.com") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "S3_REGION=auto") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY") != null);
    }
}

fn causeName(diag: *const Diag) []const u8 {
    return if (diag.cause) |c| @errorName(c) else "unknown";
}

/// Plain paths (no glob char) pass through as a single-element slice.
/// Only `*` is supported as a wildcard, in the basename only — covers
/// the duckdb-style `prefix/*.parquet` shape we want for the demo.
/// The paths returned are in `arena`, a plain one's copy included: callers keep them in maps and diagnostics.
pub fn expandGlob(arena: std.mem.Allocator, io: std.Io, pattern: []const u8, env: std.process.Environ, diag: ?*Diag) ![][]const u8 {
    // Remote URL patterns (s3:// or Azure Blob): plain URLs pass through;
    // globbed URLs go through S3 ListObjectsV2 or Azure List Blobs.
    if (zpq.core.remote_url.isRemoteUrl(pattern)) {
        return expandS3Glob(arena, pattern, env, diag);
    }

    if (std.mem.indexOfScalar(u8, pattern, '*') == null) {
        const single = try arena.alloc([]const u8, 1);
        single[0] = try arena.dupe(u8, pattern);
        return single;
    }

    if (@import("builtin").os.tag == .windows) return expandWindowsGlob(arena, io, pattern);

    const last_slash = std.mem.lastIndexOfScalar(u8, pattern, '/');
    const dir_path: []const u8 = if (last_slash) |i| pattern[0..i] else ".";
    const basename: []const u8 = if (last_slash) |i| pattern[i + 1 ..] else pattern;

    if (std.mem.indexOfScalar(u8, dir_path, '*') != null) {
        diagnosticPrint("zpq query: glob in directory portion not supported: {s}\n", .{zpq.core.remote_url.stripQuery(pattern)});
        return error.BadArgs;
    }

    const names = local_fs.listFiles(arena, io, dir_path) catch |err| {
        if (err == error.OutOfMemory) return err;
        diagnosticPrint("zpq query: cannot open dir {s}\n", .{zpq.core.remote_url.stripQuery(dir_path)});
        return error.OpenFailed;
    };
    var out: std.ArrayList([]const u8) = .empty;
    for (names) |name| {
        if (!matchSimpleGlob(basename, name)) continue;
        const full = if (last_slash != null)
            try std.fs.path.join(arena, &.{ dir_path, name })
        else
            name;
        try out.append(arena, full);
    }
    std.sort.pdq([]const u8, out.items, {}, struct {
        fn lt(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.lt);
    return out.items;
}

fn expandWindowsGlob(arena: std.mem.Allocator, io: std.Io, pattern: []const u8) ![][]const u8 {
    const dir = windowsGlobFolder(pattern) catch |err| {
        diagnosticPrint("zpq query: glob in directory portion not supported: {s}\n", .{zpq.core.remote_url.stripQuery(pattern)});
        return err;
    };
    const names = local_fs.listFiles(arena, io, dir) catch |err| {
        if (err == error.OutOfMemory) return err;
        diagnosticPrint("zpq query: cannot open dir {s}\n", .{zpq.core.remote_url.stripQuery(dir)});
        return error.OpenFailed;
    };
    return windowsGlobMatches(arena, pattern, names);
}

/// The folder whose files a Windows pattern is about. Like `windowsGlobMatches` it asks nothing of the system it runs
/// on, so that tests on every platform cover what a pattern means on Windows.
fn windowsGlobFolder(pattern: []const u8) error{BadArgs}![]const u8 {
    const dir = windowsDirname(pattern) orelse return ".";
    return if (std.mem.indexOfScalar(u8, dir, '*') != null) error.BadArgs else dir;
}

fn windowsDirname(path: []const u8) ?[]const u8 {
    const dir = std.fs.path.dirnameWindows(path) orelse return null;
    // Behind `\\?\` the standard library takes the separator off a drive's root. What is left names the volume, which is
    // no folder.
    const root = dir[dir.len - 1] == ':' and std.mem.indexOfScalar(u8, "/\\", path[dir.len]) != null;
    return if (root) path[0 .. dir.len + 1] else dir;
}

/// The paths of those of a folder's files that a Windows pattern names, in order.
fn windowsGlobMatches(arena: std.mem.Allocator, pattern: []const u8, names: []const []const u8) ![][]const u8 {
    const dir = windowsDirname(pattern) orelse "";
    const basename = std.fs.path.basenameWindows(pattern);
    // `C:x` is a file in the current folder of drive C, and `C:\x` one in its root.
    const separator = if (dir.len == 0 or std.mem.indexOfScalar(u8, ":/\\", dir[dir.len - 1]) != null) "" else "\\";
    var out: std.ArrayList([]const u8) = .empty;
    for (names) |name| {
        if (!matchSimpleGlob(basename, name)) continue;
        try out.append(arena, try std.mem.concat(arena, u8, &.{ dir, separator, name }));
    }
    std.sort.pdq([]const u8, out.items, {}, struct {
        fn lt(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.lt);
    return out.items;
}

/// Expand an `s3://bucket/prefix/*.parquet` pattern via ListObjectsV2.
/// Plain `s3://bucket/key` (no glob char) returns as-is. Same `*` rules
/// as the local glob: one wildcard, basename only — pattern up to the
/// last `/` is treated as the listing prefix; everything after is the
/// basename glob applied client-side after listing.
fn expandS3Glob(
    arena: std.mem.Allocator,
    pattern: []const u8,
    env: std.process.Environ,
    diag: ?*Diag,
) ![][]const u8 {
    // Strict opening classification: refuse damaged SAS queries before touching Azure or expanding globs.
    const pat_path, const pat_query, const has_params = switch (zpq.core.remote_url.classifyAzureOpenQuery(pattern)) {
        .sas => |sp| .{ sp.path, if (sp.query.len > 0) pattern[sp.path.len..] else "", false },
        .params => |sp| .{ sp.path, "", true },
        .literal => |p| .{ p, "", false },
        .damaged_sas => |clean| {
            Diag.setInput(diag, clean, error.DamagedAzureSas);
            diagnosticPrint(
                "zpq query: damaged Azure SAS query on {s} (the signature looks incomplete or contains unencoded characters)\n",
                .{clean},
            );
            return error.DamagedAzureSas;
        },
    };

    if (std.mem.indexOfScalar(u8, pat_path, '*') == null) {
        const single = try arena.alloc([]const u8, 1);
        single[0] = try arena.dupe(u8, pattern);
        return single;
    }
    if (has_params) {
        diagnosticPrint("zpq query: remote glob does not accept query parameters: {s}\n", .{zpq.core.remote_url.stripQuery(pattern)});
        return error.BadS3Url;
    }

    // Split: <scheme-and-container>/<prefix><basename-glob>. Find last '/' that
    // sits before the wildcard.
    const star_pos = std.mem.indexOfScalar(u8, pat_path, '*').?;
    const last_slash = std.mem.lastIndexOfScalar(u8, pat_path[0..star_pos], '/') orelse {
        diagnosticPrint("zpq query: remote glob needs a prefix path: {s}\n", .{zpq.core.remote_url.stripQuery(pattern)});
        return error.BadArgs;
    };
    if (std.mem.indexOfScalar(u8, pat_path[last_slash + 1 ..], '/') != null) {
        diagnosticPrint("zpq query: remote glob in directory portion not supported: {s}\n", .{zpq.core.remote_url.stripQuery(pattern)});
        return error.BadArgs;
    }
    const prefix_part = pat_path[0 .. last_slash + 1]; // includes trailing '/'
    const raw_basename_glob = pat_path[last_slash + 1 ..];

    const url_for_prefix = try std.fmt.allocPrint(arena, "{s}placeholder{s}", .{ prefix_part, pat_query });
    const url_raw = s3.Url.parse(url_for_prefix) catch |err| {
        diagnosticPrint("zpq query: bad remote url {s}: {s}\n", .{ zpq.core.remote_url.stripQuery(pattern), @errorName(err) });
        return err;
    };
    const url = try url_raw.decode(arena);
    const basename_glob: []const u8 = if (url_raw.percent_encoded)
        zpq.io.azure_auth.decodeBlobPath(arena, raw_basename_glob) catch {
            diagnosticPrint("zpq query: bad remote url {s}: BadS3Url\n", .{zpq.core.remote_url.stripQuery(pattern)});
            return error.BadS3Url;
        }
    else
        raw_basename_glob;
    const list_prefix = url.key[0 .. url.key.len - "placeholder".len];

    const creds = s3.Credentials.fromEnvForUrl(arena, env, url) catch |err| {
        if (url.provider == .azure) {
            diagnosticPrint("zpq query: azure glob requires Azure credentials: {s}\n", .{@errorName(err)});
        } else {
            diagnosticPrint("zpq query: s3 glob requires S3_*/AWS_* env vars: {s}\n", .{@errorName(err)});
        }
        return err;
    };
    var client = try s3.Client.init(arena, creds, url.bucket);
    defer client.deinit();
    client.diag = diag;

    const entries = try s3.listAll(arena, &client, list_prefix);
    var out: std.ArrayList([]const u8) = .empty;
    for (entries) |e| {
        if (!s3GlobMatches(list_prefix, basename_glob, e.key)) continue;
        const rel = e.key[list_prefix.len..];
        const formatted_rel = if (url_raw.percent_encoded) (try s3.buildEncodedPath(arena, rel))[1..] else rel;
        const full = try std.fmt.allocPrint(arena, "{s}{s}{s}", .{ prefix_part, formatted_rel, pat_query });
        try out.append(arena, full);
    }
    if (out.items.len == 0) {
        diagnosticPrint("zpq query: remote glob matched no objects under prefix {s}\n", .{list_prefix});
    }
    std.sort.pdq([]const u8, out.items, {}, struct {
        fn lt(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.lt);
    return out.items;
}

/// Whether the listed `key` is one the local glob would name: a file directly in the directory `list_prefix` (no `/`
/// in what follows it, so neither `*` nor a directory marker such as `dir/` or `dir//x` reaches into a subdirectory),
/// whose name matches `basename_glob`. ListObjectsV2 lists everything under the prefix, subdirectories included.
fn s3GlobMatches(list_prefix: []const u8, basename_glob: []const u8, key: []const u8) bool {
    if (!std.mem.startsWith(u8, key, list_prefix)) return false;
    const name = key[list_prefix.len..];
    if (name.len == 0 or std.mem.indexOfScalar(u8, name, '/') != null) return false;
    return matchSimpleGlob(basename_glob, name);
}

/// Minimal `prefix*suffix` matcher — a single `*` wildcard,
/// non-overlapping. Common case: `*.parquet`.
fn matchSimpleGlob(pat: []const u8, name: []const u8) bool {
    const star = std.mem.indexOfScalar(u8, pat, '*') orelse {
        return std.mem.eql(u8, pat, name);
    };
    const prefix = pat[0..star];
    const suffix = pat[star + 1 ..];
    if (name.len < prefix.len + suffix.len) return false;
    if (!std.mem.startsWith(u8, name, prefix)) return false;
    if (!std.mem.endsWith(u8, name, suffix)) return false;
    return true;
}

test "the default test scratch root is separator-free components, joined once" {
    // A component spelled `a/b` meets the platform's separator in the path built under it, and a Windows verbatim
    // path that mixes the two cannot be opened. Checked on every host: the mix is in the spelling, not in Windows.
    for (@import("test_scratch.zig").default_root) |component| {
        try std.testing.expect(std.mem.indexOfAny(u8, component, "/\\") == null);
    }
}

test "a Windows pattern means the same on every platform" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const names = [_][]const u8{ "b.parquet", "a.parquet", "B.PARQUET", "notes.txt", ".parquet", "parquet" };
    // The folder that is listed, and what is put before a name.
    for ([_][3][]const u8{
        .{ "", ".", "" },
        .{ "C:", "C:", "C:" },
        .{ "C:\\", "C:\\", "C:\\" },
        .{ "C:/", "C:/", "C:/" },
        .{ "\\", "\\", "\\" },
        .{ "data\\", "data", "data\\" },
        .{ "..\\data\\", "..\\data", "..\\data\\" },
        .{ "C:data\\", "C:data", "C:data\\" },
        .{ "C:\\my data\\2026\\", "C:\\my data\\2026", "C:\\my data\\2026\\" },
        // Both separators work, and the last one becomes a backslash.
        .{ "C:/data/", "C:/data", "C:/data\\" },
        .{ "C:\\data/2026\\", "C:\\data/2026", "C:\\data/2026\\" },
        .{ "\\\\server\\share\\", "\\\\server\\share\\", "\\\\server\\share\\" },
        .{ "\\\\server\\share\\data\\", "\\\\server\\share\\data", "\\\\server\\share\\data\\" },
        // Its `?` is no wildcard.
        .{ "\\\\?\\C:\\", "\\\\?\\C:\\", "\\\\?\\C:\\" },
        .{ "\\\\?\\C:\\data\\", "\\\\?\\C:\\data", "\\\\?\\C:\\data\\" },
        .{ "\\\\?\\UNC\\server\\share\\", "\\\\?\\UNC\\server\\share", "\\\\?\\UNC\\server\\share\\" },
    }) |case| {
        const before, const folder, const parent = case;
        errdefer std.debug.print("{s}\n", .{before});
        // Upper and lower case differ in a pattern, also on Windows, where the names of files don't tell them apart.
        for ([_]struct { []const u8, []const []const u8 }{
            .{ "*.parquet", &.{ ".parquet", "a.parquet", "b.parquet" } },
            .{ "*.PARQUET", &.{"B.PARQUET"} },
            .{ "b*", &.{"b.parquet"} },
            .{ "*", &.{ ".parquet", "B.PARQUET", "a.parquet", "b.parquet", "notes.txt", "parquet" } },
            .{ "c*.parquet", &.{} },
        }) |ending| {
            const pattern = try std.mem.concat(arena, u8, &.{ before, ending[0] });
            try std.testing.expectEqualStrings(folder, try windowsGlobFolder(pattern));
            const got = try windowsGlobMatches(arena, pattern, &names);
            try std.testing.expectEqual(ending[1].len, got.len);
            for (ending[1], got) |name, path|
                try std.testing.expectEqualStrings(try std.mem.concat(arena, u8, &.{ parent, name }), path);
        }
    }
    // Only the name of a file can have a wildcard.
    for ([_][]const u8{
        "da*ta\\x.parquet",              "C:\\dir*\\*.parquet",      "C:/dir*/*.parquet",            "C:*\\x.parquet",
        "\\\\server\\sha*re\\*.parquet", "\\\\?\\C:\\d*\\x.parquet", "\\\\se*ver\\share\\x.parquet",
    }) |pattern| try std.testing.expectError(error.BadArgs, windowsGlobFolder(pattern));
}

test "review_windows: local glob handles backslashes" {
    if (comptime @import("builtin").os.tag != .windows) return;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const dir = try std.fmt.allocPrint(arena, "{s}", .{tmp.path});
    const file = try std.fmt.allocPrint(arena, "{s}\\one.parquet", .{dir});
    const fd = try local_fs.createFile(file);
    local_fs.close(fd);
    const pattern = try std.fmt.allocPrint(arena, "{s}\\*.parquet", .{dir});
    const files = try expandGlob(arena, std.testing.io, pattern, .empty, null);
    try std.testing.expectEqual(@as(usize, 1), files.len);
    try std.testing.expect(std.mem.endsWith(u8, files[0], "one.parquet"));
    const cwd = try std.process.currentPathAlloc(std.testing.io, arena);
    const absolute_dir = try std.fs.path.join(arena, &.{ cwd, dir });
    const absolute = try std.fmt.allocPrint(arena, "{s}\\*.parquet", .{absolute_dir});
    try std.testing.expectEqual(@as(usize, 1), (try expandGlob(arena, std.testing.io, absolute, .empty, null)).len);
    const verbatim = try std.fmt.allocPrint(arena, "\\\\?\\{s}\\*.parquet", .{absolute_dir});
    const verbatim_files = try expandGlob(arena, std.testing.io, verbatim, .empty, null);
    try std.testing.expectEqual(@as(usize, 1), verbatim_files.len);
    try std.testing.expect(std.mem.startsWith(u8, verbatim_files[0], "\\\\?\\"));
    try std.testing.expectError(error.BadArgs, expandGlob(arena, std.testing.io, "C:\\dir*\\*.parquet", .empty, null));
    try std.testing.expectError(error.BadArgs, expandGlob(arena, std.testing.io, "\\\\server\\sha*re\\*.parquet", .empty, null));
    const local_name = try std.fmt.allocPrint(arena, "review-{s}.parquet", .{tmp.sub_path});
    const local_fd = try local_fs.createFile(local_name);
    local_fs.close(local_fd);
    defer local_fs.removeFile(local_name);
    const relative_pattern = try std.fmt.allocPrint(arena, "{s}review-{s}*.parquet", .{ cwd[0..2], tmp.sub_path });
    const relative = try expandGlob(arena, std.testing.io, relative_pattern, .empty, null);
    try std.testing.expectEqual(@as(usize, 1), relative.len);
    try std.testing.expectEqualStrings(try std.fmt.allocPrint(arena, "{s}{s}", .{ cwd[0..2], local_name }), relative[0]);
}

fn globTestEnv(a: std.mem.Allocator, fake: *const zpq.io.fake_s3.FakeS3) !std.process.Environ {
    const lines = try a.allocSentinel(?[*:0]const u8, 4, null);
    lines[0] = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{fake.port}, 0);
    lines[1] = "AWS_REGION=us-east-1";
    const keys = [_][*:0]const u8{ "AWS_ACCESS_KEY_ID=ak", "AWS_SECRET_ACCESS_KEY=sk" };
    lines[2] = keys[0];
    lines[3] = keys[1];
    return .{ .block = .{ .slice = lines } };
}

fn globBelow(a: std.mem.Allocator, base: []const u8, names: []const []const u8) ![]const []const u8 {
    const out = try a.alloc([]const u8, names.len);
    for (names, out) |name, *o| {
        try std.testing.expect(std.mem.startsWith(u8, name, base));
        o.* = name[base.len..];
    }
    std.sort.pdq([]const u8, out, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.lt);
    return out;
}

test "glob: an S3 pattern names the files the same pattern names locally, and none from a subdirectory" {
    const test_skip = @import("test_skip.zig");
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: zpq.io.fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const tree = [_][]const u8{
        "top.parquet",        "dir/p1.parquet",            "dir/p2.parquet",  "dir/q1.parquet",
        "dir/sub/p1.parquet", "dir/sub/deeper/p9.parquet", "dirx/p1.parquet",
    };
    const s3_only = [_][]const u8{ "dir/", "dir/p3.parquet/", "dir//p4.parquet", "dir/sub/" };
    for (tree ++ s3_only) |key| try fake.serveBytes(key, "x");
    try tmp.dir.createDirPath(std.testing.io, "dir/sub/deeper");
    try tmp.dir.createDirPath(std.testing.io, "dirx");
    for (tree) |name| {
        const fd = try local_fs.createFile(try std.fmt.allocPrint(a, "{s}/{s}", .{ tmp.path, name }));
        local_fs.close(fd);
    }

    const env = try globTestEnv(a, &fake);
    const Capture = struct {
        fn write(_: []const u8) void {}
    };
    const saved = diagnostic_fn;
    diagnostic_fn = Capture.write;
    defer diagnostic_fn = saved;
    var diag: Diag = .{};
    const cases = [_]struct { pattern: []const u8, want: []const []const u8 }{
        .{ .pattern = "dir/p*.parquet", .want = &.{ "dir/p1.parquet", "dir/p2.parquet" } },
        .{ .pattern = "dir/p*", .want = &.{ "dir/p1.parquet", "dir/p2.parquet" } },
        .{ .pattern = "dir/*.parquet", .want = &.{ "dir/p1.parquet", "dir/p2.parquet", "dir/q1.parquet" } },
        .{ .pattern = "dir/*", .want = &.{ "dir/p1.parquet", "dir/p2.parquet", "dir/q1.parquet" } },
        .{ .pattern = "dir/sub/p*.parquet", .want = &.{"dir/sub/p1.parquet"} },
        .{ .pattern = "dirx/p*", .want = &.{"dirx/p1.parquet"} },
        .{ .pattern = "*.parquet", .want = &.{"top.parquet"} },
        .{ .pattern = "dir/p?.parquet", .want = &.{"dir/p?.parquet"} },
        .{ .pattern = "dir/p**.parquet", .want = &.{} },
    };
    const local_base = try std.fmt.allocPrint(a, "{s}/", .{tmp.path});
    for (cases) |c| {
        const remote = try expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "s3://bkt/{s}", .{c.pattern}), env, &diag);
        const local = try expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "{s}{s}", .{ local_base, c.pattern }), env, &diag);
        const remote_names = try globBelow(a, "s3://bkt/", remote);
        const local_names = try globBelow(a, local_base, local);
        try std.testing.expectEqual(c.want.len, remote_names.len);
        for (c.want, remote_names) |w, got| try std.testing.expectEqualStrings(w, got);
        try std.testing.expectEqual(local_names.len, remote_names.len);
        for (local_names, remote_names) |l, r| try std.testing.expectEqualStrings(l, r);
    }
    for ([_][]const u8{ "d*/p*.parquet", "dir/*/p*.parquet" }) |pattern| {
        try std.testing.expectError(error.BadArgs, expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "s3://bkt/{s}", .{pattern}), env, &diag));
        try std.testing.expectError(error.BadArgs, expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "{s}{s}", .{ local_base, pattern }), env, &diag));
    }
}

test "glob: keys the listing escapes come back as they were written, and read" {
    const test_skip = @import("test_skip.zig");
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const metadata = zpq.core.parquet.metadata;
    var fake: zpq.io.fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const fixture_bytes = try metadata.readFileSlice("ci/fixtures/parquet/group_order.parquet", a);
    const fixture_meta = try metadata.open(a, fixture_bytes);
    const rows = fixture_meta.num_rows;

    const keys = [_][]const u8{
        "amp/p&1.parquet",       "amp/p<2>.parquet", "amp/p\"3'.parquet", "amp/p&amp;4.parquet", "amp/t\t1.parquet",
        "amp/p\xc3\xa9.parquet", "amp/q1.parquet",   "a&b/p1.parquet",    "a&b/p2.parquet",      "amp/sub&/p1.parquet",
    };
    for (keys) |key| {
        try fake.serveBytes(key, fixture_bytes);
        const slash = std.mem.lastIndexOfScalar(u8, key, '/').?;
        try tmp.dir.createDirPath(std.testing.io, key[0..slash]);
        const fd = try local_fs.createFile(try std.fmt.allocPrint(a, "{s}/{s}", .{ tmp.path, key }));
        local_fs.close(fd);
    }
    const env = try globTestEnv(a, &fake);
    var diag: Diag = .{};
    const local_base = try std.fmt.allocPrint(a, "{s}/", .{tmp.path});
    const patterns = [_]struct { pattern: []const u8, count: usize }{
        .{ .pattern = "amp/p*.parquet", .count = 5 },
        .{ .pattern = "amp/t*", .count = 1 },
        .{ .pattern = "amp/*", .count = 7 },
        .{ .pattern = "amp/q*", .count = 1 },
        .{ .pattern = "a&b/p*.parquet", .count = 2 },
    };
    for (patterns) |c| {
        const remote = try expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "s3://bkt/{s}", .{c.pattern}), env, &diag);
        const local = try expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "{s}{s}", .{ local_base, c.pattern }), env, &diag);
        const remote_names = try globBelow(a, "s3://bkt/", remote);
        const local_names = try globBelow(a, local_base, local);
        try std.testing.expectEqual(c.count, remote_names.len);
        try std.testing.expectEqual(local_names.len, remote_names.len);
        for (local_names, remote_names) |l, r| try std.testing.expectEqualStrings(l, r);
    }
    // Every expanded key reads back from S3 with no 404, and their footers' rows add up.
    const matched = try expandGlob(a, std.testing.io, "s3://bkt/amp/p*.parquet", env, &diag);
    try std.testing.expectEqual(@as(usize, 5), matched.len);
    var total_rows: i64 = 0;
    for (matched) |url_str| {
        const parsed = try s3.Url.parse(url_str);
        const creds = try s3.Credentials.fromEnvForUrl(a, env, parsed);
        const resp = try s3.get(a, creds, parsed, null);
        try std.testing.expectEqual(@as(u16, 200), resp.status);
        const meta = try metadata.open(a, resp.body);
        total_rows += meta.num_rows;
    }
    try std.testing.expectEqual(5 * rows, total_rows);
}
