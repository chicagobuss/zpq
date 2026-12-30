//! Frontend diagnostics shared by the CLI and in-process SQL requests.
const std = @import("std");
const diag_mod = @import("core/diag.zig");
const remote_url = @import("core/remote_url.zig");
const consumer = @import("core/consumer/types.zig");
const expr_parser = @import("core/expr/parser.zig");
const filter_parser = @import("core/filter/parser.zig");
const schema = @import("core/schema.zig");
const Diag = diag_mod.Diag;
pub const Report = remote_url.Report;

/// What one request says, for the JSON of its answer: up to 16 KiB, and no command's name.
pub const Said = struct {
    buffer: [16 * 1024]u8 = undefined,
    len: usize = 0,

    /// `said` has to stay where it is.
    pub fn report(said: *Said) Report {
        return .{ .context = said, .write = write };
    }

    fn write(context: ?*anyopaque, message_in: []const u8) void {
        const said: *Said = @ptrCast(@alignCast(context.?));
        const message = withoutCommand(message_in);
        const n = @min(message.len, said.buffer.len - said.len);
        @memcpy(said.buffer[said.len..][0..n], message[0..n]);
        said.len += n;
    }

    /// Without the newline that a message is printed with: a JSON string has no use for it.
    pub fn text(said: *const Said) []const u8 {
        return std.mem.trimEnd(u8, said.buffer[0..said.len], "\n");
    }

    /// Of an error that nobody has said anything about there is at least the name.
    pub fn textOf(said: *const Said, err: anyerror) []const u8 {
        return if (said.text().len > 0) said.text() else @errorName(err);
    }
};

/// `message` without the CLI's "zpq query: " prefix, for a machine-readable message: a JSON error or a response.
pub fn withoutCommand(message: []const u8) []const u8 {
    const prefix = "zpq query: ";
    return if (std.mem.startsWith(u8, message, prefix)) message[prefix.len..] else message;
}

pub fn failureMessage(err: anyerror) []const u8 {
    return switch (err) {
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
        error.PathTooLong, error.NameTooLong => "the path is too long; use a shorter file or directory name",
        error.ExternalColumnChunk => "column data is in another file; rewrite it as a self-contained Parquet file",
        error.IndexDisagrees => "the file's page index contradicts its pages; " ++
            "re-run with --scan-all to read without it",
        else => "the operation failed; check the input, permissions and available storage,\n" ++
            "  then report the command if the failure persists",
    };
}

/// `failureMessage` for a file whose name is known, because what to do depends on where it is.
pub fn failureMessageFor(name: []const u8, err: anyerror) []const u8 {
    if (remote_url.isGsUrl(name)) return "zpq doesn't read gs:// URLs;\n" ++
        "  use s3://<bucket>/<key> with S3_ENDPOINT_URL=https://storage.googleapis.com,\n" ++
        "  S3_REGION=auto and an HMAC key in S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY";
    if (remote_url.isAzureUrl(name)) switch (err) {
        error.NoCredentials => return "Azure credentials are missing;\n" ++
            "  set AZURE_STORAGE_KEY, AZURE_STORAGE_SAS_TOKEN or AZURE_STORAGE_ACCESS_TOKEN,\n" ++
            "  or AZURE_STORAGE_ANONYMOUS=1 for a public container",
        error.BadS3Url => return "an Azure URL needs an account, a container and a blob;\n" ++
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
        for ([_]anyerror{ error.BadS3Url, error.DnsFailed }) |err|
            try expect(std.mem.indexOf(u8, failureMessageFor(name, err), "AZURE_STORAGE_ACCOUNT") != null);
        try std.testing.expectEqualStrings(failureMessage(error.BadMagic), failureMessageFor(name, error.BadMagic));
    }
    for ([_]anyerror{ error.FileNotFound, error.NoCredentials }) |err|
        try expect(std.mem.indexOf(u8, failureMessageFor("gs://b/f.parquet", err), "storage.googleapis.com") != null);
    for ([_][]const u8{ "s3://b/f.parquet", "f.parquet" }) |name|
        try std.testing.expectEqualStrings(failureMessage(error.NoCredentials), failureMessageFor(name, error.NoCredentials));
}

test "frontend: first-five-minutes failures explain recovery without bare error names" {
    var buffer: [2048]u8 = undefined;
    const truncated = printed(&buffer, error.TruncatedPage, &.{});
    try std.testing.expect(std.mem.indexOf(u8, truncated, "complete copy") != null);
    try std.testing.expect(std.mem.indexOf(u8, truncated, "TruncatedPage") == null);
    const credentials = printed(&buffer, error.NoCredentials, &.{});
    try std.testing.expect(std.mem.indexOf(u8, credentials, "AWS_ACCESS_KEY_ID") != null);
    try std.testing.expect(std.mem.indexOf(u8, credentials, "S3_NO_SIGN_REQUEST=1") != null);
    const full = printed(&buffer, error.NoSpaceLeft, &.{});
    try std.testing.expect(std.mem.indexOf(u8, full, "free space") != null);
    try std.testing.expect(std.mem.indexOf(u8, full, "NoSpaceLeft") == null);

    // What a sentence says isn't followed by the name of the error.
    var diag: Diag = .{};
    Diag.refuse(&diag, "a SELECT needs a FROM", .{});
    try std.testing.expectEqualStrings("sql: a SELECT needs a FROM\n", printed(&buffer, error.UnsupportedQuery, &diag));
    Diag.set(&diag, "l.list.element", .{ .unsupported_type = .of("LIST") });
    try std.testing.expectEqualStrings(
        "zpq query: column `l.list.element` can't be read yet (LIST); name the other columns instead\n",
        printed(&buffer, error.UnsupportedColumn, &diag),
    );
    Diag.set(&diag, "x", .{ .ambiguous_column = .{ .one = .of("a.x"), .other = .of("b.x") } });
    try std.testing.expectEqualStrings(
        "zpq query: ambiguous column name `x`: write the one you mean in full, such as `a.x` or `b.x`\n",
        printed(&buffer, error.AmbiguousColumn, &diag),
    );
    Diag.set(&diag, "x", .{ .ambiguous_column = .{ .one = .of("a.x"), .other = .of("a.x") } });
    try std.testing.expectEqualStrings(
        "zpq query: ambiguous column name `x`: two tables have `a.x`; give one of the tables another alias\n",
        printed(&buffer, error.AmbiguousColumn, &diag),
    );
    Diag.set(&diag, "a.v", .{ .ambiguous_column = .{ .one = .of("a.v"), .other = .of("a.v"), .same_table = true } });
    try std.testing.expectEqualStrings(
        "zpq query: ambiguous column name `a.v`: one table has `a.v` twice;\n" ++
            "  if it is a subquery over tables `x` and `y`, name the fields in it: `SELECT x.a.v AS f1, y.a.v AS f2`\n",
        printed(&buffer, error.AmbiguousColumn, &diag),
    );
    diag = .{};
    Diag.setInput(&diag, "none.parquet", error.FileNotFound);
    try std.testing.expectEqualStrings(
        "zpq query: none.parquet: file not found; check the path and spelling\n",
        printed(&buffer, error.OpenFailed, &diag),
    );
}

test "frontend: IndexDisagrees explains the mismatch and names --scan-all" {
    var buffer: [512]u8 = undefined;
    try std.testing.expect(std.mem.indexOf(u8, failureMessage(error.IndexDisagrees), "--scan-all") != null);
    var diag: Diag = .{};
    Diag.setInput(&diag, "bad.parquet", error.IndexDisagrees);
    const plain = printed(&buffer, error.IndexDisagrees, &diag);
    try std.testing.expect(std.mem.indexOf(u8, plain, "page index contradicts its pages") != null);
    try std.testing.expect(std.mem.indexOf(u8, plain, "--scan-all") != null);
    diag = .{ .detail = .{ .decode = .{ .input = "bad.parquet", .row_group = 0, .column = .{}, .page = null } } };
    const dec = printed(&buffer, error.IndexDisagrees, &diag);
    try std.testing.expect(std.mem.indexOf(u8, dec, "page index contradicts its pages") != null);
    try std.testing.expect(std.mem.indexOf(u8, dec, "--scan-all") != null);
}

test "frontend: InvalidBinaryValue distinguishes FINITE_VECTOR decode errors from UUID/INTERVAL width" {
    var buffer: [512]u8 = undefined;
    var diag: Diag = .{
        .detail = .{ .decode = .{ .input = "emb.parquet", .row_group = 0, .column = .of("vfv"), .page = 0 } },
    };
    const dec = printed(&buffer, error.InvalidBinaryValue, &diag);
    try std.testing.expect(std.mem.indexOf(u8, dec, "column `vfv`, page 0:") != null);
    try std.testing.expect(std.mem.indexOf(u8, dec, "FINITE_VECTOR") != null);
    try std.testing.expect(std.mem.indexOf(u8, dec, "NaN, infinity") != null);
    try std.testing.expect(std.mem.indexOf(u8, dec, "UUID or INTERVAL") == null);

    diag = .{};
    Diag.setColumn(&diag, "u");
    const named = printed(&buffer, error.InvalidBinaryValue, &diag);
    try std.testing.expect(std.mem.indexOf(u8, named, "column `u` holds a UUID or INTERVAL value") != null);

    diag = .{};
    const unnamed = printed(&buffer, error.InvalidBinaryValue, &diag);
    try std.testing.expect(std.mem.indexOf(u8, unnamed, "a UUID or INTERVAL value has the wrong width") != null);
    try std.testing.expect(std.mem.indexOf(u8, unnamed, "``") == null);
}

test "frontend: NestedColumnSelected names readable float lists and avoids broken spacing" {
    var buffer: [512]u8 = undefined;
    var diag: Diag = .{};
    Diag.set(&diag, "l", .{ .nested_selected = .{ .example = .of("l.list.element"), .repeated = true } });
    const rep = printed(&buffer, error.NestedColumnSelected, &diag);
    try std.testing.expectEqualStrings(
        "zpq query: column `l` is repeated (a LIST or MAP); row output reads lists of FLOAT, DOUBLE and " ++
            "FLOAT16 only. A SELECT of bare columns in the file's order written with -o keeps it whole\n",
        rep,
    );
    try std.testing.expect(std.mem.indexOf(u8, rep, "  ") == null);

    Diag.set(&diag, "st", .{ .nested_selected = .{ .example = .of("st.a"), .repeated = false } });
    const st = printed(&buffer, error.NestedColumnSelected, &diag);
    try std.testing.expectEqualStrings(
        "zpq query: column `st` is nested (a STRUCT); row output takes its leaves (e.g. `st.a`). " ++
            "A SELECT of bare columns in the file's order written with -o keeps it whole\n",
        st,
    );
    try std.testing.expect(std.mem.indexOf(u8, st, "  ") == null);
}

test "frontend: WindowArgumentType message lists FLOAT and DOUBLE for SUM and AVG" {
    var buffer: [512]u8 = undefined;
    const msg = printed(&buffer, error.WindowArgumentType, &.{});
    try std.testing.expect(std.mem.indexOf(u8, msg, "signed integers, DECIMAL, FLOAT and DOUBLE") != null);
    try std.testing.expect(std.mem.indexOf(u8, msg, "TIMESTAMP, including INT96, is unsupported") != null);
}

test "frontend: an S3 refusal prints the request, status, code and message once" {
    var buffer: [2048]u8 = undefined;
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
    try std.testing.expectEqualStrings("zpq query: GET s3://bkt/key: 404 NoSuchKey: The specified key does not exist.\n", printed(&buffer, error.NoSuchKey, &failure));
}

/// What `queryError` prints, for tests.
fn printed(buffer: []u8, err: anyerror, diag: *const Diag) []const u8 {
    var out: std.Io.Writer = .fixed(buffer);
    const Buffer = struct {
        fn write(context: ?*anyopaque, text: []const u8) void {
            const w: *std.Io.Writer = @ptrCast(@alignCast(context.?));
            w.writeAll(text) catch {};
        }
    };
    queryError(.{ .context = &out, .write = Buffer.write }, err, diag);
    return out.buffered();
}

pub fn queryError(to: Report, err: anyerror, diag: *const Diag) void {
    if (diag.detail == .decode and consumer.isDecodeError(err)) return decodeError(to, err, diag);
    if (csvError(to, err, diag)) return;
    const s3_err: ?anyerror = if (diag.detail == .s3_request) diag.detail.s3_request.err else null;
    if (err == error.NoCredentials or (if (s3_err) |se| se == error.NoCredentials else false)) {
        if (isAzureDiag(diag))
            printAzureNoCredentials(to, diag)
        else
            to.print("zpq query: {s}\n", .{failureMessage(error.NoCredentials)});
        return;
    }
    if ((err == error.DnsFailed or (if (s3_err) |se| se == error.DnsFailed else false)) and isAzureDiag(diag)) {
        printAzureDnsFailed(to, diag);
        return;
    }
    if (diag.detail == .s3_request) {
        const failure = diag.detail.s3_request;
        to.print("zpq query: {f}\n", .{failure});
        const code = failure.code.get();
        if (std.mem.eql(u8, code, "InvalidAccessKeyId") or std.mem.eql(u8, code, "SignatureDoesNotMatch") or
            std.mem.eql(u8, code, "InvalidToken") or std.mem.eql(u8, code, "ExpiredToken"))
            to.print("  check AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (or S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY)\n", .{});
        return;
    }
    printDetail(to, diag);
    if (querySetupError(to, err, diag)) return;
    switch (err) {
        error.EmptyExpr => to.print("zpq query: empty expression\n", .{}),
        error.UnexpectedChar => to.print("zpq query: unexpected character in expression\n", .{}),
        error.ModuloNotSupported => to.print("zpq query: operator % is not supported\n", .{}),
        error.NestedColumnSelected => switch (diag.detail) {
            .nested_selected => |n| if (n.repeated) to.print(
                "zpq query: column `{s}` is repeated (a LIST or MAP); row output reads lists of FLOAT, DOUBLE and " ++
                    "FLOAT16 only. A SELECT of bare columns in the file's order written with -o keeps it whole\n",
                .{diag.column.get()},
            ) else to.print(
                "zpq query: column `{s}` is nested (a STRUCT); row output takes its leaves (e.g. `{s}`). " ++
                    "A SELECT of bare columns in the file's order written with -o keeps it whole\n",
                .{ diag.column.get(), n.example.get() },
            ),
            else => to.print("zpq query: a nested column is selected where a value is wanted\n", .{}),
        },
        error.ExpressionInPredicate => if (diag.column.len > 0) to.print(
            "zpq query: `{s}` is an expression; a predicate compares a column with a literal\n",
            .{diag.column.get()},
        ) else to.print(
            "zpq query: a predicate comparison over an expression is not supported; compare a column with a literal\n",
            .{},
        ),
        error.FileNotFound => if (cleanInput(diag)) |in| {
            if (remote_url.isGsUrl(in))
                printGsUnsupported(to, in)
            else
                to.print("zpq query: Parquet input {s} was not found; check its path or glob pattern\n", .{in});
        } else to.print("zpq query: Parquet input file was not found; check its path or glob pattern\n", .{}),
        error.UnexpectedEnd => to.print("zpq query: unexpected end of expression\n", .{}),
        error.BadNumber => to.print("zpq query: invalid number in expression\n", .{}),
        error.UnsupportedCodec => to.print(
            "zpq query: input uses a compression codec zpq cannot decompress\n",
            .{},
        ),
        error.UnknownColumn => if (diag.column.len > 0)
            to.print("zpq query: unknown column `{s}`\n", .{diag.column.get()})
        else
            to.print("zpq query: unknown column referenced in expression\n", .{}),
        error.AmbiguousColumn => switch (diag.detail) {
            .ambiguous_column => |*a| if (a.same_table) {
                to.print("zpq query: ambiguous column name `{s}`: one table has `{s}` twice;\n", .{
                    diag.column.get(), a.one.get(),
                });
                if (a.other.len > 0) to.print(
                    "  if it is a subquery over tables `x` and `y`, name the fields in it: " ++
                        "`SELECT x.{s} AS f1, y.{s} AS f2`\n",
                    .{ a.other.get(), a.other.get() },
                ) else to.print("  if it is a subquery, name the fields in it with AS\n", .{});
            } else if (std.mem.eql(u8, a.one.get(), a.other.get())) to.print(
                "zpq query: ambiguous column name `{s}`: two tables have `{s}`; give one of the tables another alias\n",
                .{ diag.column.get(), a.one.get() },
            ) else to.print(
                "zpq query: ambiguous column name `{s}`: write the one you mean in full, such as `{s}` or `{s}`\n",
                .{ diag.column.get(), a.one.get(), a.other.get() },
            ),
            .refused => {},
            else => if (diag.column.len > 0)
                to.print("zpq query: ambiguous column name `{s}`\n", .{diag.column.get()})
            else
                to.print("zpq query: ambiguous column name\n", .{}),
        },
        error.UnterminatedString => to.print("zpq query: unterminated string literal in expression\n", .{}),
        error.TypeMismatch, error.UnsupportedAggType => switch (diag.detail) {
            .type_mismatch => |m| to.print("zpq query: type mismatch in expression `{s}`:\n  {s}\n", .{
                m.what.get(),
                if (m.hint.len > 0) m.hint else "not supported for these types",
            }),
            .refused => {},
            else => to.print("zpq query: type mismatch in expression\n", .{}),
        },
        error.UnknownFunction => switch (diag.detail) {
            .type_mismatch => |m| to.print("zpq query: unsupported expression `{s}`\n", .{m.what.get()}),
            else => to.print("zpq query: unknown scalar function in expression\n", .{}),
        },
        error.UnsupportedDatePart => switch (diag.detail) {
            .type_mismatch => |m| to.print("zpq query: unsupported part in `{s}`\n", .{m.what.get()}),
            else => to.print("zpq query: unsupported part for date_trunc/date_part\n", .{}),
        },
        error.DateOutOfRange => to.print("zpq query: make_date is outside DATE's range, or not a date\n", .{}),
        error.TimestampOutOfRange => to.print("zpq query: timestamp outside the TIMESTAMP range\n", .{}),
        error.InfiniteDate => to.print("zpq query: an infinite DATE has no calendar fields\n", .{}),
        error.InvalidRegex => to.print("zpq query: invalid regular expression or replacement\n", .{}),
        error.UnsupportedRegex => to.print(
            "zpq query: regular expression uses syntax zpq does not support\n" ++
                "(\\p classes, \\C, \\Q..\\E, backreferences, or case-insensitive\n" ++
                "non-ASCII text)\n",
            .{},
        ),
        error.RegexTooBig => to.print("zpq query: regular expression is too large\n", .{}),
        error.UnknownAggFunc => to.print("zpq query: unknown aggregate function in expression\n", .{}),
        error.WrongArity => to.print("zpq query: wrong number of arguments for function\n", .{}),
        error.BadAggArg => to.print("zpq query: invalid argument for aggregate function\n", .{}),
        error.ExpectedLParen => to.print("zpq query: expected '(' in expression\n", .{}),
        error.ExpectedRParen => to.print("zpq query: expected ')' in expression\n", .{}),
        error.ExpressionTooDeep => to.print(
            "zpq query: expression nests too deeply (limit {d}). Each nesting level\n" ++
                "materializes another full intermediate column, so very deep expressions\n" ++
                "can exhaust memory; split the expression or precompute part of it.\n",
            .{expr_parser.MAX_EXPR_DEPTH},
        ),
        error.Unsigned64Operand => to.print(
            "zpq query: arithmetic and functions over a UINT64 column are not\n" ++
                "supported (values >= 2^63 do not fit the signed 64-bit expression\n" ++
                "type). Select, filter, group by or aggregate the column directly.\n",
            .{},
        ),
        error.ExpectedIdentifier => to.print("zpq query: expected column identifier in expression\n", .{}),
        error.ExpectedWhere => to.print("zpq query: expected WHERE keyword in expression\n", .{}),
        error.ExpectedAggFunc => to.print("zpq query: expected aggregate function\n", .{}),
        error.StarOnlyValidInCount => to.print("zpq query: '*' is only valid inside count(*)\n", .{}),
        error.TrailingTokens => to.print("zpq query: trailing tokens after expression\n", .{}),
        error.GroupKeyAliasRequired => to.print("zpq query: non-trivial GROUP BY key requires AS alias\n", .{}),
        error.DuplicateBuildKey => to.print(
            "zpq query: '{s}' holds a key of {s} twice: this build joins N:1 only\n",
            .{ diag.input orelse "the build", diag.column.get() },
        ),
        error.JoinBuildExceedsBudget => to.print(
            "zpq query: the join's build of '{s}' on {s} does not fit --max-memory\n",
            .{ diag.input orelse "the build", diag.column.get() },
        ),
        error.UnsupportedJoin => if (diag.detail != .refused)
            to.print("zpq query: this form of join isn't supported\n", .{}),
        error.JoinKeyNotFound => to.print(
            "zpq query: a join needs one key equality between its tables; expression join keys are not supported\n",
            .{},
        ),
        error.JoinKeyType => to.print(
            "zpq query: the join's key {s} is not an integer, DATE, TIME or TIMESTAMP column stored as INT32 or INT64,\n" ++
                "  nor a string\n",
            .{diag.column.get()},
        ),
        error.JoinNotInComposite => to.print(
            "zpq query: NOT IN over more than one key column is not supported; NOT EXISTS is\n",
            .{},
        ),
        error.JoinKeyTypeMismatch => switch (diag.detail) {
            .type_mismatch => |m| to.print("zpq query: the join compares {s} with a key of another SQL type, `{s}`:\n  {s}\n", .{
                diag.column.get(),
                m.what.get(),
                if (m.hint.len > 0) m.hint else "CAST one of them to the type of the other",
            }),
            else => to.print(
                "zpq query: the join compares {s} with a key of another SQL type; a join's keys must share one\n",
                .{diag.column.get()},
            ),
        },
        error.WindowTimestampDefault => to.print("zpq query: LAG and LEAD on TIMESTAMP (including Parquet INT96) require a NULL default\n", .{}),
        error.WindowDefaultType => to.print("zpq query: the default of lag / lead does not fit the type of its column\n", .{}),
        error.WindowSumOverflow => to.print("zpq query: a window SUM is out of range for its result type\n", .{}),
        error.WindowRangeOverflow => to.print(
            "zpq query: an ORDER BY key plus its RANGE offset leaves the key's type\n" ++
                "  (38 digits for a DECIMAL, the range of the days a DATE holds)\n",
            .{},
        ),
        error.WindowRangeCast => to.print(
            "zpq query: an ORDER BY key or its RANGE offset needs more than 38 digits once\n" ++
                "  both are at one scale (DuckDB's Conversion Error)\n",
            .{},
        ),
        error.WindowRangeKey => to.print(
            "zpq query: a RANGE offset needs one ORDER BY key whose type it reaches\n" ++
                "  (an integer, DECIMAL, DOUBLE, DATE or TIMESTAMP), and an offset that key\n" ++
                "  takes: a number, or an INTERVAL on a DATE or TIMESTAMP\n",
            .{},
        ),
        error.WindowArgumentType => to.print("zpq query: this window function does not take that type (SUM and AVG take signed integers, DECIMAL, FLOAT and DOUBLE; TIMESTAMP, including INT96, is unsupported)\n", .{}),
        error.ExceededMemoryBudget => {
            to.print("zpq query: the query needs more memory than --max-memory allows\n", .{});
            if (diag.detail == .memory) to.print("  {f}\n", .{diag.detail.memory});
        },
        error.DecodeExceededBudget => to.print("zpq query: column decode exceeded --max-memory budget\n", .{}),
        error.NullableNotSupported => to.print(
            "zpq query: nullable values are not supported in this expression\n",
            .{},
        ),
        error.IntegerOverflowAdd => to.print("zpq query: integer overflow in +\n", .{}),
        error.IntegerOverflowSub => to.print("zpq query: integer overflow in -\n", .{}),
        error.IntegerOverflowMul => to.print("zpq query: integer overflow in *\n", .{}),
        error.IntegerOverflowDiv => to.print("zpq query: integer overflow in /\n", .{}),
        error.DecimalOverflow => to.print(
            "zpq query: a DECIMAL value needs more digits than its type holds (at\n" ++
                "most 38): a result, or an operand of + or - brought to their common\n" ++
                "type; zpq stops rather than return a rounded or wrapped value\n",
            .{},
        ),
        error.TooLarge => to.print(
            "zpq query: the output would hold a value, record or footer larger\n" ++
                "than Parquet can describe (a page holds at most 2 GiB)\n",
            .{},
        ),
        error.TruncatedPage => to.print("zpq query: {s}\n", .{failureMessage(err)}),
        error.NoSpaceLeft, error.OutOfMemory => to.print("zpq query: {s}\n", .{failureMessage(err)}),
        error.SqlParseError => to.print("zpq query: invalid SQL\n", .{}),
        error.IntegerOverflowRound => to.print("zpq query: integer overflow in round\n", .{}),
        error.IntegerOverflowAbs => to.print("zpq query: integer overflow in abs\n", .{}),
        error.ConversionOutOfRange => to.print("zpq query: a CAST value does not fit the type it casts to\n", .{}),
        error.FloatArithmeticComparison => to.print(
            "zpq query: comparing or joining on FLOAT arithmetic is not supported in this release: SQL rounds each\n" ++
                "step to FLOAT, and zpq computes in DOUBLE; CAST the FLOAT column to DOUBLE to compare in DOUBLE\n",
            .{},
        ),
        error.ConversionInvalid => to.print(
            "zpq query: a text that has to be a number isn't one, or doesn't fit its type;\n" ++
                "  quote the number to compare as text ('5'), or use TRY_CAST to get NULL\n",
            .{},
        ),
        error.DecodeInvalidUtf8 => to.print("zpq query: decode() input is not valid UTF-8\n", .{}),
        error.ListNullElement => to.print("zpq query: vector distance argument cannot contain NULL elements\n", .{}),
        error.ListLengthMismatch => {
            if (diag.list_mismatch.get()) |n|
                to.print("zpq query: vector distance arguments must have the same length ({d} and {d})\n", .{ n[0], n[1] })
            else
                to.print("zpq query: vector distance arguments must have the same length\n", .{});
        },
        error.InvalidVectorLiteral => to.print("zpq query: invalid vector literal; expected [number, ...]\n", .{}),
        error.InsufficientPadding => to.print("zpq query: lpad/rpad needs padding and its pad text is empty\n", .{}),
        error.DecimalScaleTooLarge => to.print(
            "zpq query: a DECIMAL product would have more than 38 digits after the\n" ++
                "point; cast an operand to DOUBLE (divide by 1.0) to compute it inexactly\n",
            .{},
        ),
        error.InvalidDecimalType => to.print(
            "zpq query: a DECIMAL column declares a precision/scale no DECIMAL can\n" ++
                "have (precision 1..38, scale 0..precision)\n",
            .{},
        ),
        error.NestedNotSupported => to.print(
            "zpq query: nested columns are not supported in GROUP BY keys\n",
            .{},
        ),
        error.DivisionByZero => to.print("zpq query: division by zero\n", .{}),
        error.UnbalancedParentheses => to.print("zpq query: unbalanced parentheses in filter\n", .{}),
        error.UnsupportedCase => to.print(
            "zpq query: CASE takes the searched form (CASE WHEN cond THEN v ... END) or a column and\n" ++
                "literals (CASE c WHEN 1 THEN v ... END), with branches of one common type (DECIMAL\n" ++
                "branches of one DECIMAL type)\n",
            .{},
        ),
        error.FilterTooDeep => to.print(
            "zpq query: filter parentheses nest too deeply (limit {d})\n",
            .{filter_parser.MAX_GROUP_DEPTH},
        ),
        error.BadOperator => if (diag.detail != .refused) to.print("zpq query: invalid operator in filter\n", .{}),
        error.BadValue => to.print("zpq query: invalid value in filter\n", .{}),
        error.IlikePatternNotAscii => to.print(
            "zpq query: ILIKE folds ASCII letters only, and the pattern for `{s}` has another character\n",
            .{diag.column.get()},
        ),
        error.TypedLiteralColumn => to.print(
            "zpq query: a DATE, TIMESTAMP or DECIMAL literal compares with a column of its own kind, and `{s}` is not one\n",
            .{diag.column.get()},
        ),
        error.TemporalOutOfRange => to.print(
            "zpq query: the DATE or TIMESTAMP literal does not convert to `{s}`'s timestamp type (TIMESTAMP reaches\n" ++
                "year 294247, TIMESTAMP_NS year 2262), so it compares with no value\n",
            .{diag.column.get()},
        ),
        error.UnsupportedType => to.print("zpq query: unsupported type in filter\n", .{}),
        error.BloomFilterUnsupportedColumn => to.print(
            "zpq query: --bloom-filter cannot apply to `{s}`: BOOLEAN, INT96, repeated (LIST/MAP)\n" ++
                "  and FIXED_LEN_BYTE_ARRAY DECIMAL columns take no Bloom filter\n",
            .{diag.column.get()},
        ),
        error.BloomFilterNeedsRows => to.print(
            "zpq query: --bloom-filter applies to written rows, not to an aggregate\n",
            .{},
        ),
        else => switch (diag.detail) {
            .refused, .unsupported => {}, // `printDetail` has said it in a sentence
            .unsupported_type => |*ty| to.print(
                "zpq query: column `{s}` can't be read yet ({s}); name the other columns instead\n",
                .{ diag.column.get(), ty.get() },
            ),
            else => if (diag.input) |in| {
                const name = remote_url.stripQuery(in);
                to.print("zpq query: {s} (input file {s})\n", .{ @errorName(err), name });
            } else to.print("zpq query: {s}\n", .{@errorName(err)}),
        },
    }
}

/// A column chunk that failed to decode, by where (`Diag.detail.decode`) and why, the error's name last for a script.
fn querySetupError(to: Report, err: anyerror, diag: *const Diag) bool {
    switch (err) {
        // RollbackFailed: UPDATE printed where the files are.
        // QueryTooDeep: the parse printed what nests too deeply and the limit.
        error.BadArgs, error.SqlNotCompiledIn, error.RollbackFailed, error.QueryTooDeep => {},
        error.BadSetting => {}, // `Diag.detail` says which
        error.NoInputs => to.print("zpq query: no input files specified\n", .{}),
        error.NoFiles => if (cleanInput(diag)) |pattern| {
            if (remote_url.isGsUrl(pattern))
                printGsUnsupported(to, pattern)
            else
                to.print("zpq query: no files matched: {s}\n", .{pattern});
        } else to.print("zpq query: no input files specified\n", .{}),
        error.InputOutputSame => to.print("zpq query: input and output must be different files\n", .{}),
        error.OutputNotRegular => to.print("zpq query: output must be a regular file\n", .{}),
        error.Unsigned64OutOfRange => to.print(
            "zpq query: an unsigned 64-bit value of 2^63 or more cannot be used in\n" ++
                "  integer arithmetic; mix in a float (e.g. `col * 1.0`) to compute in DOUBLE\n",
            .{},
        ),
        error.DuplicateOutputColumn => to.print(
            "zpq query: output column `{s}` is defined more than once;\n" ++
                "  give each output column (aggregate, GROUP BY key or select item) a distinct name\n",
            .{diag.column.get()},
        ),
        error.AmbiguousOutputColumn => to.print(
            "zpq query: output column `{s}` names both a GROUP BY key\n" ++
                "  and an aggregate; rename the aggregate alias\n",
            .{diag.column.get()},
        ),
        error.EmptyAggregate => to.print("zpq query: empty aggregate expression\n", .{}),
        error.EmptyColumnList => to.print("zpq query: --columns names no column\n", .{}),
        error.AggregateMutexWithSelect => to.print(
            "zpq query: aggregate functions are mutually exclusive with --select / --columns\n",
            .{},
        ),
        error.SelectAliasRequired => to.print("zpq query: a computed select item needs an alias (AS name)\n", .{}),
        error.SchemaMismatch => to.print("zpq query: schema mismatch across inputs\n", .{}),
        error.DuplicatePath => to.print(
            "zpq query: two columns of {s} are both called `{s}`, and zpq can't tell them apart;\n" ++
                "  give each a name of its own when you write the file\n",
            .{ diag.input orelse "a file", diag.column.get() },
        ),
        error.StatisticsMismatch => to.print(
            "zpq query: a join key lies outside the bounds that its file's footer gives; --scan-all uses no statistics\n",
            .{},
        ),
        error.InvalidUtf8 => to.print(
            "zpq query: column `{s}` holds a STRING value that is not valid UTF-8;\n" ++
                "  the file is invalid (a STRING, ENUM or JSON column must be UTF-8)\n",
            .{diag.column.get()},
        ),
        error.InvalidBinaryValue => if (diag.column.len > 0) to.print(
            "zpq query: column `{s}` holds a UUID or INTERVAL value of the wrong width;\n" ++
                "  the file is invalid (UUID is 16 bytes, INTERVAL 12)\n",
            .{diag.column.get()},
        ) else to.print(
            "zpq query: a UUID or INTERVAL value has the wrong width;\n" ++
                "  the file is invalid (UUID is 16 bytes, INTERVAL 12)\n",
            .{},
        ),
        error.InvalidTimeValue => switch (diag.detail) {
            .invalid_time => |t| to.print(
                "zpq query: column `{s}` holds TIME value {d}, outside 00:00:00..24:00:00;\n" ++
                    "  the file is invalid\n",
                .{ diag.column.get(), t.value },
            ),
            else => to.print(
                "zpq query: column `{s}` holds a TIME value outside 00:00:00..24:00:00;\n" ++
                    "  the file is invalid\n",
                .{diag.column.get()},
            ),
        },
        error.NestedFilterNotSupported => to.print(
            "zpq query: filter column `{s}` is repeated\n" ++
                "  (in a LIST or MAP, or a legacy REPEATED field); filtering on list\n" ++
                "  elements is not supported\n",
            .{diag.column.get()},
        ),
        error.UnlabelledColumn => to.print(
            "zpq query: nested column {s} has no output name of its own:\n" ++
                "  a top-level column is named like it; name it with --select and AS\n",
            .{diag.column.get()},
        ),
        error.NestedReencodeNotSupported => to.print(
            "zpq query: nested re-encoding is not supported yet\n",
            .{},
        ),
        error.INT96ReencodeNotSupported => to.print("zpq query: INT96 re-encoding is not supported yet\n", .{}),
        error.LevelOutOfRange => to.print(
            "zpq query: a page holds a repetition or definition level past its\n" ++
                "  column's maximum (corrupt file)\n",
            .{},
        ),
        error.IntOutOfRange => to.print(
            "zpq query: a page holds a value past its column's 8- or 16-bit integer\n" ++
                "  type (corrupt file)\n",
            .{},
        ),
        error.InputChanged, error.SourceChanged => if (diag.input) |path| to.print(
            "zpq query: input '{s}' changed or its generation could not be verified while reading it\n",
            .{path},
        ) else to.print(
            "zpq query: an input file was truncated or rewritten while the query read it\n",
            .{},
        ),
        error.Int96OutOfRange => to.print(
            "zpq query: an INT96 timestamp outside 1677-2262 cannot be written as\n" ++
                "  64-bit nanoseconds\n",
            .{},
        ),
        error.Int96CastDateOutOfRange => to.print("zpq query: CAST(INT96 AS DATE) is outside the DATE range\n", .{}),
        error.Int96CastTimestampOutOfRange,
        error.Int96CastVarcharOutOfRange,
        error.Int96DateTruncOutOfRange,
        error.Int96DatePartOutOfRange,
        error.Int96StrftimeOutOfRange,
        error.Int96DateDiffOutOfRange,
        error.Int96DateNameOutOfRange,
        error.Int96EpochOutOfRange,
        => to.print("zpq query: {s} has an INT96 instant outside the TIMESTAMP range\n", .{switch (err) {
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
        error.Int96EpochNsOutOfRange => to.print("zpq query: epoch_ns(INT96) is outside the BIGINT range\n", .{}),
        error.DecimalValueExceedsPrecision => to.print(
            "zpq query: column `{s}` has a decimal value exceeding its declared precision\n",
            .{diag.column.get()},
        ),
        error.BadS3Url => if (cleanInput(diag)) |in| {
            if (remote_url.isAzureUrl(in)) {
                printAzureInvalidUrl(to, in);
            } else if (remote_url.isGsUrl(in)) {
                printGsUnsupported(to, in);
            } else return false;
        } else return false,
        error.BadOutputUrl => if (cleanInput(diag)) |in| {
            if (remote_url.isAzureUrl(in))
                printAzureInvalidUrl(to, in)
            else if (remote_url.isGsUrl(in))
                printGsUnsupported(to, in)
            else
                to.print("zpq query: invalid output S3 URL\n", .{});
        } else to.print("zpq query: invalid output S3 URL\n", .{}),
        error.DamagedAzureSas => if (diag.input) |in| to.print(
            "zpq query: damaged Azure SAS query on {s} (the signature looks incomplete or contains unencoded characters)\n",
            .{remote_url.stripQuery(in)},
        ) else to.print(
            "zpq query: damaged Azure SAS query (the signature looks incomplete or contains unencoded characters)\n",
            .{},
        ),
        error.NoCredentials => to.print("zpq query: {s}\n", .{failureMessage(err)}),
        error.NoRegion => to.print("zpq query: no S3 region; set AWS_REGION (or S3_REGION)\n", .{}),
        error.BadResponse => to.print("zpq query: bad S3 HTTP response\n", .{}),
        error.EncryptedFile => if (diag.input) |in| to.print(
            "zpq query: input file {s}\n" ++
                "  is encrypted Parquet; zpq does not decrypt, so it neither reads nor\n" ++
                "  copies encrypted files\n",
            .{in},
        ) else to.print(
            "zpq query: an input file is encrypted Parquet; zpq does not decrypt,\n" ++
                "  so it neither reads nor copies encrypted files\n",
            .{},
        ),
        error.ExternalColumnChunk => if (diag.input) |in| to.print(
            "zpq query: input file {s}\n" ++
                "  keeps column data in another file (ColumnChunk.file_path); zpq\n" ++
                "  reads only self-contained files and never follows such a path\n",
            .{in},
        ) else to.print(
            "zpq query: an input file keeps column data in another file\n" ++
                "  (ColumnChunk.file_path); zpq reads only self-contained files\n",
            .{},
        ),
        error.NotParquet, error.BadMagic => if (diag.input) |in| to.print(
            "zpq query: input file {s} is not a valid Parquet file ({s})\n",
            .{ in, causeName(diag) },
        ) else to.print("zpq query: input file is not a valid Parquet file\n", .{}),
        error.AggIntTooWide => to.print(
            "zpq query: a SUM over integers exceeds INT64 (AggIntTooWide), the type of its typed output;\n" ++
                "use SUM(CAST(x AS DECIMAL(38,0))) for a wider result.\n",
            .{},
        ),
        error.OpenFailed => if (cleanInput(diag)) |in| {
            if (remote_url.isGsUrl(in))
                printGsUnsupported(to, in)
            else if (diag.cause != null and diag.cause.? == error.FileNotFound)
                to.print("zpq query: {s}: {s}\n", .{ in, failureMessage(error.FileNotFound) })
            else
                to.print("zpq query: failed to open input file {s} ({s})\n", .{ in, causeName(diag) });
        } else to.print("zpq query: failed to open input file\n", .{}),
        error.EmptyFile => if (diag.input) |in|
            to.print("zpq query: input file {s} is empty\n", .{remote_url.stripQuery(in)})
        else
            to.print("zpq query: input file is empty\n", .{}),
        error.PathTooLong => if (diag.input) |in|
            to.print("zpq query: input file path {s} too long\n", .{remote_url.stripQuery(in)})
        else
            to.print("zpq query: input file path too long\n", .{}),
        error.IndexDisagrees => if (cleanInput(diag)) |in| to.print(
            "zpq query: input file {s}: the file's page index contradicts its pages;\n" ++
                "  re-run with --scan-all to read without it\n",
            .{in},
        ) else to.print(
            "zpq query: a file's page index contradicts its pages; re-run with --scan-all to read without it\n",
            .{},
        ),
        error.RowGroupOutOfRange => if (cleanInput(diag)) |in|
            to.print("zpq query: row group range is past the end of {s}\n", .{in})
        else
            to.print("zpq query: row group range is past the end of the input\n", .{}),
        else => return false,
    }
    return true;
}

fn decodeError(to: Report, err: anyerror, diag: *const Diag) void {
    const at = diag.detail.decode;
    const input = remote_url.stripQuery(at.input);
    var page_buf: [24]u8 = undefined;
    const page = if (at.page) |p| std.fmt.bufPrint(&page_buf, ", page {d}", .{p}) catch "" else "";
    if (err == error.UnsupportedEncoding) if (at.encoding) |encoding| {
        const name = std.enums.tagName(schema.Encoding, encoding) orelse "UNKNOWN";
        to.print("zpq query: cannot decode input file {s}\n" ++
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
        if (why) |text| return to.print("zpq query: column `{s}` holds {d} in {s} (row group {d}),\n{s}" ++
            " SELECT, CAST the column to one type, and combine them with UNION ALL ({s})\n", .{
            at.column.get(), value, input, at.row_group, text, @errorName(err),
        });
    }
    to.print("zpq query: cannot decode input file {s}\n  row group {d}, column `{s}`{s}:\n  {s} ({s})\n", .{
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
        .{ "IndexDisagrees", "the file's page index contradicts its pages; re-run with --scan-all to read without it" },
        .{
            "InvalidBinaryValue",
            "a FINITE_VECTOR value holds NaN, infinity, a NULL element, or a length other than its type declares",
        },
    };
    for (causes) |c| if (std.mem.eql(u8, c[0], @errorName(err))) return c[1];
    return "the chunk cannot be read";
}

/// The line a failed query's `Diag.detail` adds before the error's own message.
/// A CSV input's refusal: where (line, byte, column) and why, and what to do. False for any other error.
fn csvError(to: Report, err: anyerror, diag: *const Diag) bool {
    const path = diag.input orelse "the input";
    switch (err) {
        error.CsvMalformed, error.CsvFieldCount, error.CsvTypeChanged, error.CsvPinnedType => {},
        error.CsvRemoteInput => {
            to.print("zpq query: zpq can't read CSV from cloud storage yet; copy the file to a local disk\n", .{});
            return true;
        },
        error.CsvUtf16 => {
            to.print("zpq query: {s} is UTF-16 or UTF-32 text; zpq reads UTF-8 CSV\n", .{path});
            return true;
        },
        error.CsvEmpty => {
            to.print("zpq query: {s} is empty; a CSV input has at least a header\n", .{path});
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
        error.CsvMalformed => to.print(
            "zpq query: {s}: {s};\n  zpq reads RFC 4180 CSV (a quote inside a field is doubled), and refuses\n" ++
                "  rather than guess\n",
            .{ at, c.reason },
        ),
        error.CsvFieldCount => to.print(
            "zpq query: {s}: the record has {d} fields where the first has {d}\n",
            .{ at, c.got, c.expected },
        ),
        error.CsvTypeChanged => if (c.strict) to.print(
            "zpq query: {s}: `{s}` is not a {s}, the type the sample gave the column;\n" ++
                "  without --csv-strict the column widens and the write starts again\n",
            .{ at, c.value.get(), c.type_name.get() },
        ) else to.print(
            "zpq query: {s}: `{s}` is not a {s}, the type the sample gave the column;\n" ++
                "  a write to a pipe cannot widen it and start again: write to a file, or give the\n" ++
                "  column's type with --csv-types\n",
            .{ at, c.value.get(), c.type_name.get() },
        ),
        error.CsvPinnedType => to.print(
            "zpq query: {s}: `{s}` is not a {s}, the type --csv-types gives the column\n",
            .{ at, c.value.get(), c.type_name.get() },
        ),
        else => unreachable,
    }
    return true;
}

fn printDetail(to: Report, diag: *const Diag) void {
    const name = diag.column.get();
    switch (diag.detail) {
        .none => {},
        .schema_mismatch => |m| to.print("schema mismatch: file 0 ({s}) vs file {d} ({s}): '{s}' vs '{s}'\n", .{
            remote_url.stripQuery(m.first_input), m.file, remote_url.stripQuery(diag.input.?), name, m.other.get(),
        }),
        .column_types => |*t| {
            to.print("column `{s}` is {s} in {s} but {s} in {s}", .{
                name, t.first_type.get(), remote_url.stripQuery(t.first_input), t.other_type.get(), remote_url.stripQuery(diag.input.?),
            });
            to.print("{s}\n", .{switch (t.why) {
                .types => ";\n" ++
                    "  read each file in its own SELECT, CAST the column to one type, and combine them with UNION ALL",
                .too_many_digits => ": one DECIMAL for all files needs more than 38 digits;\n" ++
                    "  read each file in its own SELECT, CAST the column to one type, and combine them with UNION ALL",
                .times => ": one query cannot read both as one type;\n  query the files separately",
            }});
        },
        .is_operand => to.print("filter: only `IS NULL` / `IS NOT NULL` are supported after IS\n", .{}),
        .like_non_string => |l| to.print(
            "filter: LIKE applies only to string columns (got {s} for `{s}`)\n",
            .{ l.type_name, name },
        ),
        .non_literal_value => to.print(
            "filter: `{s}` can be compared only with a literal (not a column, an\n" ++
                "  expression or LIKE ... ESCAPE)\n",
            .{name},
        ),
        .unsupported => |what| to.print("zpq query: {s} can't be run here yet\n", .{what.get()}),
        .refused => |why| to.print("sql: {s}\n", .{why.get()}),
        .setting => |s| to.print(
            "zpq query: {s} has to be a whole number from {d} to {d}\n",
            .{ s.name, s.least, s.most },
        ),
        // Printed with the error itself.
        .ambiguous_column, .nested_selected, .type_mismatch, .unsupported_type, .invalid_time, .memory => {},
        .bare_non_boolean => |b| to.print(
            "filter: `{s}` alone is a predicate only if it is BOOLEAN (it is {s}); compare it, e.g. `{s} != 0`\n",
            .{ name, b.type_name, name },
        ),
        // The upload logged it to stderr when it happened.
        .s3_request => {},
        .local_io => |f| to.print("local I/O: {s}: {s}, offset {d}, errno {d}\n", .{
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
    return remote_url.stripQuery(in);
}

fn isAzureDiag(diag: *const Diag) bool {
    if (diag.input) |in| if (remote_url.isAzureUrl(in)) return true;
    return diag.detail == .s3_request and diag.detail.s3_request.provider == .azure;
}

fn printAzureInvalidUrl(to: Report, in: []const u8) void {
    to.print(
        "zpq query: invalid Azure URL '{s}';\n" ++
            "  an Azure URL needs an account, a container, and a blob; set\n" ++
            "  AZURE_STORAGE_ACCOUNT or write\n" ++
            "  abfss://<container>@<account>.dfs.core.windows.net/<blob>\n",
        .{remote_url.stripQuery(in)},
    );
}

fn printAzureNoCredentials(to: Report, diag: *const Diag) void {
    if (cleanInput(diag)) |in| {
        to.print(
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
                to.print(
                    "zpq query: Azure credentials are missing for az://{s}/{s};\n" ++
                        "  set AZURE_STORAGE_KEY, AZURE_STORAGE_SAS_TOKEN, AZURE_STORAGE_ACCESS_TOKEN,\n" ++
                        "  or AZURE_STORAGE_CONNECTION_STRING (or pass a ?sas query on the URL, or set\n" ++
                        "  AZURE_STORAGE_ANONYMOUS=1 for a public container)\n",
                    .{ f.bucket.get(), remote_url.stripQuery(f.key.get()) },
                );
            } else {
                to.print(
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
    to.print(
        "zpq query: Azure credentials are missing;\n" ++
            "  set AZURE_STORAGE_KEY, AZURE_STORAGE_SAS_TOKEN, AZURE_STORAGE_ACCESS_TOKEN,\n" ++
            "  or AZURE_STORAGE_CONNECTION_STRING (or pass a ?sas query on the URL, or set\n" ++
            "  AZURE_STORAGE_ANONYMOUS=1 for a public container)\n",
        .{},
    );
}

fn printAzureDnsFailed(to: Report, diag: *const Diag) void {
    if (cleanInput(diag)) |in| {
        to.print(
            "zpq query: could not resolve the Azure storage host for {s} (DnsFailed);\n" ++
                "  check AZURE_STORAGE_ACCOUNT (or the account in the URL) and AZURE_STORAGE_ENDPOINT\n",
            .{in},
        );
    } else {
        to.print(
            "zpq query: could not resolve the Azure storage host (DnsFailed);\n" ++
                "  check AZURE_STORAGE_ACCOUNT (or the account in the URL) and AZURE_STORAGE_ENDPOINT\n",
            .{},
        );
    }
}

fn printGsUnsupported(to: Report, in: []const u8) void {
    to.print(
        "zpq query: gs:// URLs are not supported directly ({s}); read Google Cloud Storage\n" ++
            "  through its S3-compatible endpoint using s3://<bucket>/<key> with\n" ++
            "  S3_ENDPOINT_URL=https://storage.googleapis.com, S3_REGION=auto, and HMAC\n" ++
            "  keys in S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY\n",
        .{remote_url.stripQuery(in)},
    );
}

test "frontend: Azure and gs:// first-impression error messages name what to set, keep typed URL, and strip SAS" {
    var buffer: [4096]u8 = undefined;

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
        const msg = printed(&buffer, error.BadS3Url, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "invalid Azure URL '") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, url) != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ACCOUNT") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "abfss://<container>@<account>.dfs.core.windows.net/<blob>") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "BadS3Url") == null);
    }
    {
        var d: Diag = .{};
        d.input = "az://my-container/file.parquet?sv=2022-11-02&sig=" ++ secret;
        const msg = printed(&buffer, error.BadOutputUrl, &d);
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
        const msg = printed(&buffer, error.NoCredentials, &d);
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
        const msg = printed(&buffer, error.NoCredentials, &d);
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
        const msg = printed(&buffer, error.DnsFailed, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "could not resolve the Azure storage host for az://my-container/file.parquet (DnsFailed)") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ACCOUNT") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ENDPOINT") != null);
    }
    {
        var d: Diag = .{};
        d.input = "abfss://c@nonexistent.dfs.core.windows.net/file.parquet?sv=2022-11-02&sig=" ++ secret;
        const msg = printed(&buffer, error.DnsFailed, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "abfss://c@nonexistent.dfs.core.windows.net/file.parquet") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, secret) == null);
    }

    // 4. gs:// URLs: explains S3-compatible endpoint on OpenFailed, FileNotFound, NoFiles, and BadOutputUrl.
    for ([_]anyerror{ error.OpenFailed, error.FileNotFound, error.NoFiles, error.BadOutputUrl }) |err| {
        var d: Diag = .{};
        d.input = "gs://my-bucket/file.parquet";
        d.cause = error.FileNotFound;
        const msg = printed(&buffer, err, &d);
        try std.testing.expect(std.mem.indexOf(u8, msg, "gs:// URLs are not supported directly (gs://my-bucket/file.parquet)") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "S3_ENDPOINT_URL=https://storage.googleapis.com") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "S3_REGION=auto") != null);
        try std.testing.expect(std.mem.indexOf(u8, msg, "S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY") != null);
    }

    // 5. ListLengthMismatch names both lengths when recorded, and falls back otherwise.
    {
        var d: Diag = .{};
        try std.testing.expectEqualStrings(
            "zpq query: vector distance arguments must have the same length\n",
            printed(&buffer, error.ListLengthMismatch, &d),
        );
        d.list_mismatch.record(768, 384);
        try std.testing.expectEqualStrings(
            "zpq query: vector distance arguments must have the same length (768 and 384)\n",
            printed(&buffer, error.ListLengthMismatch, &d),
        );
    }
}

fn causeName(diag: *const Diag) []const u8 {
    return if (diag.cause) |c| @errorName(c) else "unknown";
}

test "the default test scratch root is separator-free components, joined once" {
    // A component spelled `a/b` meets the platform's separator in the path built under it, and a Windows verbatim
    // path that mixes the two cannot be opened. Checked on every host: the mix is in the spelling, not in Windows.
    for (@import("test_scratch.zig").default_root) |component| {
        try std.testing.expect(std.mem.indexOfAny(u8, component, "/\\") == null);
    }
}
