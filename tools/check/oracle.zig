//! The one oracle: the DuckDB 2.0 CLI, one process per question, with an optional answer cache.
//!
//! DuckDB runs with no init file (`-no-init`: ~/.duckdbrc could change any default) and only TZ, LC_ALL=C and PATH
//! in its environment. A cache key is that configuration, the DuckDB binary's sha256, the SQL verbatim, and the
//! sha256 of every file a quoted literal in it names (a glob by its sorted matches), each with its absolute path:
//! the answer may depend on the path, so the key never drops it. Literals are found by lexing the SQL, so a quote in
//! a comment, a doubled quote or a quoted identifier cannot hide a file. A named file that cannot be hashed, or a
//! literal using `?` or `[` (a glob this key cannot list), makes the question uncacheable. An entry is used only
//! when its stored key matches exactly, its answer matches its stored digest, and the answer decodes; anything
//! else is a miss that asks DuckDB again. Commit runs use the cache; full runs pass no cache directory. Hits across
//! worktrees come from the runner's fixed work directory, not from the key.

const std = @import("std");
const compare = @import("compare.zig");

pub const Answer = struct {
    names: []const []const u8 = &.{},
    types: []const []const u8 = &.{},
    rows: []const std.json.ObjectMap = &.{},
    /// DuckDB refused: its stderr.
    refused: ?[]const u8 = null,
};

pub const Oracle = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    duckdb: []const u8,
    duckdb_sha: [64]u8,
    /// False when the binary is absent: golden-only runs (the release smoke) need no oracle, and any question fails.
    present: bool = true,
    tz: []const u8,
    cache_dir: ?[]const u8,
    hits: usize = 0,
    misses: usize = 0,
    /// DuckDB's worker threads, part of every key. One by default: parallel float sums fold in varying order.
    threads: u16 = 1,
    /// File hashes already taken, by path, for a long-lived oracle (`zpq-check compare`). Null: hash every time.
    memo: ?*Memo = null,

    /// `tz` is the zone DuckDB runs in: UTC when the caller has none, never the host's unstated default.
    pub fn init(
        gpa: std.mem.Allocator,
        io: std.Io,
        duckdb: []const u8,
        cache_dir: ?[]const u8,
        tz: []const u8,
    ) !Oracle {
        return .{
            .gpa = gpa,
            .io = io,
            .duckdb = duckdb,
            .duckdb_sha = fileSha(gpa, io, duckdb) catch |err| switch (err) {
                error.FileNotFound => @splat('0'),
                else => return err,
            },
            .present = if (std.Io.Dir.cwd().access(io, duckdb, .{})) |_| true else |_| false,
            .tz = if (tz.len == 0) "UTC" else tz,
            .cache_dir = cache_dir,
        };
    }

    fn run(self: *Oracle, args: []const []const u8) !Captured {
        if (!self.present) return error.NoOracle;
        var env = std.process.Environ.Map.init(self.gpa);
        defer env.deinit();
        try env.put("TZ", self.tz);
        try env.put("LC_ALL", "C");
        if (std.c.getenv("PATH")) |path| try env.put("PATH", std.mem.span(path));
        var argv: std.ArrayList([]const u8) = .empty;
        defer argv.deinit(self.gpa);
        try argv.appendSlice(self.gpa, &.{ self.duckdb, "-no-agent", "-no-init" });
        try argv.appendSlice(self.gpa, args);
        return captureEnv(self.gpa, self.io, argv.items, &env);
    }

    /// Run `sql`, a single SELECT, and its DESCRIBE. Results live in `arena`.
    pub fn ask(self: *Oracle, arena: std.mem.Allocator, sql: []const u8) !Answer {
        return self.askAfter(arena, "", sql);
    }

    /// `ask` after `setup` statements (views, macros, settings) that print nothing.
    pub fn askAfter(self: *Oracle, arena: std.mem.Allocator, setup: []const u8, sql: []const u8) !Answer {
        const raw = try self.rawAnswer(arena, setup, sql);
        return decode(arena, raw);
    }

    /// Execute statements for their side effects (fixture COPY). Never cached.
    pub fn exec(self: *Oracle, sql: []const u8) !void {
        const out = try self.run(&.{ "-c", sql });
        defer self.gpa.free(out.stdout);
        defer self.gpa.free(out.stderr);
        if (out.code != 0) {
            std.debug.print("duckdb: {s}\n", .{out.stderr});
            return error.DuckDb;
        }
    }

    fn rawAnswer(self: *Oracle, arena: std.mem.Allocator, setup: []const u8, sql: []const u8) ![]const u8 {
        // Hashing every named file is the cost of a key: an uncached run never pays it.
        const material = if (self.cache_dir == null) null else try self.keyMaterialAfter(arena, setup, sql);
        var path: ?[]const u8 = null;
        if (self.cache_dir) |dir| if (material) |m| {
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(m, &digest, .{});
            path = try std.fmt.allocPrint(arena, "{s}/{s}.json", .{ dir, &std.fmt.bytesToHex(digest, .lower) });
            if (self.lookup(arena, path.?, m)) |hit| {
                self.hits += 1;
                return hit;
            }
        };
        self.misses += 1;
        const full = try std.fmt.allocPrint(arena, "SET threads={d}; {s}\nDESCRIBE {s}; {s}", .{
            self.threads,
            setup,
            sql,
            sql,
        });
        const out = try self.run(&.{ "-json", "-c", full });
        defer self.gpa.free(out.stdout);
        defer self.gpa.free(out.stderr);
        const raw = if (out.code == 0)
            try std.fmt.allocPrint(arena, "O{s}", .{out.stdout})
        else
            try std.fmt.allocPrint(arena, "E{s}", .{std.mem.trim(u8, out.stderr, " \t\r\n")});
        if (path) |p| self.store(arena, p, material.?, raw) catch |err|
            std.debug.print("oracle cache: {s}\n", .{@errorName(err)});
        return raw;
    }

    fn lookup(self: *Oracle, arena: std.mem.Allocator, path: []const u8, material: []const u8) ?[]const u8 {
        const text = std.Io.Dir.cwd().readFileAlloc(self.io, path, arena, .limited(256 << 20)) catch return null;
        const Entry = struct { material: []const u8, answer: []const u8, answer_sha256: []const u8 };
        const entry = std.json.parseFromSliceLeaky(Entry, arena, text, .{}) catch return null;
        if (!std.mem.eql(u8, entry.material, material)) return null;
        if (!std.mem.eql(u8, entry.answer_sha256, &sha(entry.answer))) return null;
        if (entry.answer.len == 0 or (entry.answer[0] != 'O' and entry.answer[0] != 'E')) return null;
        _ = decode(arena, entry.answer) catch return null;
        return entry.answer;
    }

    fn store(self: *Oracle, arena: std.mem.Allocator, path: []const u8, material: []const u8, raw: []const u8) !void {
        try std.Io.Dir.cwd().createDirPath(self.io, self.cache_dir.?);
        const text = try std.json.Stringify.valueAlloc(
            arena,
            .{
                .material = material,
                .answer = raw,
                .answer_sha256 = &sha(raw),
            },
            .{},
        );
        const tmp = try std.fmt.allocPrint(arena, "{s}.{d}.tmp", .{ path, std.c.getpid() });
        try std.Io.Dir.cwd().writeFile(self.io, .{ .sub_path = tmp, .data = text });
        try std.Io.Dir.cwd().rename(tmp, std.Io.Dir.cwd(), path, self.io);
    }

    /// The bytes that decide an answer, or null when the question cannot be keyed (no cache then).
    pub fn keyMaterial(self: *Oracle, arena: std.mem.Allocator, sql: []const u8) !?[]const u8 {
        return self.keyMaterialAfter(arena, "", sql);
    }

    fn keyMaterialAfter(self: *Oracle, arena: std.mem.Allocator, setup: []const u8, sql: []const u8) !?[]const u8 {
        var files: std.ArrayList(u8) = .empty;
        if (!try self.scan(arena, setup, &files) or !try self.scan(arena, sql, &files)) return null;
        return try std.fmt.allocPrint(
            arena,
            "zpq-oracle v4\nduckdb {s} -no-agent -no-init threads={d}\nTZ={s} LC_ALL=C\nsetup {d}:{s}\nsql {d}:{s}\n{s}",
            .{ &self.duckdb_sha, self.threads, self.tz, setup.len, setup, sql.len, sql, files.items },
        );
    }

    /// One `file` line in `files` for every quoted literal in `text` that names a file. False: unkeyable.
    fn scan(self: *Oracle, arena: std.mem.Allocator, text: []const u8, files: *std.ArrayList(u8)) !bool {
        // DuckDB ends a `--` comment at a lone carriage return, this scanner only at a newline: refuse the question.
        if (std.mem.indexOfScalar(u8, text, '\r') != null) return false;
        var i: usize = 0;
        while (i < text.len) {
            const c = text[i];
            if (c == '-' and std.mem.startsWith(u8, text[i..], "--")) {
                i = std.mem.indexOfScalarPos(u8, text, i, '\n') orelse text.len;
            } else if (c == '/' and std.mem.startsWith(u8, text[i..], "/*")) {
                // Block comments nest, as in DuckDB.
                var depth: usize = 0;
                while (i < text.len) {
                    if (std.mem.startsWith(u8, text[i..], "/*")) {
                        depth += 1;
                        i += 2;
                    } else if (std.mem.startsWith(u8, text[i..], "*/")) {
                        depth -= 1;
                        i += 2;
                        if (depth == 0) break;
                    } else i += 1;
                }
                if (depth != 0) return false;
            } else if (c == '"') {
                // A quoted identifier can name a file (`FROM "dir/f.parquet"`): hash it as a literal would be. One
                // used as a function name is not scanned.
                const end = closing(text, i, '"') orelse return false;
                const raw = text[i + 1 .. end];
                const name = if (std.mem.indexOf(u8, raw, "\"\"") == null) raw else try std.mem.replaceOwned(u8, arena, raw, "\"\"", "\"");
                if (!try self.keyFile(arena, name, files)) return false;
                i = end + 1;
                const k = skipTrivia(text, i);
                if (k < text.len and text[k] == '(') return false;
            } else if (c == '\'') {
                // E'..' and U&'..' have escapes this scanner does not undo.
                if (i > 0 and (text[i - 1] == '&' or (std.ascii.toLower(text[i - 1]) == 'e' and
                    (i < 2 or !isWordChar(text[i - 2]))))) return false;
                const end = closing(text, i, '\'') orelse return false;
                const raw = text[i + 1 .. end];
                const literal = if (std.mem.indexOf(u8, raw, "''") == null) raw else try std.mem.replaceOwned(u8, arena, raw, "''", "'");
                if (!try self.keyFile(arena, literal, files)) return false;
                i = end + 1;
            } else if (c == '$') {
                // Dollar quoting (`$$..$$`, `$tag$..$tag$`) is not scanned; a `$1` parameter is fine.
                if (i + 1 < text.len and text[i + 1] == '$') return false;
                var j = i + 1;
                while (j < text.len and isWordChar(text[j])) j += 1;
                if (j > i + 1 and !std.ascii.isDigit(text[i + 1]) and j < text.len and text[j] == '$') return false;
                i += 1;
            } else if (isWordChar(c)) {
                var j = i;
                while (j < text.len and isWordChar(text[j])) j += 1;
                const word = text[i..j];
                // Functions that can show a file's modification time or size, which the key does not hold.
                inline for (.{ "glob", "read_blob", "read_text", "last_modified" }) |w| {
                    if (std.ascii.eqlIgnoreCase(word, w)) return false;
                }
                // A file reader's arguments must be plain: a computed path (`'dir/' || 'f'`, `concat(..)`, a column)
                // names a file this scanner never sees.
                if (isFileReader(word)) {
                    const k = skipTrivia(text, j);
                    if (k < text.len and text[k] == '(' and !plainArgs(text, k)) return false;
                }
                i = j;
            } else i += 1;
        }
        return true;
    }

    /// One `file` line for `name` when it names a file. False: unkeyable.
    fn keyFile(self: *Oracle, arena: std.mem.Allocator, name: []const u8, files: *std.ArrayList(u8)) !bool {
        switch (try self.contentOf(arena, name)) {
            .not_a_file => {},
            .unhashable => return false,
            .hashed => |h| try files.print(arena, "file {d}:{s} {s}\n", .{ name.len, name, h }),
        }
        return true;
    }

    const Content = union(enum) { not_a_file, unhashable, hashed: []const u8 };

    fn hashOf(self: *Oracle, path: []const u8) ![64]u8 {
        const memo = self.memo orelse return fileSha(self.gpa, self.io, path);
        const st = try std.Io.Dir.cwd().statFile(self.io, path, .{});
        const id: Memo.Id = .{ .inode = st.inode, .size = st.size, .mtime = st.mtime.nanoseconds };
        if (memo.files.get(path)) |e| if (std.meta.eql(e.id, id)) return e.sha;
        const h = try fileSha(self.gpa, self.io, path);
        try memo.files.put(memo.arena, try memo.arena.dupe(u8, path), .{ .id = id, .sha = h });
        return h;
    }

    fn contentOf(self: *Oracle, arena: std.mem.Allocator, literal: []const u8) !Content {
        if (literal.len == 0) return .not_a_file;
        // Only a last-component `*` is expanded here; `?` and `[..]` would match files this key never lists.
        if (std.mem.indexOfAny(u8, literal, "?[") != null) return .unhashable;
        if (std.mem.indexOfScalar(u8, literal, '*') == null) {
            // A symlink's target can change under an unchanged path; the key holds the target's bytes only now.
            if (std.Io.Dir.cwd().statFile(self.io, literal, .{ .follow_symlinks = false })) |st| {
                if (st.kind == .sym_link) return .unhashable;
            } else |_| {}
            const h = self.hashOf(literal) catch |err| return switch (err) {
                error.FileNotFound, error.IsDir, error.NotDir, error.NameTooLong, error.BadPathName => .not_a_file,
                else => .unhashable,
            };
            return .{ .hashed = try arena.dupe(u8, &h) };
        }
        const matches = globFiles(arena, self.io, literal) catch return .unhashable;
        if (matches.len == 0) return .not_a_file;
        var out: std.ArrayList(u8) = .empty;
        for (matches) |m| {
            const h = self.hashOf(m) catch return .unhashable;
            try out.print(arena, "{s}={s} ", .{ m, &h });
        }
        return .{ .hashed = out.items };
    }
};

fn isWordChar(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_';
}

/// The index of the first byte at or after `i` that is not whitespace or inside a comment: DuckDB allows both between
/// a function's name and its `(`.
fn skipTrivia(text: []const u8, start: usize) usize {
    var i = start;
    while (i < text.len) {
        if (std.ascii.isWhitespace(text[i])) {
            i += 1;
        } else if (std.mem.startsWith(u8, text[i..], "--")) {
            i = std.mem.indexOfScalarPos(u8, text, i, '\n') orelse text.len;
        } else if (std.mem.startsWith(u8, text[i..], "/*")) {
            var depth: usize = 0;
            while (i < text.len) {
                if (std.mem.startsWith(u8, text[i..], "/*")) {
                    depth += 1;
                    i += 2;
                } else if (std.mem.startsWith(u8, text[i..], "*/")) {
                    depth -= 1;
                    i += 2;
                    if (depth == 0) break;
                } else i += 1;
            }
        } else break;
    }
    return i;
}

/// A table function that opens the files its arguments name.
fn isFileReader(w: []const u8) bool {
    const lower = std.ascii.startsWithIgnoreCase;
    return lower(w, "read_") or lower(w, "parquet_") or std.ascii.endsWithIgnoreCase(w, "_scan") or
        std.ascii.eqlIgnoreCase(w, "sniff_csv");
}

/// Whether the argument list opening at `text[open]` holds only string literals, numbers, `true`/`false`/`null`,
/// option names (`name = value`, `name := value`), lists and struct braces: no operator, call, column or quoted name.
fn plainArgs(text: []const u8, open: usize) bool {
    var i = open + 1;
    while (i < text.len) {
        const c = text[i];
        if (std.ascii.isWhitespace(c) or c == ',' or c == '[' or c == ']' or c == '{' or c == '}' or c == ':' or c == '=') {
            i += 1;
        } else if (c == ')') {
            return true;
        } else if (c == '\'') {
            if (i > 0 and (isWordChar(text[i - 1]) or text[i - 1] == '&')) return false;
            i = (closing(text, i, '\'') orelse return false) + 1;
        } else if (std.ascii.isDigit(c)) {
            while (i < text.len and (std.ascii.isDigit(text[i]) or text[i] == '.')) i += 1;
        } else if (isWordChar(c)) {
            var j = i;
            while (j < text.len and isWordChar(text[j])) j += 1;
            const word = text[i..j];
            var k = j;
            while (k < text.len and std.ascii.isWhitespace(text[k])) k += 1;
            const named = k < text.len and (text[k] == '=' or (text[k] == ':' and k + 1 < text.len and text[k + 1] == '='));
            const constant = std.ascii.eqlIgnoreCase(word, "true") or std.ascii.eqlIgnoreCase(word, "false") or
                std.ascii.eqlIgnoreCase(word, "null");
            if (!named and !constant) return false;
            i = j;
        } else return false;
    }
    return false;
}

/// Index of the quote closing the one at `open`, undoing a doubled quote; null when unterminated.
fn closing(text: []const u8, open: usize, quote: u8) ?usize {
    var j = open + 1;
    while (true) {
        j = std.mem.indexOfScalarPos(u8, text, j, quote) orelse return null;
        if (j + 1 < text.len and text[j + 1] == quote) j += 2 else return j;
    }
}

/// A file is hashed again when its inode, size or mtime moves; the caller keeps inputs immutable otherwise.
pub const Memo = struct {
    arena: std.mem.Allocator,
    files: std.StringHashMapUnmanaged(struct { id: Id, sha: [64]u8 }) = .empty,

    const Id = struct { inode: std.Io.File.INode, size: u64, mtime: i96 };
};

fn sha(bytes: []const u8) [64]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

/// Files matching a pattern whose `*` wildcards are in the last path component, sorted.
pub fn globFiles(arena: std.mem.Allocator, io: std.Io, pattern: []const u8) ![]const []const u8 {
    const slash = std.mem.lastIndexOfScalar(u8, pattern, '/');
    const dir_path = if (slash) |s| pattern[0..s] else ".";
    const base = if (slash) |s| pattern[s + 1 ..] else pattern;
    if (std.mem.indexOfScalar(u8, dir_path, '*') != null) return error.UnsupportedGlob;
    var dir = std.Io.Dir.cwd().openDir(io, dir_path, .{ .iterate = true }) catch return &.{};
    defer dir.close(io);
    var names: std.ArrayList([]const u8) = .empty;
    var it = dir.iterate();
    while (try it.next(io)) |entry| {
        if (!wildMatch(base, entry.name)) continue;
        // DuckDB lists a symlink among the matches; its target is not hashed here.
        if (entry.kind == .sym_link) return error.UnsupportedGlob;
        if (entry.kind != .file) continue;
        try names.append(arena, try std.fmt.allocPrint(arena, "{s}/{s}", .{ dir_path, entry.name }));
    }
    std.mem.sort([]const u8, names.items, {}, compare.lessText);
    return names.items;
}

fn wildMatch(pattern: []const u8, name: []const u8) bool {
    const star = std.mem.indexOfScalar(u8, pattern, '*') orelse return std.mem.eql(u8, pattern, name);
    const head = pattern[0..star];
    if (!std.mem.startsWith(u8, name, head)) return false;
    const rest = pattern[star + 1 ..];
    var i: usize = head.len;
    while (i <= name.len) : (i += 1) if (wildMatch(rest, name[i..])) return true;
    return false;
}

/// sha256 of a file's bytes, streamed: no size limit.
pub fn fileSha(gpa: std.mem.Allocator, io: std.Io, path: []const u8) ![64]u8 {
    _ = gpa;
    var file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    if ((try file.stat(io)).kind == .directory) return error.IsDir;
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    var buf: [1 << 16]u8 = undefined;
    var reader = file.reader(io, &buf);
    var chunk: [1 << 16]u8 = undefined;
    while (true) {
        const n = try reader.interface.readSliceShort(&chunk);
        if (n == 0) break;
        hasher.update(chunk[0..n]);
    }
    var digest: [32]u8 = undefined;
    hasher.final(&digest);
    return std.fmt.bytesToHex(digest, .lower);
}

/// Split DuckDB's -json output (one top-level array per statement) and decode DESCRIBE + rows.
fn decode(arena: std.mem.Allocator, raw: []const u8) !Answer {
    if (raw[0] == 'E') return .{ .refused = raw[1..] };
    const arrays = try topLevelArrays(arena, raw[1..]);
    if (arrays.len < 2) return error.BadOracleOutput;
    const describe = try compare.parse(arena, arrays[arrays.len - 2]);
    const rows = try compare.parse(arena, arrays[arrays.len - 1]);
    const n = describe.array.items.len;
    const names = try arena.alloc([]const u8, n);
    const types = try arena.alloc([]const u8, n);
    for (describe.array.items, 0..) |row, i| {
        names[i] = row.object.get("column_name").?.string;
        types[i] = row.object.get("column_type").?.string;
    }
    const out = try arena.alloc(std.json.ObjectMap, rows.array.items.len);
    for (rows.array.items, 0..) |row, i| out[i] = row.object;
    return .{ .names = names, .types = types, .rows = out };
}

fn topLevelArrays(arena: std.mem.Allocator, text: []const u8) ![]const []const u8 {
    var out: std.ArrayList([]const u8) = .empty;
    var depth: usize = 0;
    var start: usize = 0;
    var in_string = false;
    var i: usize = 0;
    while (i < text.len) : (i += 1) {
        const c = text[i];
        if (in_string) {
            if (c == '\\') i += 1 else if (c == '"') in_string = false;
            continue;
        }
        switch (c) {
            '"' => in_string = true,
            '[' => {
                if (depth == 0) start = i;
                depth += 1;
            },
            ']' => {
                if (depth == 0) return error.BadOracleOutput;
                depth -= 1;
                if (depth == 0) try out.append(arena, text[start .. i + 1]);
            },
            else => {},
        }
    }
    if (depth != 0) return error.BadOracleOutput;
    return out.items;
}

pub const Captured = struct {
    code: u8,
    stdout: []u8,
    stderr: []u8,
    /// Killed by a signal: never an answer and never an acceptable refusal.
    signaled: bool = false,
};

pub fn capture(gpa: std.mem.Allocator, io: std.Io, argv: []const []const u8) !Captured {
    return captureEnv(gpa, io, argv, null);
}

/// Run `argv` to completion; `env` replaces the child's environment when given.
pub fn captureEnv(
    gpa: std.mem.Allocator,
    io: std.Io,
    argv: []const []const u8,
    env: ?*const std.process.Environ.Map,
) !Captured {
    return captureTimed(gpa, io, argv, env, null);
}

/// Exit code of a child stopped at its deadline, the same code coreutils `timeout` uses, so callers read it the same
/// way.
pub const timed_out_code: u8 = 124;

/// `captureEnv` with a deadline: a child still running after `timeout_s` seconds is killed with its process group
/// (SIGKILL, so every pipe writer is gone and the reads drain normally) and reported as exit `timed_out_code`. No
/// external `timeout` command (macOS has none).
pub fn captureTimed(
    gpa: std.mem.Allocator,
    io: std.Io,
    argv: []const []const u8,
    env: ?*const std.process.Environ.Map,
    timeout_s: ?u64,
) !Captured {
    var child = std.process.spawn(io, .{
        .argv = argv,
        .stdin = .ignore,
        .stdout = .pipe,
        .stderr = .pipe,
        .environ_map = env,
        // A timed child leads its own process group, so the deadline kills it with everything it started (as `timeout`
        // does).
        .pgid = if (timeout_s != null) 0 else null,
    }) catch |err| {
        if (err == error.FileNotFound) std.debug.print("cannot start {s}: FileNotFound\n", .{argv[0]});
        return err;
    };
    var multi_reader_buffer: std.Io.File.MultiReader.Buffer(2) = undefined;
    var multi_reader: std.Io.File.MultiReader = undefined;
    multi_reader.init(gpa, io, multi_reader_buffer.toStreams(), &.{ child.stdout.?, child.stderr.? });
    defer multi_reader.deinit();
    const deadline: std.Io.Timeout = if (timeout_s) |s|
        (std.Io.Timeout{ .duration = .{ .raw = .fromSeconds(@intCast(s)), .clock = .awake } }).toDeadline(io)
    else
        .none;
    var timed_out = false;
    while (true) {
        multi_reader.fill(4096, if (timed_out) .none else deadline) catch |err| switch (err) {
            error.EndOfStream => break,
            error.Timeout => {
                timed_out = true;
                std.posix.kill(-child.id.?, .KILL) catch {};
                continue;
            },
            else => return err,
        };
    }
    const term = try child.wait(io);
    const code: u8 = if (timed_out) timed_out_code else switch (term) {
        .exited => |c| c,
        else => 255,
    };
    return .{
        .code = code,
        .signaled = !timed_out and term != .exited,
        .stdout = try multi_reader.toOwnedSlice(0),
        .stderr = try multi_reader.toOwnedSlice(1),
    };
}

const testing = std.testing;

/// A stand-in DuckDB that answers one row (`value`), and logs its arguments and environment to `calls`.
fn fakeDuck(io: std.Io, dir: []const u8, value: []const u8) ![]const u8 {
    const path = try std.fmt.allocPrint(testing.allocator, "{s}/duckdb", .{dir});
    const script = try std.fmt.allocPrint(testing.allocator,
        \\#!/bin/sh
        \\echo "call $* TZ=$TZ LC_ALL=$LC_ALL HOME=$HOME" >> {s}/calls
        \\echo '[{{"column_name":"a","column_type":"INTEGER"}}]'
        \\echo '[{{"a":{s}}}]'
        \\
    , .{ dir, value });
    defer testing.allocator.free(script);
    try std.Io.Dir.cwd().writeFile(
        io,
        .{
            .sub_path = path,
            .data = script,
            .flags = .{ .permissions = .fromMode(0o755) },
        },
    );
    return path;
}

fn callLog(io: std.Io, arena: std.mem.Allocator, dir: []const u8) ![]const u8 {
    const p = try std.fmt.allocPrint(arena, "{s}/calls", .{dir});
    return std.Io.Dir.cwd().readFileAlloc(io, p, arena, .limited(1 << 20)) catch "";
}

fn calls(io: std.Io, arena: std.mem.Allocator, dir: []const u8) !usize {
    // The question spans lines (setup, then the SQL and its DESCRIBE): count the calls, not the lines.
    return std.mem.count(u8, try callLog(io, arena, dir), "call -no-agent");
}

const Sandbox = struct {
    tmp: @import("zpq").test_scratch.TmpDir,
    arena_state: std.heap.ArenaAllocator,
    root: []const u8 = "",

    fn init() !Sandbox {
        var b: Sandbox = .{ .tmp = @import("zpq").test_scratch.tmpDir(.{}), .arena_state = .init(testing.allocator) };
        b.root = try std.fmt.allocPrint(b.arena_state.allocator(), "{s}", .{b.tmp.path});
        return b;
    }
    fn deinit(b: *Sandbox) void {
        b.arena_state.deinit();
        b.tmp.cleanup();
    }
    fn file(b: *Sandbox, name: []const u8, data: []const u8) ![]const u8 {
        const path = try std.fmt.allocPrint(b.arena_state.allocator(), "{s}/{s}", .{ b.root, name });
        try std.Io.Dir.cwd().writeFile(testing.io, .{ .sub_path = path, .data = data });
        return path;
    }
};

fn entryPath(o: *Oracle, a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    const m = (try o.keyMaterial(a, sql)).?;
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(m, &digest, .{});
    return std.fmt.allocPrint(a, "{s}/{s}.json", .{ o.cache_dir.?, &std.fmt.bytesToHex(digest, .lower) });
}

test "the cache never answers for other inputs: changed files, binaries or zones miss" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    const cache = try std.fmt.allocPrint(a, "{s}/cache", .{box.root});
    const fixture = try box.file("f.parquet", "one");
    const sql = try std.fmt.allocPrint(a, "SELECT a FROM '{s}'", .{fixture});

    var o = try Oracle.init(testing.allocator, io, duck, cache, "");
    _ = try o.ask(a, sql);
    _ = try o.ask(a, sql);
    try testing.expectEqual(@as(usize, 1), try calls(io, a, box.root));
    try testing.expectEqual(@as(usize, 1), o.hits);
    // The same SQL over different bytes is a different question.
    _ = try box.file("f.parquet", "two");
    _ = try o.ask(a, sql);
    try testing.expectEqual(@as(usize, 2), try calls(io, a, box.root));
    // Another DuckDB binary never reuses this one's answers.
    var box2 = try Sandbox.init();
    defer box2.deinit();
    const duck2 = try fakeDuck(io, box2.root, "2");
    defer testing.allocator.free(duck2);
    var o2 = try Oracle.init(testing.allocator, io, duck2, cache, "");
    const other = try o2.ask(a, sql);
    try testing.expectEqualStrings("2", other.rows[0].get("a").?.number_string);
    // Nor does another time zone.
    var o3 = try Oracle.init(testing.allocator, io, duck, cache, "America/Chicago");
    const before = try calls(io, a, box.root);
    _ = try o3.ask(a, sql);
    try testing.expectEqual(before + 1, try calls(io, a, box.root));
}

test "a truncated, foreign, corrupted or undecodable entry is a miss that asks DuckDB again" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "42");
    defer testing.allocator.free(duck);
    var o = try Oracle.init(testing.allocator, io, duck, try std.fmt.allocPrint(a, "{s}/cache", .{box.root}), "");
    const sql = try std.fmt.allocPrint(a, "SELECT a FROM '{s}'", .{try box.file("f.parquet", "x")});
    _ = try o.ask(a, sql);
    const entry = try entryPath(&o, a, sql);
    const good = try std.Io.Dir.cwd().readFileAlloc(io, entry, a, .limited(1 << 20));
    const material = try std.json.Stringify.valueAlloc(a, (try o.keyMaterial(a, sql)).?, .{});
    const bad = [_][]const u8{
        "",
        "{\"material\":",
        "{\"material\":\"other\",\"answer\":\"O[][]\",\"answer_sha256\":\"x\"}",
        // The answer changed under an intact key: its digest no longer matches.
        try std.mem.replaceOwned(u8, a, good, "\"a\\\":42", "\"a\\\":43"),
        // A malformed answer whose digest matches: it must not decode into a hit.
        try std.fmt.allocPrint(a, "{{\"material\":{s},\"answer\":\"O[\",\"answer_sha256\":\"{s}\"}}", .{
            material,
            &sha("O["),
        }),
    };
    try testing.expect(!std.mem.eql(u8, bad[3], good));
    for (bad) |text| {
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = entry, .data = text });
        const before = try calls(io, a, box.root);
        const got = try o.ask(a, sql);
        try testing.expectEqual(before + 1, try calls(io, a, box.root));
        try testing.expectEqualStrings("42", got.rows[0].get("a").?.number_string);
    }
}

fn keyOf(o: *Oracle, a: std.mem.Allocator, comptime fmt: []const u8, args: anytype) !?[]const u8 {
    return o.keyMaterial(a, try std.fmt.allocPrint(a, fmt, args));
}

test "the key holds each file's absolute path and hash, and the SQL as written" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    var box2 = try Sandbox.init();
    defer box2.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try Oracle.init(testing.allocator, io, duck, null, "");
    const f = try box.file("f.parquet", "same");
    const g = try box.file("g.parquet", "same");
    const f2 = try box2.file("f.parquet", "same");
    const k = (try keyOf(&o, a, "SELECT count(*) AS n FROM '{s}'", .{f})).?;
    try testing.expect(std.mem.startsWith(u8, k, "zpq-oracle v4\n"));
    try testing.expect(std.mem.indexOf(u8, k, f) != null and std.mem.indexOf(u8, k, &sha("same")) != null);
    // Verify 3: nothing is rewritten, so no token can stand for two things.
    try testing.expect(std.mem.indexOf(u8, k, try std.fmt.allocPrint(a, "FROM '{s}'", .{f})) != null);
    // Round 1 #1: an equal-content file at another path is another question, and so is a predicate naming it.
    const kg = (try keyOf(&o, a, "SELECT count(*) AS n FROM '{s}'", .{g})).?;
    try testing.expect(!std.mem.eql(u8, k, kg));
    const pf = (try keyOf(&o, a, "SELECT count(*) FROM read_parquet('{s}/*.parquet', filename=true) WHERE filename = '{s}'", .{ box.root, f })).?;
    const pg = (try keyOf(&o, a, "SELECT count(*) FROM read_parquet('{s}/*.parquet', filename=true) WHERE filename = '{s}'", .{ box.root, g })).?;
    try testing.expect(!std.mem.eql(u8, pf, pg));
    // Verify 1, 2, 5: the same bytes under another root are another question, whatever the SQL does with the path:
    // a string function on the file-name column, a path built beside the table path, a Hive partition in the directory.
    inline for (.{
        "SELECT length(t.filename) AS n FROM read_parquet('{0s}', filename=true) AS t",
        "SELECT '/w' || '/a-other/f' AS p FROM read_parquet('{0s}') LIMIT 1",
        "SELECT year AS y FROM read_parquet('{0s}', hive_partitioning=true)",
    }) |sql| {
        const x = (try keyOf(&o, a, sql, .{f})).?;
        const y = (try keyOf(&o, a, sql, .{f2})).?;
        try testing.expect(!std.mem.eql(u8, x, y));
    }
    // Round 1 #3, Verify 3: placeholder-looking text in the SQL is only text.
    const lookalike = (try keyOf(&o, a, "SELECT count(*) AS n FROM '<file#0:{s}>'", .{&sha("same")})).?;
    try testing.expect(!std.mem.eql(u8, k, lookalike));
    const t1 = (try o.keyMaterial(a, "SELECT '/w/a/f' = ('$' || 'ROOT/f') AS b")).?;
    const t2 = (try o.keyMaterial(a, "SELECT '$ROOT/f' = ('$' || 'ROOT/f') AS b")).?;
    try testing.expect(!std.mem.eql(u8, t1, t2));
    // Round 1 #4: a bare glob, an absolute glob and two patterns in one directory are different questions.
    const bare = (try o.keyMaterial(a, "SELECT filename FROM read_parquet('*.parquet', filename=true)")).?;
    const abs1 = (try keyOf(&o, a, "SELECT filename FROM read_parquet('{s}/*.parquet', filename=true)", .{box.root})).?;
    const abs2 = (try keyOf(&o, a, "SELECT filename FROM read_parquet('{s}/f*.parquet', filename=true)", .{box.root})).?;
    try testing.expect(!std.mem.eql(u8, bare, abs1) and !std.mem.eql(u8, abs1, abs2));
    // A glob is keyed by its matches' names and bytes.
    _ = try box.file("g.parquet", "changed");
    try testing.expect(!std.mem.eql(u8, abs1, (try keyOf(&o, a, "SELECT filename FROM read_parquet('{s}/*.parquet', filename=true)", .{box.root})).?));
}

test "the same fixtures at the same path hit from another oracle, and an answer naming the path is the path asked" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    var box2 = try Sandbox.init();
    defer box2.deinit();
    const a = box.arena_state.allocator();
    const cache = try std.fmt.allocPrint(a, "{s}/cache", .{box.root});
    const f = try box.file("f.parquet", "same");
    const f2 = try box2.file("f.parquet", "same");
    // Round 1 #2: data that looks like a path under the asked file is returned as stored, never rewritten.
    const duck = try fakeDuck(io, box.root, try std.fmt.allocPrint(a, "\"{s}.backup\"", .{f}));
    defer testing.allocator.free(duck);
    const sql = "SELECT a FROM read_parquet('{s}', filename=true)";
    var o = try Oracle.init(testing.allocator, io, duck, cache, "");
    var o2 = try Oracle.init(testing.allocator, io, duck, cache, "");
    const first = try o.ask(a, try std.fmt.allocPrint(a, sql, .{f}));
    const again = try o2.ask(a, try std.fmt.allocPrint(a, sql, .{f}));
    try testing.expectEqual(@as(usize, 1), try calls(io, a, box.root));
    try testing.expectEqual(@as(usize, 1), o2.hits);
    try testing.expectEqualStrings(first.rows[0].get("a").?.string, again.rows[0].get("a").?.string);
    // The identical file at another path is another question: DuckDB is asked, not answered from the first.
    _ = try o2.ask(a, try std.fmt.allocPrint(a, sql, .{f2}));
    try testing.expectEqual(@as(usize, 2), try calls(io, a, box.root));
    try testing.expectEqual(@as(usize, 1), o2.hits);
}

test "a file literal is found in lexical context: comments, doubled quotes, quoted identifiers, odd names" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try Oracle.init(testing.allocator, io, duck, null, "");
    const f = try box.file("f.parquet", "one");
    const h = &sha("one");
    // Round 1 #5: an apostrophe in a comment must not pair with the path's quote.
    const k1 = (try keyOf(&o, a, "SELECT count(*) AS n /* it's intentional */ FROM '{s}'", .{f})).?;
    try testing.expect(std.mem.indexOf(u8, k1, h) != null);
    const k2 = (try keyOf(&o, a, "SELECT count(*) AS n -- it's\nFROM '{s}'", .{f})).?;
    try testing.expect(std.mem.indexOf(u8, k2, h) != null);
    const k3 = (try keyOf(&o, a, "SELECT 'don''t' AS s, count(*) FROM '{s}'", .{f})).?;
    try testing.expect(std.mem.indexOf(u8, k3, h) != null);
    const k4 = (try keyOf(&o, a, "SELECT \"it's\" /* /* nested */ ' */ FROM '{s}'", .{f})).?;
    try testing.expect(std.mem.indexOf(u8, k4, h) != null);
    // A filename with a quote is SQL-escaped by doubling, and still found; so is one with a newline.
    const quoted = try box.file("it's.parquet", "two");
    const doubled = try std.mem.replaceOwned(u8, a, quoted, "'", "''");
    const k5 = (try keyOf(&o, a, "SELECT count(*) FROM '{s}'", .{doubled})).?;
    try testing.expect(std.mem.indexOf(u8, k5, &sha("two")) != null);
    const nl = try box.file("a\nb.parquet", "three");
    const k6 = (try keyOf(&o, a, "SELECT count(*) FROM '{s}'", .{nl})).?;
    try testing.expect(std.mem.indexOf(u8, k6, &sha("three")) != null);
    // Escapes this scanner does not undo make the question uncacheable.
    try testing.expect((try keyOf(&o, a, "SELECT E'a\\'b' FROM '{s}'", .{f})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT $$x$$ FROM '{s}'", .{f})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT 1 FROM '{s}' /* open", .{f})) == null);
}

test "a literal with ? or [..] is uncacheable: its matches are not listed, with or without a directory" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try Oracle.init(testing.allocator, io, duck, null, "");
    _ = try box.file("f1.parquet", "one");
    // Round 1 #6, Verify 4
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM '{s}/f?.parquet'", .{box.root})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM '{s}/f[12].parquet'", .{box.root})) == null);
    try testing.expect((try o.keyMaterial(a, "SELECT count(*) FROM glob('f?')")) == null);
    try testing.expect((try o.keyMaterial(a, "SELECT count(*) FROM read_parquet('f[12]')")) == null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM '{s}/f*.parquet'", .{box.root})) != null);
    try testing.expect((try o.keyMaterial(a, "SELECT 1 AS q")) != null);
}

test "Verify 2: a file named in a way this scanner cannot follow, or a view of its metadata, is uncacheable" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try Oracle.init(testing.allocator, io, duck, null, "");
    const f = try box.file("tiny.parquet", "one");
    const h = &sha("one");
    // 1. A double-quoted table name is hashed like a literal; a CR ends a comment in DuckDB but not here.
    const q = (try keyOf(&o, a, "SELECT count(*) FROM \"{s}\"", .{f})).?;
    try testing.expect(std.mem.indexOf(u8, q, h) != null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) -- comment\rFROM '{s}'", .{f})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT \"read_parquet\"('{s}')", .{f})) == null);
    // 2. A computed path: the file DuckDB opens is never a literal.
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM read_parquet('{s}/' || 'tiny.parquet')", .{box.root})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM read_parquet(concat('{s}', '/tiny.parquet'))", .{box.root})) == null);
    try testing.expect((try o.keyMaterial(a, "SELECT count(*) FROM read_csv(p) t, (SELECT 'x' AS p)")) == null);
    // Verify 3: a comment between the reader's name and its `(` does not hide its arguments.
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM read_parquet /* fixture */ ('{s}/' || 'tiny.parquet')", .{box.root})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM read_parquet -- note\n ('{s}/' || 'tiny.parquet')", .{box.root})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM read_parquet /* a */ /* b */ ('{s}')", .{f})) != null);
    try testing.expect((try keyOf(&o, a, "SELECT \"read_parquet\" /* c */ ('{s}')", .{f})) == null);
    // Plain arguments stay cacheable: literals, lists, options.
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM read_parquet(['{s}'], filename=true, union_by_name = true)", .{f})) != null);
    // 4. Anything that can show a file's modification time or size.
    try testing.expect((try keyOf(&o, a, "SELECT last_modified FROM read_blob('{s}')", .{f})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT size FROM read_text('{s}')", .{f})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT * FROM GLOB('{s}')", .{f})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT last_modified FROM x", .{})) == null);
}

test "Verify 2: a symlink, named or matched by a glob, is uncacheable" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try Oracle.init(testing.allocator, io, duck, null, "");
    const target = try box.file("target.parquet", "one");
    const link = try std.fmt.allocPrint(a, "{s}/link.parquet", .{box.root});
    try std.Io.Dir.cwd().symLink(io, target, link, .{});
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM '{s}'", .{target})) != null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM '{s}'", .{link})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM '{s}/li*.parquet'", .{box.root})) == null);
    // A glob that matches only regular files is still keyed.
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM '{s}/ta*.parquet'", .{box.root})) != null);
}

test "a named file that cannot be hashed makes the question uncacheable" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try Oracle.init(testing.allocator, io, duck, try std.fmt.allocPrint(a, "{s}/cache", .{box.root}), "");
    const locked = try box.file("locked.parquet", "secret");
    try std.Io.Dir.cwd().setFilePermissions(io, locked, .fromMode(0o000), .{});
    defer std.Io.Dir.cwd().setFilePermissions(io, locked, .fromMode(0o644), .{}) catch {};
    const sql = try std.fmt.allocPrint(a, "SELECT a FROM '{s}'", .{locked});
    if (std.c.getuid() == 0) return error.SkipZigTest; // root reads any file
    try testing.expect((try o.keyMaterial(a, sql)) == null);
    _ = try o.ask(a, sql);
    _ = try o.ask(a, sql);
    try testing.expectEqual(@as(usize, 2), try calls(io, a, box.root));
    try testing.expectEqual(@as(usize, 0), o.hits);
}

test "DuckDB runs without an init file, in a pinned environment that the key names" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try Oracle.init(testing.allocator, io, duck, null, "");
    _ = try o.ask(a, "SELECT 1 AS a");
    const log = try callLog(io, a, box.root);
    try testing.expect(std.mem.indexOf(u8, log, "-no-init") != null);
    try testing.expect(std.mem.indexOf(u8, log, "TZ=UTC LC_ALL=C HOME=\n") != null);
    const k = (try o.keyMaterial(a, "SELECT 1 AS a")).?;
    try testing.expect(std.mem.indexOf(u8, k, "-no-init") != null and std.mem.indexOf(u8, k, "TZ=UTC") != null);
}

test "a child past its deadline is killed and reported as a timeout, with no external timeout command" {
    const io = testing.io;
    const started = std.Io.Clock.awake.now(io);
    const out = try captureTimed(testing.allocator, io, &.{ "sh", "-c", "echo before; sleep 30" }, null, 1);
    defer testing.allocator.free(out.stdout);
    defer testing.allocator.free(out.stderr);
    const ns: i64 = @intCast(started.untilNow(io, .awake).toNanoseconds());
    try testing.expectEqual(timed_out_code, out.code);
    try testing.expect(!out.signaled);
    try testing.expectEqualStrings("before\n", out.stdout);
    try testing.expect(ns < 10 * std.time.ns_per_s);
}

test "a child that finishes before its deadline keeps its own exit code" {
    const io = testing.io;
    const out = try captureTimed(testing.allocator, io, &.{ "sh", "-c", "echo ok; exit 3" }, null, 30);
    defer testing.allocator.free(out.stdout);
    defer testing.allocator.free(out.stderr);
    try testing.expectEqual(@as(u8, 3), out.code);
    try testing.expect(!out.signaled);
    try testing.expectEqualStrings("ok\n", out.stdout);
}
