//! The one oracle: the DuckDB 2.0 CLI, one process per question, with an optional answer cache.
//!
//! DuckDB runs with no init file (`-no-init`: ~/.duckdbrc could change any default) and only TZ, LC_ALL=C and PATH
//! in its environment. A cache key is that configuration, the DuckDB binary's sha256, and the SQL with every quoted
//! literal that names a file replaced by a placeholder bound to the file's sha256 (a glob: to the sha256 of its sorted
//! basenames and their hashes). The key never holds a path, so the same bytes hit from any worktree. A path DuckDB
//! echoes into an answer (`filename=true`, an error naming the file) is stored as its placeholder and restored to
//! the asking run's own path on a hit. A named file that cannot be hashed, or whose path JSON would escape, makes
//! the question uncacheable. An entry is used only when its stored key matches exactly, its answer matches its
//! stored digest, and the answer decodes; anything else is a miss that asks DuckDB again. Commit runs use the cache;
//! full runs pass no cache directory.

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
        const key = if (self.cache_dir == null) null else try self.keyMaterialAfter(arena, setup, sql);
        var path: ?[]const u8 = null;
        if (self.cache_dir) |dir| if (key) |k| {
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(k.text, &digest, .{});
            path = try std.fmt.allocPrint(arena, "{s}/{s}.json", .{ dir, &std.fmt.bytesToHex(digest, .lower) });
            if (self.lookup(arena, path.?, k.text)) |hit| {
                self.hits += 1;
                return try substitute(arena, hit, k.bound, .restore);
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
        if (path) |p| self.store(arena, p, key.?.text, try substitute(arena, raw, key.?.bound, .hide)) catch |err|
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

    /// The bytes that decide an answer, or null when a file the SQL names cannot be hashed (no cache then).
    pub fn keyMaterial(self: *Oracle, arena: std.mem.Allocator, sql: []const u8) !?[]const u8 {
        return if (try self.keyMaterialAfter(arena, "", sql)) |k| k.text else null;
    }

    /// A key and the file literals it replaced, which a stored answer needs.
    const Key = struct { text: []const u8, bound: []const Bound };

    /// A quoted literal naming a file, as `from` (the text of it DuckDB may echo into an answer; empty when none can
    /// be) and the placeholder `to` that stands for it in the key and in stored answers.
    const Bound = struct { literal: []const u8, from: []const u8, to: []const u8 };

    fn keyMaterialAfter(self: *Oracle, arena: std.mem.Allocator, setup: []const u8, sql: []const u8) !?Key {
        var bound: std.ArrayList(Bound) = .empty;
        const setup_text = try self.normalize(arena, setup, &bound) orelse return null;
        const sql_text = try self.normalize(arena, sql, &bound) orelse return null;
        return .{
            .text = try std.fmt.allocPrint(
                arena,
                "zpq-oracle v4\nduckdb {s} -no-agent -no-init threads={d}\nTZ={s} LC_ALL=C\nsetup {d}:{s}\nsql {d}:{s}\n",
                .{ &self.duckdb_sha, self.threads, self.tz, setup_text.len, setup_text, sql_text.len, sql_text },
            ),
            .bound = bound.items,
        };
    }

    /// `text` with each quoted literal that names a file replaced by its placeholder; null when one cannot be keyed.
    /// `bound` is shared across the setup and the SQL, so one path keeps one placeholder.
    fn normalize(self: *Oracle, arena: std.mem.Allocator, text: []const u8, bound: *std.ArrayList(Bound)) !?[]const u8 {
        var out: std.ArrayList(u8) = .empty;
        var copied: usize = 0;
        var i: usize = 0;
        while (std.mem.indexOfScalarPos(u8, text, i, '\'')) |start| {
            const end = std.mem.indexOfScalarPos(u8, text, start + 1, '\'') orelse break;
            const literal = text[start + 1 .. end];
            i = end + 1;
            const found = try self.contentOf(arena, literal);
            if (found == .unhashable) return null;
            if (found == .not_a_file) continue;
            // DuckDB writes a path into its JSON as is only when no escape applies; otherwise a hit could not restore it.
            for (literal) |c| if (c < 0x20 or c == '"' or c == '\\') return null;
            const to = for (bound.items) |b| {
                if (std.mem.eql(u8, b.literal, literal)) break b.to;
            } else blk: {
                const n = bound.items.len;
                const to = switch (found) {
                    .file => |h| try std.fmt.allocPrint(arena, "<file#{d}:{s}>", .{ n, &h }),
                    .glob => |g| try std.fmt.allocPrint(arena, "<glob#{d}:{s}>", .{ n, &g.sha }),
                    else => unreachable,
                };
                const dir = switch (found) {
                    .glob => |g| g.dir,
                    else => literal,
                };
                try bound.append(arena, .{ .literal = literal, .from = dir, .to = to });
                break :blk to;
            };
            try out.appendSlice(arena, text[copied .. start + 1]);
            try out.appendSlice(arena, to);
            copied = end;
        }
        try out.appendSlice(arena, text[copied..]);
        return out.items;
    }

    const Content = union(enum) {
        not_a_file,
        unhashable,
        file: [64]u8,
        /// The directory the matches live in, and the sha256 of their sorted basenames with their hashes.
        glob: struct { dir: []const u8, sha: [64]u8 },
    };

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
        if (literal.len == 0 or std.mem.indexOfScalar(u8, literal, '\n') != null) return .not_a_file;
        if (std.mem.indexOfScalar(u8, literal, '*') == null) {
            const h = self.hashOf(literal) catch |err| return switch (err) {
                error.FileNotFound, error.IsDir, error.NotDir, error.NameTooLong, error.BadPathName => .not_a_file,
                else => .unhashable,
            };
            return .{ .file = h };
        }
        const matches = globFiles(arena, self.io, literal) catch return .unhashable;
        if (matches.len == 0) return .not_a_file;
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        for (matches) |m| {
            const h = self.hashOf(m) catch return .unhashable;
            hasher.update(m[std.mem.lastIndexOfScalar(u8, m, '/').? + 1 ..]);
            hasher.update("=");
            hasher.update(&h);
            hasher.update("\n");
        }
        var digest: [32]u8 = undefined;
        hasher.final(&digest);
        const slash = std.mem.lastIndexOfScalar(u8, literal, '/');
        return .{ .glob = .{
            .dir = if (slash) |s| literal[0..s] else "",
            .sha = std.fmt.bytesToHex(digest, .lower),
        } };
    }
};

const Direction = enum { hide, restore };

/// `text` with every path DuckDB may have echoed replaced by its placeholder (`hide`, for storing) or every
/// placeholder by this run's path (`restore`, for a hit). One pass, so a replacement is never matched again.
fn substitute(arena: std.mem.Allocator, text: []const u8, bound: []const Oracle.Bound, dir: Direction) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    scan: while (i < text.len) {
        var best: ?struct { len: usize, to: []const u8 } = null;
        for (bound) |b| {
            const from = if (dir == .hide) b.from else b.to;
            const to = if (dir == .hide) b.to else b.from;
            if (from.len == 0 or from[0] != text[i] or !std.mem.startsWith(u8, text[i..], from)) continue;
            if (best == null or from.len > best.?.len) best = .{ .len = from.len, .to = to };
        }
        if (best) |b| {
            try out.appendSlice(arena, b.to);
            i += b.len;
            continue :scan;
        }
        try out.append(arena, text[i]);
        i += 1;
    }
    return out.items;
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
        if (entry.kind != .file) continue;
        if (!wildMatch(base, entry.name)) continue;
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

test "the key holds the file's hash, never its path: the same bytes under any path are one question" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    var box2 = try Sandbox.init();
    defer box2.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try Oracle.init(testing.allocator, io, duck, null, "");
    const one = try box.file("one.parquet", "same");
    const two = try box2.file("elsewhere.parquet", "same");
    const k1 = (try o.keyMaterial(a, try std.fmt.allocPrint(a, "SELECT '{s}' AS p", .{one}))).?;
    const k2 = (try o.keyMaterial(a, try std.fmt.allocPrint(a, "SELECT '{s}' AS p", .{two}))).?;
    try testing.expectEqualStrings(k1, k2);
    try testing.expect(std.mem.indexOf(u8, k1, box.root) == null and std.mem.indexOf(u8, k1, "one.parquet") == null);
    try testing.expect(std.mem.indexOf(u8, k1, &sha("same")) != null);
    try testing.expect(std.mem.startsWith(u8, k1, "zpq-oracle v4\n"));
    // Other bytes are another question, and so are two different files where one repeated.
    const three = try box2.file("three.parquet", "other");
    const k3 = (try o.keyMaterial(a, try std.fmt.allocPrint(a, "SELECT '{s}' AS p", .{three}))).?;
    try testing.expect(!std.mem.eql(u8, k1, k3));
    const twice = (try o.keyMaterial(a, try std.fmt.allocPrint(a, "SELECT '{s}', '{s}'", .{ one, one }))).?;
    const pair = (try o.keyMaterial(a, try std.fmt.allocPrint(a, "SELECT '{s}', '{s}'", .{ one, two }))).?;
    try testing.expect(!std.mem.eql(u8, twice, pair));
    // A glob is keyed by its matches' names and bytes, not by where they live.
    const glob = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{box.root});
    const g1 = (try o.keyMaterial(a, glob)).?;
    _ = try box2.file("one.parquet", "same");
    _ = try box2.file("elsewhere.parquet", "");
    try std.Io.Dir.cwd().deleteFile(io, two);
    try std.Io.Dir.cwd().deleteFile(io, three);
    const g2 = (try o.keyMaterial(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{box2.root}))).?;
    try testing.expectEqualStrings(g1, g2);
    _ = try box.file("two.parquet", "changed");
    try testing.expect(!std.mem.eql(u8, g1, (try o.keyMaterial(a, glob)).?));
}

test "an answer that names the path is stored without it and restored to the asking run's own path" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    var box2 = try Sandbox.init();
    defer box2.deinit();
    const a = box.arena_state.allocator();
    const cache = try std.fmt.allocPrint(a, "{s}/cache", .{box.root});
    const one = try box.file("f.parquet", "same");
    const two = try box2.file("f.parquet", "same");
    const duck = try fakeDuck(io, box.root, try std.fmt.allocPrint(a, "\"{s}\"", .{one}));
    defer testing.allocator.free(duck);
    var o = try Oracle.init(testing.allocator, io, duck, cache, "");
    const first = try o.ask(a, try std.fmt.allocPrint(a, "SELECT filename AS a FROM read_parquet('{s}', filename=true)", .{one}));
    try testing.expectEqualStrings(one, first.rows[0].get("a").?.string);
    const entry = try entryPath(&o, a, try std.fmt.allocPrint(a, "SELECT filename AS a FROM read_parquet('{s}', filename=true)", .{one}));
    const stored = try std.Io.Dir.cwd().readFileAlloc(io, entry, a, .limited(1 << 20));
    try testing.expect(std.mem.indexOf(u8, stored, box.root) == null);
    // The same bytes from another directory hit, and get that directory's path back.
    const second = try o.ask(a, try std.fmt.allocPrint(a, "SELECT filename AS a FROM read_parquet('{s}', filename=true)", .{two}));
    try testing.expectEqual(@as(usize, 1), try calls(io, a, box.root));
    try testing.expectEqual(@as(usize, 1), o.hits);
    try testing.expectEqualStrings(two, second.rows[0].get("a").?.string);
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
