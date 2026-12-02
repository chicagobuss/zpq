//! The one oracle: the DuckDB 2.0 CLI, one process per question, with an optional answer cache.
//!
//! DuckDB runs with no init file (`-no-init`: ~/.duckdbrc could change any default) and only TZ, LC_ALL=C and PATH
//! in its environment. A cache key is that configuration, the DuckDB binary's sha256, the SQL verbatim, and the
//! sha256 of every file a quoted literal in it names (a glob by its sorted matches), found by lexing the SQL, so a
//! quote in a comment, a doubled quote or a `''`-escaped filename cannot hide a file. The one thing a key leaves out
//! is the run's root directory (`setRoot`, the check work directory): a literal path under it is keyed as `$ROOT`
//! plus the rest, so the same fixtures hit from any worktree, and an answer's root prefix is stored as `$ROOT` and
//! restored to the asking run's root on a hit. The relative path stays in the key. A question is uncacheable when a
//! file it names cannot be hashed, when a glob uses `?` or `[`, when the root appears in a fixture's bytes or in the
//! SQL outside a path literal, when `$ROOT` appears anywhere, or when a path is an argument of a function (its
//! answer could depend on the root's text). An entry is used only when its stored key matches exactly, its answer
//! matches its stored digest, and the answer decodes; anything else is a miss that asks DuckDB again. Commit runs
//! use the cache; full runs pass no cache directory.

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
    /// The run's root directory, absolute and normalized, or empty: paths under it are keyed relative to it.
    root: []const u8 = "",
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

    /// Key paths under `dir` relative to it. A directory that is not absolute and normalized, or whose text JSON would
    /// escape, is ignored: its paths stay in the key in full, which is correct and shares nothing.
    pub fn setRoot(self: *Oracle, dir: []const u8) void {
        const d = std.mem.trimEnd(u8, dir, "/");
        if (d.len < 2 or d.len > 4096 or d[0] != '/') return;
        for (d) |c| if (c < 0x20 or c == '"' or c == '\\' or c == '\'') return;
        var parts = std.mem.splitScalar(u8, d[1..], '/');
        while (parts.next()) |part| {
            if (part.len == 0 or std.mem.eql(u8, part, ".") or std.mem.eql(u8, part, "..")) return;
        }
        self.root = d;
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
                return if (k.rooted) try std.mem.replaceOwned(u8, arena, hit, root_token, self.root) else hit;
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
        if (path) |p| if (try self.hidden(arena, raw, key.?.rooted)) |stored| self.store(arena, p, key.?.text, stored) catch |err|
            std.debug.print("oracle cache: {s}\n", .{@errorName(err)});
        return raw;
    }

    /// The answer as stored: the root replaced by `$ROOT`. Null (store nothing) when the answer already holds `$ROOT`,
    /// or holds the root though no path literal under it asked for it: there the root's origin is not known.
    fn hidden(self: *Oracle, arena: std.mem.Allocator, raw: []const u8, rooted: bool) !?[]const u8 {
        if (self.root.len == 0) return raw;
        if (std.mem.indexOf(u8, raw, root_token) != null) return null;
        if (!rooted) return if (std.mem.indexOf(u8, raw, self.root) == null) raw else null;
        return try std.mem.replaceOwned(u8, arena, raw, self.root, root_token);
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
        return if (try self.keyMaterialAfter(arena, "", sql)) |k| k.text else null;
    }

    const Key = struct {
        text: []const u8,
        /// A path literal under the root was keyed as `$ROOT`: the answer's root prefix is stored the same way.
        rooted: bool,
    };

    fn keyMaterialAfter(self: *Oracle, arena: std.mem.Allocator, setup: []const u8, sql: []const u8) !?Key {
        if (self.root.len > 0) for ([_][]const u8{ setup, sql }) |t| {
            if (std.mem.indexOf(u8, t, root_token) != null) return null;
        };
        var lex: Lex = .{ .oracle = self, .arena = arena };
        const setup_text = try lex.run(setup) orelse return null;
        const sql_text = try lex.run(sql) orelse return null;
        // A root left in the text sits outside a path literal's prefix: it could be data, or an argument of a string
        // function, so the keyed text no longer says what DuckDB will see.
        if (self.root.len > 0) for ([_][]const u8{ setup_text, sql_text }) |t| {
            if (std.mem.indexOf(u8, t, self.root) != null) return null;
        };
        if (lex.rooted and lex.filename_misuse) return null;
        return .{
            .text = try std.fmt.allocPrint(
                arena,
                "zpq-oracle v4\nduckdb {s} -no-agent -no-init threads={d}\nTZ={s} LC_ALL=C\nsetup {d}:{s}\nsql {d}:{s}\n{s}",
                .{ &self.duckdb_sha, self.threads, self.tz, setup_text.len, setup_text, sql_text.len, sql_text, lex.files.items },
            ),
            .rooted = lex.rooted,
        };
    }

    /// Whether `path` is the root or lives under it.
    fn underRoot(self: *const Oracle, path: []const u8) bool {
        const r = self.root;
        return r.len > 0 and std.mem.startsWith(u8, path, r) and (path.len == r.len or path[r.len] == '/');
    }

    /// `path` as keyed: `$ROOT` and the rest when it lives under the root.
    fn keyed(self: *const Oracle, arena: std.mem.Allocator, path: []const u8) ![]const u8 {
        if (!self.underRoot(path)) return path;
        return std.mem.concat(arena, u8, &.{ root_token, path[self.root.len..] });
    }

    const Content = union(enum) { not_a_file, unhashable, hashed: []const u8 };

    const Hashed = struct {
        sha: [64]u8,
        /// The root's text is in the file's bytes.
        tainted: bool,
    };

    fn hashOf(self: *Oracle, path: []const u8) !Hashed {
        const memo = self.memo orelse return fileShaFinding(self.io, path, self.root);
        const st = try std.Io.Dir.cwd().statFile(self.io, path, .{});
        const id: Memo.Id = .{ .inode = st.inode, .size = st.size, .mtime = st.mtime.nanoseconds };
        if (memo.files.get(path)) |e| if (std.meta.eql(e.id, id)) return e.hashed;
        const h = try fileShaFinding(self.io, path, self.root);
        try memo.files.put(memo.arena, try memo.arena.dupe(u8, path), .{ .id = id, .hashed = h });
        return h;
    }

    /// What a quoted literal names. A file whose bytes hold the root is unhashable: its data could echo the root into
    /// an answer, and a hit would rewrite it.
    fn contentOf(self: *Oracle, arena: std.mem.Allocator, literal: []const u8) !Content {
        if (literal.len == 0) return .not_a_file;
        const meta = std.mem.indexOfAny(u8, literal, "*?[") != null;
        // Only a last-component `*` is expanded here; `?` and `[...]` would match files this key never lists.
        if (meta and std.mem.indexOfAny(u8, literal, "?[") != null and
            (std.mem.indexOfScalar(u8, literal, '/') != null or std.mem.indexOfScalar(u8, literal, '.') != null))
            return .unhashable;
        if (!meta) {
            const h = self.hashOf(literal) catch |err| return switch (err) {
                error.FileNotFound, error.IsDir, error.NotDir, error.NameTooLong, error.BadPathName => .not_a_file,
                else => .unhashable,
            };
            if (h.tainted) return .unhashable;
            return .{ .hashed = try arena.dupe(u8, &h.sha) };
        }
        const matches = globFiles(arena, self.io, literal) catch return .unhashable;
        if (matches.len == 0) return .not_a_file;
        var out: std.ArrayList(u8) = .empty;
        for (matches) |m| {
            const h = self.hashOf(m) catch return .unhashable;
            if (h.tainted) return .unhashable;
            try out.print(arena, "{s}={s} ", .{ try self.keyed(arena, m), &h.sha });
        }
        return .{ .hashed = out.items };
    }
};

const root_token = "$ROOT";

/// One pass over a SQL text: finds every quoted string literal the way DuckDB does (skipping comments and quoted
/// identifiers, undoing `''`), hashes the files they name, and rewrites a path under the root as `$ROOT` and the rest.
const Lex = struct {
    oracle: *Oracle,
    arena: std.mem.Allocator,
    /// The `file` lines of the key, one per file literal, across every text lexed.
    files: std.ArrayList(u8) = .empty,
    rooted: bool = false,
    /// The file-name column is an argument of a function.
    filename_misuse: bool = false,
    last: Last = .none,
    /// The word before each open bracket (empty for a bare one), `[` for a list.
    open: std.ArrayList([]const u8) = .empty,

    const Last = union(enum) { none, word: []const u8, punct: u8 };

    /// Null when the text cannot be keyed.
    fn run(lex: *Lex, text: []const u8) !?[]const u8 {
        lex.last = .none;
        lex.open.items.len = 0;
        var out: std.ArrayList(u8) = .empty;
        var i: usize = 0;
        while (i < text.len) {
            const c = text[i];
            if (c == '-' and std.mem.startsWith(u8, text[i..], "--")) {
                const end = std.mem.indexOfScalarPos(u8, text, i, '\n') orelse text.len;
                try out.appendSlice(lex.arena, text[i..end]);
                i = end;
            } else if (c == '/' and std.mem.startsWith(u8, text[i..], "/*")) {
                // Block comments nest, as in DuckDB.
                var depth: usize = 0;
                var j = i;
                while (j < text.len) {
                    if (std.mem.startsWith(u8, text[j..], "/*")) {
                        depth += 1;
                        j += 2;
                    } else if (std.mem.startsWith(u8, text[j..], "*/")) {
                        depth -= 1;
                        j += 2;
                        if (depth == 0) break;
                    } else j += 1;
                }
                if (depth != 0) return null;
                try out.appendSlice(lex.arena, text[i..j]);
                i = j;
            } else if (c == '"') {
                var j = i + 1;
                while (true) {
                    j = std.mem.indexOfScalarPos(u8, text, j, '"') orelse return null;
                    if (j + 1 < text.len and text[j + 1] == '"') j += 2 else break;
                }
                try out.appendSlice(lex.arena, text[i .. j + 1]);
                i = j + 1;
                lex.last = .{ .word = "" };
            } else if (c == '\'') {
                // E'..' and U&'..' have escapes this lexer does not undo.
                if (i > 0 and (text[i - 1] == '&' or (std.ascii.toLower(text[i - 1]) == 'e' and
                    (i < 2 or !isWordChar(text[i - 2]))))) return null;
                var j = i + 1;
                while (true) {
                    j = std.mem.indexOfScalarPos(u8, text, j, '\'') orelse return null;
                    if (j + 1 < text.len and text[j + 1] == '\'') j += 2 else break;
                }
                if (!try lex.literal(&out, text[i + 1 .. j])) return null;
                i = j + 1;
                lex.last = .{ .word = "" };
            } else if (c == '$') {
                // Dollar quoting (`$$..$$`, `$tag$..$tag$`) is not lexed; a `$1` parameter is fine.
                if (i + 1 < text.len and text[i + 1] == '$') return null;
                var j = i + 1;
                while (j < text.len and isWordChar(text[j])) j += 1;
                if (j > i + 1 and !std.ascii.isDigit(text[i + 1]) and j < text.len and text[j] == '$') return null;
                try out.append(lex.arena, c);
                i += 1;
                lex.last = .{ .punct = c };
            } else if (isWordChar(c)) {
                var j = i;
                while (j < text.len and isWordChar(text[j])) j += 1;
                const word = text[i..j];
                if (isFileNameColumn(word) and !lex.relocatable()) lex.filename_misuse = true;
                try out.appendSlice(lex.arena, word);
                lex.last = .{ .word = word };
                i = j;
            } else {
                switch (c) {
                    '(' => try lex.open.append(lex.arena, switch (lex.last) {
                        .word => |w| w,
                        else => "",
                    }),
                    '[' => try lex.open.append(lex.arena, "["),
                    ')', ']' => if (lex.open.items.len > 0) {
                        lex.open.items.len -= 1;
                    },
                    else => {},
                }
                try out.append(lex.arena, c);
                if (!std.ascii.isWhitespace(c)) lex.last = .{ .punct = c };
                i += 1;
            }
        }
        return out.items;
    }

    /// Handle one quoted literal: its key text goes to `out`, the file it names (if any) to `files`. False: unkeyable.
    fn literal(lex: *Lex, out: *std.ArrayList(u8), raw: []const u8) !bool {
        const o = lex.oracle;
        const decoded = if (std.mem.indexOf(u8, raw, "''") == null) raw else try std.mem.replaceOwned(u8, lex.arena, raw, "''", "'");
        const under = o.underRoot(decoded);
        // Under the root, `$ROOT` stands for the root's text only where nothing computes on it.
        if (under and !lex.relocatable()) return false;
        // The root holds no quote, so the raw and decoded texts share its prefix.
        const shown = if (under) try std.mem.concat(lex.arena, u8, &.{ root_token, raw[o.root.len..] }) else raw;
        try out.append(lex.arena, '\'');
        try out.appendSlice(lex.arena, shown);
        try out.append(lex.arena, '\'');
        switch (try o.contentOf(lex.arena, decoded)) {
            .not_a_file => {},
            .unhashable => return false,
            .hashed => |h| {
                const name = try o.keyed(lex.arena, decoded);
                try lex.files.print(lex.arena, "file {d}:{s} {s}\n", .{ name.len, name, h });
            },
        }
        lex.rooted = lex.rooted or under;
        return true;
    }

    /// Whether a path (or the file-name column) here keeps its meaning when the root moves: not an argument of a
    /// function that could read its text, such as `length('/root/f')`.
    fn relocatable(lex: *const Lex) bool {
        const c = switch (lex.last) {
            .punct => |c| c,
            else => return true,
        };
        if (c != '(' and c != ',' and c != '[') return true;
        var i = lex.open.items.len;
        while (i > 0) {
            i -= 1;
            const w = lex.open.items[i];
            if (std.mem.eql(u8, w, "[")) continue;
            return pathSafeWord(w);
        }
        return true;
    }
};

fn isWordChar(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_';
}

fn isFileNameColumn(w: []const u8) bool {
    return std.ascii.eqlIgnoreCase(w, "filename") or std.ascii.eqlIgnoreCase(w, "file_name") or
        std.ascii.eqlIgnoreCase(w, "input_file_name");
}

/// A word before an open bracket under which a path is data, not a function's argument.
fn pathSafeWord(w: []const u8) bool {
    if (w.len == 0) return true;
    inline for (.{ "read_", "parquet_", "glob", "scan" }) |p| {
        if (w.len >= p.len and std.ascii.eqlIgnoreCase(w[0..p.len], p)) return true;
    }
    inline for (.{
        "in",     "any",   "all",   "values", "as",   "from", "join", "on",   "where", "and", "or", "not",
        "select", "using", "exclude", "replace", "over", "by", "case", "when", "then", "else", "end", "distinct",
    }) |k| if (std.ascii.eqlIgnoreCase(w, k)) return true;
    return false;
}

/// A file is hashed again when its inode, size or mtime moves; the caller keeps inputs immutable otherwise.
pub const Memo = struct {
    arena: std.mem.Allocator,
    files: std.StringHashMapUnmanaged(struct { id: Id, hashed: Oracle.Hashed }) = .empty,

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
    return (try fileShaFinding(io, path, "")).sha;
}

/// `fileSha`, and whether the file's bytes contain `needle` (at most 4096 bytes; empty finds nothing).
fn fileShaFinding(io: std.Io, path: []const u8, needle: []const u8) !Oracle.Hashed {
    var file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    if ((try file.stat(io)).kind == .directory) return error.IsDir;
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    var buf: [1 << 16]u8 = undefined;
    var reader = file.reader(io, &buf);
    // The window is the last needle.len - 1 bytes read, then a new chunk, so a match across chunks is found.
    var window: [(1 << 16) + 4096]u8 = undefined;
    var keep: usize = 0;
    var found = false;
    while (true) {
        const n = try reader.interface.readSliceShort(window[keep..][0 .. 1 << 16]);
        if (n == 0) break;
        hasher.update(window[keep..][0..n]);
        const have = keep + n;
        if (needle.len > 0 and std.mem.indexOf(u8, window[0..have], needle) != null) found = true;
        keep = @min(needle.len -| 1, have);
        std.mem.copyForwards(u8, window[0..keep], window[have - keep .. have]);
    }
    var digest: [32]u8 = undefined;
    hasher.final(&digest);
    return .{ .sha = std.fmt.bytesToHex(digest, .lower), .tainted = found };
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

/// A sandbox oracle whose root is the sandbox directory; the fake DuckDB answers `value`.
fn rootedOracle(box: *Sandbox, cache: ?[]const u8, duck: []const u8) !Oracle {
    var o = try Oracle.init(testing.allocator, testing.io, duck, cache, "");
    o.setRoot(box.root);
    try testing.expect(o.root.len > 0);
    return o;
}

fn keyOf(o: *Oracle, a: std.mem.Allocator, comptime fmt: []const u8, args: anytype) !?[]const u8 {
    return o.keyMaterial(a, try std.fmt.allocPrint(a, fmt, args));
}

test "the key names a path under the root relative to it: the same files in any worktree are one question" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    var box2 = try Sandbox.init();
    defer box2.deinit();
    var outside = try Sandbox.init();
    defer outside.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try rootedOracle(&box, null, duck);
    var o2 = try rootedOracle(&box2, null, duck);
    _ = try box.file("f.parquet", "same");
    _ = try box.file("g.parquet", "same");
    _ = try box2.file("f.parquet", "same");
    _ = try box2.file("g.parquet", "same");
    const k1 = (try keyOf(&o, a, "SELECT count(*) AS n FROM '{s}/f.parquet'", .{box.root})).?;
    const k2 = (try keyOf(&o2, a, "SELECT count(*) AS n FROM '{s}/f.parquet'", .{box2.root})).?;
    try testing.expectEqualStrings(k1, k2);
    try testing.expect(std.mem.indexOf(u8, k1, box.root) == null and std.mem.indexOf(u8, k1, box2.root) == null);
    try testing.expect(std.mem.indexOf(u8, k1, "'$ROOT/f.parquet'") != null);
    try testing.expect(std.mem.indexOf(u8, k1, &sha("same")) != null);
    try testing.expect(std.mem.startsWith(u8, k1, "zpq-oracle v4\n"));
    // P1 #1: the relative path stays in the key, so a predicate naming the other identical file is another question.
    const f = (try keyOf(&o, a, "SELECT count(*) FROM read_parquet('{s}/*.parquet', filename=true) WHERE filename = '{s}/f.parquet'", .{ box.root, box.root })).?;
    const g = (try keyOf(&o, a, "SELECT count(*) FROM read_parquet('{s}/*.parquet', filename=true) WHERE filename = '{s}/g.parquet'", .{ box.root, box.root })).?;
    try testing.expect(!std.mem.eql(u8, f, g));
    const f2 = (try keyOf(&o2, a, "SELECT count(*) FROM read_parquet('{s}/*.parquet', filename=true) WHERE filename = '{s}/f.parquet'", .{ box2.root, box2.root })).?;
    try testing.expectEqualStrings(f, f2);
    // The same bytes under another name, or other bytes under the name, are other questions.
    const k3 = (try keyOf(&o, a, "SELECT count(*) AS n FROM '{s}/g.parquet'", .{box.root})).?;
    try testing.expect(!std.mem.eql(u8, k1, k3));
    _ = try box2.file("f.parquet", "other");
    const k4 = (try keyOf(&o2, a, "SELECT count(*) AS n FROM '{s}/f.parquet'", .{box2.root})).?;
    try testing.expect(!std.mem.eql(u8, k1, k4));
    // A path outside the root stays in the key in full.
    const out_file = try outside.file("f.parquet", "same");
    const k5 = (try keyOf(&o, a, "SELECT count(*) AS n FROM '{s}'", .{out_file})).?;
    try testing.expect(std.mem.indexOf(u8, k5, out_file) != null);
    // P1 #4: a bare glob, an absolute glob and two patterns in one directory are four questions.
    const bare = (try o.keyMaterial(a, "SELECT filename FROM read_parquet('*.parquet', filename=true)")) orelse "";
    const abs1 = (try keyOf(&o, a, "SELECT filename FROM read_parquet('{s}/*.parquet', filename=true)", .{box.root})).?;
    const abs2 = (try keyOf(&o, a, "SELECT filename FROM read_parquet('{s}/f*.parquet', filename=true)", .{box.root})).?;
    try testing.expect(!std.mem.eql(u8, bare, abs1) and !std.mem.eql(u8, abs1, abs2));
    const abs1b = (try keyOf(&o2, a, "SELECT filename FROM read_parquet('{s}/*.parquet', filename=true)", .{box2.root})).?;
    _ = try box2.file("f.parquet", "same");
    const abs1c = (try keyOf(&o2, a, "SELECT filename FROM read_parquet('{s}/*.parquet', filename=true)", .{box2.root})).?;
    try testing.expect(!std.mem.eql(u8, abs1, abs1b) and std.mem.eql(u8, abs1, abs1c));
}

test "an answer that names the root is stored without it and restored to the asking run's root" {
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
    var o = try rootedOracle(&box, cache, duck);
    var o2 = try rootedOracle(&box2, cache, duck);
    const sql = "SELECT filename AS a FROM read_parquet('{s}', filename=true)";
    const first = try o.ask(a, try std.fmt.allocPrint(a, sql, .{one}));
    try testing.expectEqualStrings(one, first.rows[0].get("a").?.string);
    const entry = try entryPath(&o, a, try std.fmt.allocPrint(a, sql, .{one}));
    const stored = try std.Io.Dir.cwd().readFileAlloc(io, entry, a, .limited(1 << 20));
    try testing.expect(std.mem.indexOf(u8, stored, box.root) == null and std.mem.indexOf(u8, stored, "$ROOT/f.parquet") != null);
    const second = try o2.ask(a, try std.fmt.allocPrint(a, sql, .{two}));
    try testing.expectEqual(@as(usize, 1), try calls(io, a, box.root));
    try testing.expectEqual(@as(usize, 1), o2.hits);
    try testing.expectEqualStrings(two, second.rows[0].get("a").?.string);
}

test "a question whose root could be data, or already holds the token, is never cached" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const cache = try std.fmt.allocPrint(a, "{s}/cache", .{box.root});
    const duck = try fakeDuck(io, box.root, try std.fmt.allocPrint(a, "\"{s}/f.parquet.backup\"", .{box.root}));
    defer testing.allocator.free(duck);
    var o = try rootedOracle(&box, cache, duck);
    const f = try box.file("f.parquet", "same");
    // P1 #2: a fixture holding the root's text.
    const holder = try box.file("holder.parquet", try std.fmt.allocPrint(a, "xx{s}/f.parquet.backup", .{box.root}));
    try testing.expect((try keyOf(&o, a, "SELECT a FROM '{s}'", .{holder})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT a FROM '{s}'", .{f})) != null);
    // The root in the SQL outside a path literal, or in a literal that is not at its start.
    try testing.expect((try keyOf(&o, a, "SELECT a FROM '{s}' -- {s}", .{ f, box.root })) == null);
    try testing.expect((try keyOf(&o, a, "SELECT '{s}/f.parquet.backup' AS a, a FROM '{s}'", .{ box.root, f })) != null);
    try testing.expect((try keyOf(&o, a, "SELECT 'x{s}' AS a", .{box.root})) == null);
    // P1 #3: the token in the SQL, however it is spelled.
    try testing.expect((try o.keyMaterial(a, "SELECT 1 FROM '$ROOT/f.parquet'")) == null);
    // An answer that holds the root with no path literal asking for it is not stored: a second ask asks DuckDB again.
    _ = try o.ask(a, "SELECT 1 AS a");
    _ = try o.ask(a, "SELECT 1 AS a");
    try testing.expectEqual(@as(usize, 2), try calls(io, a, box.root));
}

test "a path is relocatable only where nothing computes on its text" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try rootedOracle(&box, null, duck);
    _ = try box.file("f.parquet", "same");
    _ = try box.file("g.parquet", "same");
    const r = box.root;
    try testing.expect((try keyOf(&o, a, "SELECT length('{s}/f.parquet') AS n", .{r})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT concat('x', '{s}/f.parquet') AS n", .{r})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT length(filename) FROM read_parquet('{s}/f.parquet', filename=true)", .{r})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM read_parquet(['{s}/f.parquet', '{s}/g.parquet'], filename=true)", .{ r, r })) != null);
    try testing.expect((try keyOf(&o, a, "SELECT CASE filename WHEN '{s}/f.parquet' THEN 1 END, filename FROM read_parquet('{s}/f.parquet', filename=true) ORDER BY filename", .{ r, r })) != null);
    try testing.expect((try keyOf(&o, a, "SELECT * EXCLUDE (filename) FROM read_parquet('{s}/f.parquet', filename=true)", .{r})) != null);
}

test "a literal is found in lexical context: comments, doubled quotes and the escapes that hide one" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try rootedOracle(&box, null, duck);
    const f = try box.file("f.parquet", "one");
    const h = &sha("one");
    // P1 #5: an apostrophe in a comment must not pair with the path's quote.
    const k1 = (try keyOf(&o, a, "SELECT count(*) AS n /* it's intentional */ FROM '{s}'", .{f})).?;
    try testing.expect(std.mem.indexOf(u8, k1, h) != null);
    const k2 = (try keyOf(&o, a, "SELECT count(*) AS n -- it's\nFROM '{s}'", .{f})).?;
    try testing.expect(std.mem.indexOf(u8, k2, h) != null);
    const k3 = (try keyOf(&o, a, "SELECT 'don''t' AS s, count(*) FROM '{s}'", .{f})).?;
    try testing.expect(std.mem.indexOf(u8, k3, h) != null);
    // A filename with a quote is SQL-escaped by doubling, and still found.
    const quoted = try box.file("it's.parquet", "two");
    const doubled = try std.mem.replaceOwned(u8, a, quoted, "'", "''");
    const k4 = (try keyOf(&o, a, "SELECT count(*) FROM '{s}'", .{doubled})).?;
    try testing.expect(std.mem.indexOf(u8, k4, &sha("two")) != null);
    // A quoted identifier may hold a quote; a newline in a filename is still a file.
    const k5 = (try keyOf(&o, a, "SELECT \"it's\" FROM '{s}'", .{f})).?;
    try testing.expect(std.mem.indexOf(u8, k5, h) != null);
    const nl = try box.file("a\nb.parquet", "three");
    const k6 = (try keyOf(&o, a, "SELECT count(*) FROM '{s}'", .{nl})).?;
    try testing.expect(std.mem.indexOf(u8, k6, &sha("three")) != null);
    // Escapes this lexer does not undo make the question uncacheable.
    try testing.expect((try keyOf(&o, a, "SELECT E'a\\'b' FROM '{s}'", .{f})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT $$x$$ FROM '{s}'", .{f})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT 1 FROM '{s}' /* open", .{f})) == null);
}

test "a glob with ? or [..] is uncacheable: its matches are not listed" {
    const io = testing.io;
    var box = try Sandbox.init();
    defer box.deinit();
    const a = box.arena_state.allocator();
    const duck = try fakeDuck(io, box.root, "1");
    defer testing.allocator.free(duck);
    var o = try rootedOracle(&box, null, duck);
    _ = try box.file("f1.parquet", "one");
    // P1 #6
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM '{s}/f?.parquet'", .{box.root})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM '{s}/f[12].parquet'", .{box.root})) == null);
    try testing.expect((try keyOf(&o, a, "SELECT count(*) FROM '{s}/f*.parquet'", .{box.root})) != null);
    // A question mark in plain text is no glob.
    try testing.expect((try o.keyMaterial(a, "SELECT 'what?' AS q")) != null);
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
