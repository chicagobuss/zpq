//! In-process plain-HTTP Azure Blob Storage + mock IMDS stand-in for tests.
//!
//! Enforces real Azure Blob REST semantics that differ from S3:
//!   - Rejects suffix byte ranges (`Range: bytes=-N`) with HTTP 400 InvalidHeaderValue.
//!   - Requires `x-ms-version` on every Blob request.
//!   - Verifies SharedKey HMAC-SHA256, Bearer tokens, or SAS query params when configured.
//!   - Implements HEAD (Get Blob Properties), bounded Range GET + If-Match / If-None-Match,
//!     List Blobs (`?comp=list&restype=container` with `<NextMarker>` pagination),
//!     Put Blob (`x-ms-blob-type: BlockBlob` -> 201), Put Block (`?comp=block&blockid=...` -> 201
//!     with uniform block-ID length enforcement), and Put Block List (`?comp=blocklist` -> 201).
//!   - Optionally serves `/metadata/identity/oauth2/token` (mock IMDS, requiring `Metadata: true`).
//!
//! Test-only: imported from tests, never from the engine.

const std = @import("std");
const posix = if (@import("builtin").os.tag == .windows) @import("win_test_socket.zig") else std.posix;
const http = @import("http.zig");
const azure_auth = @import("azure_auth.zig");
const Connections = @import("fake_connections.zig").Connections;

pub const AuthMode = enum {
    any,
    shared_key,
    bearer,
    sas,
};

pub const Blob = struct {
    container: []u8,
    name: []u8,
    etag: []u8,
    data: []u8,
};

const StagedBlock = struct {
    container: []u8,
    name: []u8,
    id: []u8,
    data: []u8,
};

pub const FakeAzure = struct {
    const stop_timeout_ms: u32 = 5_000;

    pub const ReplaceAfterHead = struct {
        container: []const u8,
        name: []const u8,
        data: []const u8,
        etag: ?[]const u8 = null,
    };

    allocator: std.mem.Allocator,
    listen_fd: posix.fd_t,
    port: u16,
    stop: [2]posix.fd_t,
    accept_thread: std.Thread = undefined,
    connections: Connections = .{},
    /// How many there ever were.
    conns: usize = 0,
    stopping: std.atomic.Value(bool) = .init(false),

    busy: std.Io.Mutex = .init,
    blobs: std.ArrayList(Blob) = .empty,
    staged: std.ArrayList(StagedBlock) = .empty,

    // Server configuration
    account: []const u8 = "testacct",
    /// Optional Azurite-style path prefix (e.g. `"/devstoreaccount1"`).
    path_prefix: []const u8 = "",
    auth_mode: AuthMode = .any,
    expected_shared_key: []const u8 = "",
    expected_bearer: []const u8 = "",
    expected_sas: []const u8 = "",
    imds_token: []const u8 = "imds-test-token",
    imds_expires_on: i64 = 1_999_999_999,
    list_page_size: usize = 1000,
    list_body: ?[]const u8 = null,
    list_unframed: bool = false,

    // Telemetry / fault injection
    heads: u32 = 0,
    gets: u32 = 0,
    get_bytes: u64 = 0,
    /// Once that many bytes were served, the next GET finds another version of what it asks for.
    changes_after: ?u64 = null,
    puts: u32 = 0,
    put_blocks: u32 = 0,
    put_block_lists: u32 = 0,
    lists: u32 = 0,
    imds_calls: u32 = 0,
    not_modifieds: u32 = 0,
    suffix_rejections: u32 = 0,
    ignore_if_match: bool = false,
    /// Requests that said which version they want.
    if_matches: u32 = 0,
    /// Send no ETag, and this as Last-Modified.
    untagged: ?[]const u8 = null,
    fail_next_status: u16 = 0,
    fail_next_code: []const u8 = "ServerBusy",
    fail_next_count: u32 = 0,
    /// When set, replaces the matching blob immediately after answering its next `200 OK` HEAD request
    /// (simulating an overwrite between HEAD and the first GET). Cleared after firing once.
    replace_after_head: ?ReplaceAfterHead = null,

    pub fn start(self: *FakeAzure, allocator: std.mem.Allocator) !void {
        var stop: [2]posix.fd_t = undefined;
        if (posix.errno(posix.system.socketpair(posix.AF.UNIX, posix.SOCK.STREAM, 0, &stop)) != .SUCCESS)
            return error.SkipZigTest;
        errdefer for (stop) |fd| {
            _ = posix.system.close(fd);
        };
        const rc = posix.system.socket(posix.AF.INET, posix.SOCK.STREAM, posix.IPPROTO.TCP);
        if (posix.errno(rc) != .SUCCESS) return error.SkipZigTest;
        const fd: posix.fd_t = @intCast(rc);
        errdefer _ = posix.system.close(fd);
        var addr: posix.sockaddr.in = .{ .port = 0, .addr = std.mem.nativeToBig(u32, 0x7f000001) };
        var len: posix.socklen_t = @sizeOf(posix.sockaddr.in);
        if (posix.errno(posix.system.bind(fd, @ptrCast(&addr), len)) != .SUCCESS) return error.SkipZigTest;
        if (posix.errno(posix.system.listen(fd, 64)) != .SUCCESS) return error.SkipZigTest;
        if (posix.errno(posix.system.getsockname(fd, @ptrCast(&addr), &len)) != .SUCCESS) return error.SkipZigTest;
        self.* = .{ .allocator = allocator, .listen_fd = fd, .port = std.mem.bigToNative(u16, addr.port), .stop = stop };
        self.accept_thread = try std.Thread.spawn(.{}, acceptLoop, .{self});
    }

    pub fn deinit(self: *FakeAzure) void {
        self.stopping.store(true, .release);
        _ = posix.system.write(self.stop[0], "s", 1);
        if (!waitReadable(self.stop[0], stop_timeout_ms))
            std.debug.panic("fake_azure on port {d}: accept thread stuck", .{self.port});
        self.accept_thread.join();
        self.connections.deinit();
        _ = posix.system.close(self.listen_fd);
        for (self.stop) |fd| _ = posix.system.close(fd);
        for (self.blobs.items) |b| {
            self.allocator.free(b.container);
            self.allocator.free(b.name);
            self.allocator.free(b.etag);
            self.allocator.free(b.data);
        }
        self.blobs.deinit(self.allocator);
        for (self.staged.items) |s| {
            self.allocator.free(s.container);
            self.allocator.free(s.name);
            self.allocator.free(s.id);
            self.allocator.free(s.data);
        }
        self.staged.deinit(self.allocator);
    }

    pub fn lock(self: *FakeAzure) void {
        self.busy.lockUncancelable(std.testing.io);
    }

    pub fn unlock(self: *FakeAzure) void {
        self.busy.unlock(std.testing.io);
    }

    /// Store or overwrite a blob with a deterministic ETag.
    pub fn putBlob(self: *FakeAzure, container: []const u8, name: []const u8, data: []const u8, etag: ?[]const u8) !void {
        self.lock();
        defer self.unlock();
        try self.putBlobLocked(container, name, data, etag);
    }

    pub fn getBlobCopy(self: *FakeAzure, allocator: std.mem.Allocator, container: []const u8, name: []const u8) !?[]u8 {
        self.lock();
        defer self.unlock();
        for (self.blobs.items) |b| {
            if (std.mem.eql(u8, b.container, container) and std.mem.eql(u8, b.name, name)) {
                return try allocator.dupe(u8, b.data);
            }
        }
        return null;
    }

    fn putBlobLocked(self: *FakeAzure, container: []const u8, name: []const u8, data: []const u8, etag_opt: ?[]const u8) !void {
        const tag = if (etag_opt) |e|
            try self.allocator.dupe(u8, e)
        else blk: {
            var h: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(data, &h, .{});
            break :blk try std.fmt.allocPrint(self.allocator, "\"0x{s}\"", .{std.fmt.bytesToHex(h[0..8], .upper)});
        };
        errdefer self.allocator.free(tag);
        const copy = try self.allocator.dupe(u8, data);
        errdefer self.allocator.free(copy);

        for (self.blobs.items) |*b| {
            if (std.mem.eql(u8, b.container, container) and std.mem.eql(u8, b.name, name)) {
                self.allocator.free(b.etag);
                self.allocator.free(b.data);
                b.etag = tag;
                b.data = copy;
                return;
            }
        }
        try self.blobs.append(self.allocator, .{
            .container = try self.allocator.dupe(u8, container),
            .name = try self.allocator.dupe(u8, name),
            .etag = tag,
            .data = copy,
        });
    }

    fn acceptLoop(self: *FakeAzure) void {
        defer _ = posix.system.write(self.stop[1], "d", 1);
        while (Connections.next(self.listen_fd, self.stop[1])) |fd| {
            self.conns += 1;
            self.connections.serve(self, fd);
        }
    }

    pub fn serveConn(self: *FakeAzure, fd: posix.fd_t) void {
        var arena_state = std.heap.ArenaAllocator.init(self.allocator);
        defer arena_state.deinit();
        while (!self.stopping.load(.acquire)) {
            _ = arena_state.reset(.retain_capacity);
            const a = arena_state.allocator();
            const req = readHttpRequest(a, fd) catch return;
            if (!self.handleRequest(a, fd, req)) return;
        }
    }

    fn handleRequest(self: *FakeAzure, a: std.mem.Allocator, fd: posix.fd_t, req: RawReq) bool {
        // Mock Azure IMDS endpoint.
        if (std.mem.startsWith(u8, req.path, "/metadata/identity/oauth2/token")) {
            self.lock();
            self.imds_calls += 1;
            const tok = self.imds_token;
            const exp = self.imds_expires_on;
            self.unlock();
            if (!std.ascii.eqlIgnoreCase(req.header("Metadata") orelse "", "true")) {
                return sendError(a, fd, 400, "BadRequest", "Missing Metadata: true header");
            }
            const body = std.fmt.allocPrint(
                a,
                "{{\"access_token\":\"{s}\",\"expires_on\":\"{d}\",\"expires_in\":\"86400\",\"token_type\":\"Bearer\"}}",
                .{ tok, exp },
            ) catch return false;
            return sendResp(a, fd, 200, "OK", &.{.{ .name = "Content-Type", .value = "application/json" }}, body);
        }

        // Real Azure Blob Storage requires `x-ms-version`.
        if (req.header("x-ms-version") == null) {
            return sendError(a, fd, 400, "MissingRequiredHeader", "x-ms-version header is required");
        }

        // Fault injection (e.g. transient 503 ServerBusy).
        self.lock();
        if (self.fail_next_count > 0) {
            self.fail_next_count -= 1;
            const st = self.fail_next_status;
            const code = self.fail_next_code;
            self.unlock();
            return sendError(a, fd, st, code, "Injected transient Azure error");
        }
        const auth_mode = self.auth_mode;
        const expected_key = self.expected_shared_key;
        const expected_bearer = self.expected_bearer;
        const expected_sas = self.expected_sas;
        const account = self.account;
        const path_prefix = self.path_prefix;
        self.unlock();

        // Auth verification.
        switch (auth_mode) {
            .any => {},
            .bearer => {
                const got = req.header("Authorization") orelse return sendError(a, fd, 401, "AuthenticationFailed", "Missing Bearer token");
                const want = std.fmt.allocPrint(a, "Bearer {s}", .{expected_bearer}) catch return false;
                if (!std.mem.eql(u8, got, want)) return sendError(a, fd, 403, "AuthenticationFailed", "Invalid Bearer token");
            },
            .sas => {
                if (std.mem.indexOf(u8, req.query, expected_sas) == null) {
                    return sendError(a, fd, 403, "AuthenticationFailed", "Missing or invalid SAS query");
                }
            },
            .shared_key => {
                const got = req.header("Authorization") orelse return sendError(a, fd, 403, "AuthenticationFailed", "Missing SharedKey");
                const cfg: azure_auth.Config = .{
                    .account = account,
                    .host = req.header("Host") orelse "",
                    .connect_host = "",
                    .path_prefix = path_prefix,
                    .auth = .shared_key,
                    .shared_key = expected_key,
                };
                const expected_sig = azure_auth.signSharedKey(
                    a,
                    cfg,
                    req.method,
                    req.path,
                    if (req.query.len > 0) req.query else null,
                    req.headers,
                    req.body.len,
                ) catch return sendError(a, fd, 500, "InternalError", "sign failed");
                const want = std.fmt.allocPrint(a, "SharedKey {s}:{s}", .{ account, expected_sig }) catch return false;
                if (!std.mem.eql(u8, got, want)) {
                    return sendError(a, fd, 403, "AuthenticationFailed", "SharedKey signature mismatch");
                }
            },
        }

        // Strip optional Azurite path prefix (`/devstoreaccount1`).
        var rel_path = req.path;
        if (path_prefix.len > 0) {
            if (!std.mem.startsWith(u8, rel_path, path_prefix)) {
                return sendError(a, fd, 404, "ContainerNotFound", "Missing account prefix");
            }
            rel_path = rel_path[path_prefix.len..];
        }
        if (rel_path.len < 2 or rel_path[0] != '/') {
            return sendError(a, fd, 400, "InvalidUri", "Bad path");
        }
        const no_lead = rel_path[1..];
        const slash = std.mem.indexOfScalar(u8, no_lead, '/');
        const container = if (slash) |i| no_lead[0..i] else no_lead;
        const raw_blob = if (slash) |i| no_lead[i + 1 ..] else "";
        const blob_name = azure_auth.urlDecode(a, raw_blob) catch return false;

        // List Blobs: GET /<container>?comp=list&restype=container
        if (std.mem.eql(u8, req.method, "GET") and
            std.mem.eql(u8, queryParam(a, req.query, "restype") orelse "", "container") and
            std.mem.eql(u8, queryParam(a, req.query, "comp") orelse "", "list"))
        {
            return self.handleList(a, fd, container, req.query);
        }

        if (blob_name.len == 0) return sendError(a, fd, 400, "InvalidBlobOrBlock", "Missing blob name");

        const lookup_name = if (queryParam(a, req.query, "snapshot")) |snap|
            std.fmt.allocPrint(a, "{s}?snapshot={s}", .{ blob_name, snap }) catch return false
        else if (queryParam(a, req.query, "versionid")) |vid|
            std.fmt.allocPrint(a, "{s}?versionid={s}", .{ blob_name, vid }) catch return false
        else
            blob_name;

        if (std.mem.eql(u8, req.method, "HEAD")) return self.handleHead(a, fd, container, lookup_name, req);
        if (std.mem.eql(u8, req.method, "GET")) return self.handleGet(a, fd, container, lookup_name, req);
        if (std.mem.eql(u8, req.method, "PUT")) {
            const comp = queryParam(a, req.query, "comp") orelse "";
            if (std.mem.eql(u8, comp, "block")) return self.handlePutBlock(a, fd, container, blob_name, req);
            if (std.mem.eql(u8, comp, "blocklist")) return self.handlePutBlockList(a, fd, container, blob_name, req);
            return self.handlePutBlob(a, fd, container, blob_name, req);
        }
        return sendError(a, fd, 405, "UnsupportedHttpVerb", "Method not allowed");
    }

    fn handleHead(self: *FakeAzure, a: std.mem.Allocator, fd: posix.fd_t, container: []const u8, name: []const u8, req: RawReq) bool {
        self.lock();
        self.heads += 1;
        self.if_matches += @intFromBool(req.header("If-Match") != null);
        const found = self.findBlobLocked(container, name);
        if (found == null) {
            self.unlock();
            return sendHeadError(a, fd, 404, "BlobNotFound");
        }
        const etag = a.dupe(u8, found.?.etag) catch {
            self.unlock();
            return false;
        };
        const size = found.?.data.len;
        const ignore_im = self.ignore_if_match;
        const said: http.Header = if (self.untagged) |date|
            .{ .name = "Last-Modified", .value = date }
        else
            .{ .name = "ETag", .value = etag };
        self.unlock();

        if (!ignore_im) if (req.header("If-Match")) |im| {
            if (!sameEtag(im, etag)) return sendHeadError(a, fd, 412, "ConditionNotMet");
        };
        if (req.header("If-None-Match")) |inm| {
            if (sameEtag(inm, etag)) {
                self.lock();
                self.not_modifieds += 1;
                self.unlock();
                return sendResp(a, fd, 304, "Not Modified", &.{.{ .name = "ETag", .value = etag }}, "");
            }
        }
        const clen = std.fmt.allocPrint(a, "{d}", .{size}) catch return false;
        self.lock();
        if (self.replace_after_head) |rep| {
            if (std.mem.eql(u8, rep.container, container) and std.mem.eql(u8, rep.name, name)) {
                self.replace_after_head = null;
                self.putBlobLocked(rep.container, rep.name, rep.data, rep.etag) catch {
                    self.unlock();
                    return false;
                };
            }
        }
        self.unlock();
        return sendHeadOk(a, fd, &.{
            .{ .name = "Content-Length", .value = clen },
            said,
            .{ .name = "Accept-Ranges", .value = "bytes" },
        });
    }

    fn handleGet(self: *FakeAzure, a: std.mem.Allocator, fd: posix.fd_t, container: []const u8, name: []const u8, req: RawReq) bool {
        if (req.header("Range")) |rng| {
            // Strictly enforce Azure Blob Storage's rejection of suffix byte ranges (`bytes=-N`).
            if (std.mem.startsWith(u8, rng, "bytes=-")) {
                self.lock();
                self.suffix_rejections += 1;
                self.unlock();
                return sendError(a, fd, 400, "InvalidHeaderValue", "Azure Blob Storage does not support suffix ranges");
            }
        }
        self.lock();
        self.gets += 1;
        self.if_matches += @intFromBool(req.header("If-Match") != null);
        const found = self.findBlobLocked(container, name);
        if (found == null) {
            self.unlock();
            return sendError(a, fd, 404, "BlobNotFound", "The specified blob does not exist.");
        }
        if (self.changes_after) |n| if (self.get_bytes >= n) {
            found.?.etag[1] = '?';
        };
        const etag = a.dupe(u8, found.?.etag) catch {
            self.unlock();
            return false;
        };
        // Only what is sent: many requests at once for a large blob would take many times its size.
        const len = found.?.data.len;
        const from, const to = rangeOf(req.header("Range"), len) orelse .{ 0, 0 };
        const data = a.dupe(u8, found.?.data[from..to]) catch {
            self.unlock();
            return false;
        };
        const ignore_im = self.ignore_if_match;
        const said: http.Header = if (self.untagged) |date|
            .{ .name = "Last-Modified", .value = date }
        else
            .{ .name = "ETag", .value = etag };
        self.unlock();

        if (!ignore_im) if (req.header("If-Match")) |im| {
            if (!sameEtag(im, etag)) return sendError(a, fd, 412, "ConditionNotMet", "The condition specified was not met.");
        };
        if (req.header("If-None-Match")) |inm| {
            if (sameEtag(inm, etag)) {
                self.lock();
                self.not_modifieds += 1;
                self.unlock();
                return sendResp(a, fd, 304, "Not Modified", &.{.{ .name = "ETag", .value = etag }}, "");
            }
        }

        if (req.header("Range")) |rng| {
            if (!std.mem.startsWith(u8, rng, "bytes=")) return sendError(a, fd, 400, "InvalidHeaderValue", "Bad Range");
            if (rangeOf(rng, len) == null) return sendError(a, fd, 416, "InvalidRange", "Range out of bounds");
            self.lock();
            self.get_bytes += data.len;
            self.unlock();
            const cr = std.fmt.allocPrint(a, "bytes {d}-{d}/{d}", .{ from, to - 1, len }) catch return false;
            return sendResp(a, fd, 206, "Partial Content", &.{
                said,
                .{ .name = "Content-Range", .value = cr },
            }, data);
        }

        self.lock();
        self.get_bytes += data.len;
        self.unlock();
        return sendResp(a, fd, 200, "OK", &.{.{ .name = "ETag", .value = etag }}, data);
    }

    fn handleList(self: *FakeAzure, a: std.mem.Allocator, fd: posix.fd_t, container: []const u8, query: []const u8) bool {
        const prefix = queryParam(a, query, "prefix") orelse "";
        const marker_str = queryParam(a, query, "marker") orelse "";
        const max_res_param = queryParam(a, query, "maxresults");

        self.lock();
        self.lists += 1;
        if (self.list_body) |raw| {
            const unframed = self.list_unframed;
            self.unlock();
            if (unframed) {
                _ = writeAllFd(fd, "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n\r\n");
                _ = writeAllFd(fd, raw);
                return false;
            }
            return sendResp(a, fd, 200, "OK", &.{.{ .name = "Content-Type", .value = "application/xml" }}, raw);
        }
        const page_limit = @min(
            self.list_page_size,
            if (max_res_param) |m| std.fmt.parseInt(usize, m, 10) catch 5000 else 5000,
        );
        const Item = struct { name: []const u8, len: usize };
        var matched: std.ArrayList(Item) = .empty;
        for (self.blobs.items) |b| {
            if (!std.mem.eql(u8, b.container, container)) continue;
            if (!std.mem.startsWith(u8, b.name, prefix)) continue;
            matched.append(a, .{ .name = a.dupe(u8, b.name) catch {
                self.unlock();
                return false;
            }, .len = b.data.len }) catch {
                self.unlock();
                return false;
            };
        }
        self.unlock();

        std.sort.pdq(Item, matched.items, {}, struct {
            fn lt(_: void, x: Item, y: Item) bool {
                return std.mem.lessThan(u8, x.name, y.name);
            }
        }.lt);

        const start_idx: usize = if (marker_str.len > 0) std.fmt.parseInt(usize, marker_str, 10) catch 0 else 0;
        const end_idx: usize = @min(matched.items.len, start_idx + @max(1, page_limit));

        var xml: std.ArrayList(u8) = .empty;
        xml.appendSlice(a, "<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults><Blobs>") catch return false;
        for (matched.items[start_idx..end_idx]) |it| {
            xml.appendSlice(a, "<Blob><Name>") catch return false;
            for (it.name) |c| {
                const esc: []const u8 = switch (c) {
                    '&' => "&amp;",
                    '<' => "&lt;",
                    '>' => "&gt;",
                    else => &.{c},
                };
                xml.appendSlice(a, esc) catch return false;
            }
            xml.print(a, "</Name><Properties><Content-Length>{d}</Content-Length></Properties></Blob>", .{
                it.len,
            }) catch return false;
        }
        xml.appendSlice(a, "</Blobs>") catch return false;
        if (end_idx < matched.items.len) {
            xml.print(a, "<NextMarker>{d}</NextMarker>", .{end_idx}) catch return false;
        } else {
            xml.appendSlice(a, "<NextMarker />") catch return false;
        }
        xml.appendSlice(a, "</EnumerationResults>") catch return false;
        return sendResp(a, fd, 200, "OK", &.{.{ .name = "Content-Type", .value = "application/xml" }}, xml.items);
    }

    fn handlePutBlob(self: *FakeAzure, a: std.mem.Allocator, fd: posix.fd_t, container: []const u8, name: []const u8, req: RawReq) bool {
        const btype = req.header("x-ms-blob-type") orelse "";
        if (!std.ascii.eqlIgnoreCase(btype, "BlockBlob")) {
            return sendError(a, fd, 400, "MissingRequiredHeader", "x-ms-blob-type: BlockBlob is required");
        }
        self.lock();
        self.puts += 1;
        self.putBlobLocked(container, name, req.body, null) catch {
            self.unlock();
            return false;
        };
        const etag = a.dupe(u8, self.findBlobLocked(container, name).?.etag) catch {
            self.unlock();
            return false;
        };
        self.unlock();
        return sendResp(a, fd, 201, "Created", &.{.{ .name = "ETag", .value = etag }}, "");
    }

    fn handlePutBlock(self: *FakeAzure, a: std.mem.Allocator, fd: posix.fd_t, container: []const u8, name: []const u8, req: RawReq) bool {
        const block_id = queryParam(a, req.query, "blockid") orelse
            return sendError(a, fd, 400, "InvalidQueryParameterValue", "Missing blockid");
        // Verify valid Base64 block ID and uniform length per blob (real Azure requirement).
        _ = std.base64.standard.Decoder.calcSizeForSlice(block_id) catch
            return sendError(a, fd, 400, "InvalidBlockId", "blockid is not valid base64");

        self.lock();
        defer self.unlock();
        for (self.staged.items) |s| {
            if (std.mem.eql(u8, s.container, container) and std.mem.eql(u8, s.name, name)) {
                if (s.id.len != block_id.len) {
                    return sendError(a, fd, 400, "InvalidBlockId", "All block IDs for a blob must have equal length");
                }
            }
        }
        self.put_blocks += 1;
        for (self.staged.items) |*s| {
            if (std.mem.eql(u8, s.container, container) and std.mem.eql(u8, s.name, name) and std.mem.eql(u8, s.id, block_id)) {
                self.allocator.free(s.data);
                s.data = self.allocator.dupe(u8, req.body) catch return false;
                return sendResp(a, fd, 201, "Created", &.{}, "");
            }
        }
        self.staged.append(self.allocator, .{
            .container = self.allocator.dupe(u8, container) catch return false,
            .name = self.allocator.dupe(u8, name) catch return false,
            .id = self.allocator.dupe(u8, block_id) catch return false,
            .data = self.allocator.dupe(u8, req.body) catch return false,
        }) catch return false;
        return sendResp(a, fd, 201, "Created", &.{}, "");
    }

    fn handlePutBlockList(self: *FakeAzure, a: std.mem.Allocator, fd: posix.fd_t, container: []const u8, name: []const u8, req: RawReq) bool {
        var assembled: std.ArrayList(u8) = .empty;
        self.lock();
        self.put_block_lists += 1;
        var pos: usize = 0;
        while (std.mem.indexOfPos(u8, req.body, pos, "<Latest>")) |tag_start| {
            const after = tag_start + "<Latest>".len;
            const end = std.mem.indexOfPos(u8, req.body, after, "</Latest>") orelse {
                self.unlock();
                return sendError(a, fd, 400, "InvalidXmlDocument", "Unclosed Latest tag");
            };
            const id = req.body[after..end];
            var found: ?[]const u8 = null;
            for (self.staged.items) |s| {
                if (std.mem.eql(u8, s.container, container) and std.mem.eql(u8, s.name, name) and std.mem.eql(u8, s.id, id)) {
                    found = s.data;
                    break;
                }
            }
            if (found == null) {
                self.unlock();
                return sendError(a, fd, 400, "InvalidBlockList", "Referenced block not staged");
            }
            assembled.appendSlice(a, found.?) catch {
                self.unlock();
                return false;
            };
            pos = end + "</Latest>".len;
        }
        self.putBlobLocked(container, name, assembled.items, null) catch {
            self.unlock();
            return false;
        };
        // Committing a block list discards all uncommitted blocks staged for this blob (real Azure behavior).
        var keep: usize = 0;
        for (self.staged.items) |s| {
            if (std.mem.eql(u8, s.container, container) and std.mem.eql(u8, s.name, name)) {
                self.allocator.free(s.container);
                self.allocator.free(s.name);
                self.allocator.free(s.id);
                self.allocator.free(s.data);
            } else {
                self.staged.items[keep] = s;
                keep += 1;
            }
        }
        self.staged.items.len = keep;
        const etag = a.dupe(u8, self.findBlobLocked(container, name).?.etag) catch {
            self.unlock();
            return false;
        };
        self.unlock();
        return sendResp(a, fd, 201, "Created", &.{.{ .name = "ETag", .value = etag }}, "");
    }

    fn findBlobLocked(self: *FakeAzure, container: []const u8, name: []const u8) ?*Blob {
        for (self.blobs.items) |*b| {
            if (std.mem.eql(u8, b.container, container) and std.mem.eql(u8, b.name, name)) return b;
        }
        return null;
    }
};

const RawReq = struct {
    method: []const u8,
    path: []const u8,
    query: []const u8,
    headers: []const http.Header,
    body: []const u8,

    fn header(self: RawReq, name: []const u8) ?[]const u8 {
        for (self.headers) |h| if (std.ascii.eqlIgnoreCase(h.name, name)) return h.value;
        return null;
    }
};

fn readHttpRequest(a: std.mem.Allocator, fd: posix.fd_t) !RawReq {
    var buf: std.ArrayList(u8) = .empty;
    var tmp: [4096]u8 = undefined;
    var head_end: ?usize = null;
    while (head_end == null) {
        const n = readFd(fd, &tmp) orelse return error.Closed;
        if (n == 0) return error.Closed;
        try buf.appendSlice(a, tmp[0..n]);
        if (std.mem.indexOf(u8, buf.items, "\r\n\r\n")) |idx| head_end = idx;
    }
    const hend = head_end.?;
    const head = buf.items[0..hend];
    const line_end = std.mem.indexOf(u8, head, "\r\n") orelse return error.BadRequest;
    const req_line = head[0..line_end];
    var parts = std.mem.splitScalar(u8, req_line, ' ');
    const method = parts.next() orelse return error.BadRequest;
    const target = parts.next() orelse return error.BadRequest;
    const qmark = std.mem.indexOfScalar(u8, target, '?');
    const path = if (qmark) |q| target[0..q] else target;
    const query = if (qmark) |q| target[q + 1 ..] else "";

    var headers: std.ArrayList(http.Header) = .empty;
    var content_len: usize = 0;
    var lines = std.mem.splitSequence(u8, head[line_end + 2 ..], "\r\n");
    while (lines.next()) |line| {
        if (line.len == 0) continue;
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        const name = std.mem.trim(u8, line[0..colon], " \t");
        const val = std.mem.trim(u8, line[colon + 1 ..], " \t");
        try headers.append(a, .{ .name = name, .value = val });
        if (std.ascii.eqlIgnoreCase(name, "Content-Length")) {
            content_len = std.fmt.parseInt(usize, val, 10) catch 0;
        }
    }
    const body_start = hend + 4;
    var body: std.ArrayList(u8) = .empty;
    if (content_len > 0) {
        try body.ensureTotalCapacity(a, content_len);
        const have = @min(content_len, buf.items.len - body_start);
        try body.appendSlice(a, buf.items[body_start..][0..have]);
        while (body.items.len < content_len) {
            const need = @min(tmp.len, content_len - body.items.len);
            const n = readFd(fd, tmp[0..need]) orelse return error.Closed;
            if (n == 0) return error.Closed;
            try body.appendSlice(a, tmp[0..n]);
        }
    }
    return .{
        .method = method,
        .path = path,
        .query = query,
        .headers = headers.items,
        .body = body.items,
    };
}

fn queryParam(a: std.mem.Allocator, query: []const u8, want: []const u8) ?[]const u8 {
    var it = std.mem.splitScalar(u8, query, '&');
    while (it.next()) |kv| {
        if (kv.len == 0) continue;
        const eq = std.mem.indexOfScalar(u8, kv, '=') orelse continue;
        if (std.ascii.eqlIgnoreCase(kv[0..eq], want)) {
            return azure_auth.urlDecode(a, kv[eq + 1 ..]) catch null;
        }
    }
    return null;
}

/// The first byte that is asked for and the one after the last. Null if nobody can answer that.
fn rangeOf(header: ?[]const u8, len: usize) ?[2]usize {
    const said = header orelse return .{ 0, len };
    if (!std.mem.startsWith(u8, said, "bytes=")) return null;
    var ends = std.mem.splitScalar(u8, said["bytes=".len..], '-');
    const from = std.fmt.parseInt(usize, ends.first(), 10) catch return null;
    const last = ends.next() orelse return null;
    const to = if (last.len == 0) len else @min(len, (std.fmt.parseInt(usize, last, 10) catch return null) +| 1);
    return if (from < to) .{ from, to } else null;
}

fn sameEtag(left: []const u8, right: []const u8) bool {
    const a = trimQuotes(left);
    const b = trimQuotes(right);
    return std.mem.eql(u8, a, b);
}

fn trimQuotes(s: []const u8) []const u8 {
    const t = std.mem.trim(u8, s, " \t");
    if (t.len >= 2 and t[0] == '"' and t[t.len - 1] == '"') return t[1 .. t.len - 1];
    return t;
}

fn sendResp(a: std.mem.Allocator, fd: posix.fd_t, status: u16, reason: []const u8, headers: []const http.Header, body: []const u8) bool {
    var out: std.ArrayList(u8) = .empty;
    out.print(a, "HTTP/1.1 {d} {s}\r\n", .{ status, reason }) catch return false;
    for (headers) |h| out.print(a, "{s}: {s}\r\n", .{ h.name, h.value }) catch return false;
    out.print(a, "Content-Length: {d}\r\n\r\n", .{body.len}) catch return false;
    out.appendSlice(a, body) catch return false;
    return writeAllFd(fd, out.items);
}

fn sendHeadOk(a: std.mem.Allocator, fd: posix.fd_t, headers: []const http.Header) bool {
    var out: std.ArrayList(u8) = .empty;
    out.appendSlice(a, "HTTP/1.1 200 OK\r\n") catch return false;
    for (headers) |h| out.print(a, "{s}: {s}\r\n", .{ h.name, h.value }) catch return false;
    out.appendSlice(a, "\r\n") catch return false;
    return writeAllFd(fd, out.items);
}

fn sendHeadError(a: std.mem.Allocator, fd: posix.fd_t, status: u16, code: []const u8) bool {
    var out: std.ArrayList(u8) = .empty;
    out.print(a, "HTTP/1.1 {d} Error\r\nx-ms-error-code: {s}\r\nContent-Length: 0\r\n\r\n", .{ status, code }) catch return false;
    return writeAllFd(fd, out.items);
}

fn sendError(a: std.mem.Allocator, fd: posix.fd_t, status: u16, code: []const u8, msg: []const u8) bool {
    const body = std.fmt.allocPrint(
        a,
        "<?xml version=\"1.0\" encoding=\"utf-8\"?><Error><Code>{s}</Code><Message>{s}</Message></Error>",
        .{ code, msg },
    ) catch return false;
    return sendResp(a, fd, status, "Error", &.{
        .{ .name = "Content-Type", .value = "application/xml" },
        .{ .name = "x-ms-error-code", .value = code },
    }, body);
}

fn readFd(fd: posix.fd_t, buf: []u8) ?usize {
    while (true) {
        const rc = posix.system.read(fd, buf.ptr, buf.len);
        switch (posix.errno(rc)) {
            .SUCCESS => return @intCast(rc),
            .INTR => continue,
            else => return null,
        }
    }
}

fn writeAllFd(fd: posix.fd_t, data: []const u8) bool {
    var off: usize = 0;
    while (off < data.len) {
        const rc = posix.system.write(fd, data[off..].ptr, data.len - off);
        switch (posix.errno(rc)) {
            .SUCCESS => {
                if (rc == 0) return false;
                off += @intCast(rc);
            },
            .INTR => continue,
            else => return false,
        }
    }
    return true;
}

fn waitReadable(fd: posix.fd_t, timeout_ms: u32) bool {
    var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
    return posix.errno(posix.system.poll(&pfd, 1, @intCast(timeout_ms))) == .SUCCESS and
        (pfd[0].revents & posix.POLL.IN) != 0;
}
