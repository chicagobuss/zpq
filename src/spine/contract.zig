//! Shared vocabulary. Only the driver starts tasks, funds leases, retries and publishes.
//! Implementations import this file. It imports no stage, file format or SQL parser.
const std = @import("std");
pub const Id = u32;
pub const Type = enum { boolean, int, double, text };
pub const Field = struct { name: []const u8, ty: Type, nullable: bool = false };
pub const Schema = []const Field;
pub const Source = struct { name: []const u8, schema: Schema, replayable: bool = false };

/// Expression and result IDs refer to the binder's immutable programs. Each use
/// of a relation has its own ID, even when the underlying source is shared.
pub const Bound = struct {
    sources: []const Source,
    relations: []const Relation,
    root: Id,
    pub const Relation = struct { inputs: []const Id, schema: Schema, program: Id };
};

pub const Plan = struct {
    bound: *const Bound,
    attempts: []const Attempt, // enter at zero, edges point strictly forward
    max_input_reads: ?u32 = null,
};
pub const Attempt = struct {
    steps: []const Step, // dependency order, IDs are indices
    root: Id,
    workers: usize,
    budget: Budget,
    edges: []const Edge = &.{},
};
pub const Reason = enum { proof, capacity, duplicate_build_key, unsorted };
pub const Edge = struct { reason: Reason, target: Id };
pub const Budget = struct {
    /// Simultaneously live bytes, including retained products and in-flight I/O.
    peak: usize,
    progress_bytes: usize = 0,
};
/// Driver supplies bounded allocators backed by the query's one SharedBudget.
/// No worker may acquire more capacity by racing another worker.
pub const Lease = struct { allocator: std.mem.Allocator, bytes: usize };
pub const Run = struct { plan: *const Plan, attempt: Id = 0, published: bool = false };

pub const Input = struct { producer: Id, mode: enum { pipe, sealed } };
pub const Step = struct {
    relation: Id,
    inputs: []const Input,
    schema: Schema,
    op: Op,
    pub const Op = union(enum) {
        read: ReadPlan,
        rows: Id,
        group: GroupPlan,
        build: BuildPlan,
        probe: ProbePlan,
        store_rows,
        union_all,
        sort: Id,
        window: Id,
        copy,
        finish: Id,
    };
};
pub const GroupPlan = struct {
    keys: []const Id,
    calls: []const Id,
    loop: enum { general, coded, candidates, recount } = .general,
};
pub const BuildPlan = struct { keys: []const Id, unique: bool = false };
pub const ProbePlan = struct {
    /// Probe consumes the sealed table even when its reader started early.
    build: Id,
    keys: []const Id,
    kind: enum { inner, left, semi, anti },
    residual: ?Id = null,
};
pub const ReadPlan = struct {
    source: Id,
    columns: []const Id,
    start: union(enum) { eager, after_seal: Id } = .eager,
    window: Window = .{},
    pressure: enum { fixed, serial_once } = .fixed,
};
pub const Window = struct {
    bytes: usize = 0,
    segments: usize = 1,
    /// The driver starts this many concurrent pump calls independent of
    /// compute parallelism. Local and CSV readers need zero.
    jobs: usize = 0,
    progress_bytes: usize = 0,
};

pub const Text = []const u8;
pub const Dictionary = struct { values: []const Text, codes: []const u32 };
pub const Column = struct {
    /// Set bits are present. Empty means all present. Never read an absent lane.
    valid: []const u64 = &.{},
    data: union(enum) {
        boolean: []const bool,
        int: []const i64,
        double: []const f64,
        text: []const Text,
        dictionary: Dictionary,
    },
};
/// Logical order is independent of completion. Pairs follow build input order.
pub const Position = struct { row: u64, match: u64 = 0 };
pub const Tile = struct {
    columns: []const Column,
    len: usize,
    first: u64 = 0,
    positions: []const Position = &.{}, // empty means contiguous from first
    keep: []const u64 = &.{}, // empty means all kept
};
pub const Frame = struct { bytes: []const u8, ordinal: u64, rows: u64 };
pub const Offer = union(enum) { tile: Tile, frame: Frame };
pub const Loan = struct { token: usize, offer: Offer };
pub const Membership = struct {
    ctx: *const anyopaque,
    contains: *const fn (*const anyopaque, i64) bool,
};
/// Read-only for the duration of nextTile. Copy retained masks. The driver
/// pins a sealed membership table until all readers and their pumps join.
pub const Feedback = struct {
    stop: bool = false,
    lower: ?i64 = null,
    upper: ?i64 = null,
    membership: ?Membership = null,
    keep: []const u64 = &.{},
    fetch: []const Id = &.{}, // extra columns on the current, still borrowed range
};
/// At a tile boundary preserve the next unconsumed pair and any earlier ON
/// success. A re-decoded prefix must neither fold twice nor add a LEFT pad.
pub const Cursor = struct {
    segment: u64 = 0,
    row: u64 = 0,
    match: u64 = 0,
    matched_any: bool = false,
};
pub const Reader = struct {
    ctx: *anyopaque,
    vtable: *const VTable,
    pub const VTable = struct {
        nextTile: *const fn (*anyopaque, Feedback) anyerror!?Loan,
        release: *const fn (*anyopaque, Loan) void,
        pump: ?*const fn (*anyopaque) anyerror!void = null,
        close: *const fn (*anyopaque) void,
    };
    pub fn nextTile(r: Reader, feedback: Feedback) !?Loan {
        return r.vtable.nextTile(r.ctx, feedback);
    }
    pub fn release(r: Reader, loan: Loan) void {
        r.vtable.release(r.ctx, loan);
    }
    /// One synchronous range at a time per caller. Refill on completion until
    /// EOF, failure or close. New bounds suppress unissued ranges. READ owns
    /// each credit until I/O completes and the last loan is released.
    pub fn pump(r: Reader) !void {
        const f = r.vtable.pump orelse return error.NoPump;
        try f(r.ctx);
    }
    /// Signal cancellation and wake waiters. Driver joins pumps before deinit.
    pub fn close(r: Reader) void {
        r.vtable.close(r.ctx);
    }
};

/// The driver owns the backing lease through the last consuming step.
pub const StoredRows = struct { tiles: []const Tile };
pub const GroupTable = struct { rows: StoredRows };
pub const JoinTable = struct {
    rows: StoredRows,
    index: *const anyopaque, // private to build/probe
    membership: ?Membership = null,
};
pub const Product = union(enum) { rows: StoredRows, groups: GroupTable, lookup: JoinTable };
pub const Outcome = union(enum) { sealed: Product, streamed, not_proven: Reason };

/// Consume output synchronously before acting on flow. On more the input
/// remains borrowed across resume calls. A data error is terminal.
pub const Reply = struct {
    output: ?Offer = null,
    flow: union(enum) { next: Feedback, more, not_proven: Reason } = .{ .next = .{} },
};
/// Start once per step. One worker state per worker. The driver calls drain
/// on each state, joins, then seals shared state once.
pub const Start = *const fn (Step, []const Product, Lease, usize) anyerror!Store;
pub const Store = struct {
    ctx: *anyopaque,
    worker: *const fn (*anyopaque, usize) Worker,
    seal: *const fn (*anyopaque) anyerror!Outcome,
    deinit: *const fn (*anyopaque) void,
};
pub const Worker = struct {
    ctx: *anyopaque,
    take: *const fn (*anyopaque, Offer) anyerror!Reply,
    resumeWork: *const fn (*anyopaque) anyerror!Reply,
    endBlock: *const fn (*anyopaque, u64) anyerror!Reply,
    drain: *const fn (*anyopaque) anyerror!Reply,
};
/// Staged output can abort. Irreversible writes require all retryable
/// choices to be settled before the first byte.
pub const Sink = struct {
    ctx: *anyopaque,
    staged: bool,
    write: *const fn (*anyopaque, Offer) anyerror!void,
    commit: *const fn (*anyopaque) anyerror!void,
    abort: *const fn (*anyopaque) void,
};
pub const Bind = *const fn ([]const u8, Lease) anyerror!Bound;
pub const Choose = *const fn (*const Bound, Lease) anyerror!Plan;
pub const Execute = *const fn (*Run, Lease, Sink) anyerror!void;
