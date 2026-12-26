//! Aggregate kernels — sum / count / min / max / avg with optional
//! per-aggregate `FILTER (WHERE pred)` clause.
//!
//! Architectural shape:
//!
//!   AggCall — one call site (e.g. `sum(cost) FILTER (WHERE foo='bar') AS total`)
//!   Accumulator — running state for one AggCall, updated per-RG
//!   updateOne(state, batch, sel, call) — per-RG update path
//!   finalize(state, call) — fold accumulator into a Batch.Column for emit
//!
//! Conditional aggs (the FILTER clause) compose with the outer query
//! `--filter`: the per-agg SelectionVector starts as a copy of the
//! query's surviving rows, then ANDs in the per-agg predicate.
//!
//! The output of an aggregate workload is a 1-row parquet file, one
//! column per agg; avg is its finalized mean. `avg_state` emits two
//! columns (`<alias>__sum`, `<alias>__count`) so downstream re-
//! aggregation across N files preserves the algebra: a tier-2
//! re-aggregate is `sum(<alias>__sum) / sum(<alias>__count)`. You
//! cannot average means; you can sum sums and counts and divide once
//! at the end.

pub const types = @import("aggregate/types.zig");
pub const AggFunc = types.AggFunc;
pub const AggCall = types.AggCall;
pub const ResultShape = types.ResultShape;
pub const F64Sum = types.F64Sum;
pub const resolveResult = types.resolveResult;

pub const scalar_mod = @import("aggregate/scalar.zig");
pub const prefix16 = scalar_mod.prefix16;
pub const OutputCol = types.OutputCol;
pub const u64Lane = scalar_mod.u64Lane;

// ============================================================
// Tests
// ============================================================

pub const keys_mod = @import("aggregate/keys.zig");
pub const KeyArena = keys_mod.KeyArena;
