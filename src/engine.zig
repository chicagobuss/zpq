//! zpq's one query entry point.
//!
//! Both binaries (the CLI and the Lambda) are thin shells over
//! `runQuery(ctx, args) -> QueryResult`. Their job is purely:
//!   - CLI: argv → QueryArgs, format JSON to stdout, exit
//!   - Lambda: Runtime API JSON → QueryArgs, format JSON response, loop
//! Everything in between — input dispatch, parallel fetch, decode,
//! scan, output — lives here.
//!
//! The architecture follows the comparable engines: a per-file `scan.Input`
//! abstraction at the engine level (Polars' `DynByteSource`) and a
//! storage-shaped helper underneath that materializes Inputs from any
//! backend (`local` mmap, `s3` parallel range-fetch). Single-file vs
//! multi-file is just `inputs.len`; no special cases.
//!
//! Sans-IO it's not — engine.zig drives the I/O. But the core of what
//! engine does (parse, plan, decode, fold) lives in `core/`. Engine is
//! the IO orchestration layer that turns "list of paths/URLs and a
//! query" into "the bytes the query needs, fetched optimally, then
//! decoded through `core.scan.runMultiAggregate`."

pub const types = @import("engine/types.zig");
pub const text = @import("engine/text.zig");
pub const json_string = @import("engine/json_string.zig");
pub const setops = @import("engine/setops.zig");
pub const fanout = @import("engine/fanout.zig");
pub const csv_write = @import("engine/csv_write.zig");
pub const POOL_SIZE = types.POOL_SIZE;
pub const OutputLane = types.OutputLane;
pub const ColumnarSink = types.ColumnarSink;
pub const CompressPriority = types.CompressPriority;
pub const BloomSpec = types.BloomSpec;
pub const WriteResult = types.WriteResult;
pub const RowGroupTarget = types.RowGroupTarget;
pub const RowGroupRange = types.RowGroupRange;
pub const writeMembershipJson = text.writeMembershipJson;
pub const writeJsonQuoted = text.writeJsonQuoted;
pub const writeJsonString = text.writeJsonString;
pub const writeRedactedJsonQuoted = text.writeRedactedJsonQuoted;
pub const writeRedactedJsonString = text.writeRedactedJsonString;
