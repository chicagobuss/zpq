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
pub const env = @import("engine/env.zig");
pub const projection = @import("engine/projection.zig");
pub const syntax_plan = @import("engine/syntax_plan.zig");
pub const meaning_plan = @import("engine/meaning_plan.zig");
pub const join = @import("engine/join.zig");
pub const join_stage = @import("engine/join_stage.zig");
pub const join_fold = @import("engine/join_fold.zig");
pub const sql_join_run = @import("engine/sql_join_run.zig");
pub const window = @import("engine/window.zig");
pub const mem_stage = @import("engine/mem_stage.zig");
pub const group_pipe = @import("engine/group_pipe.zig");
/// Multi-stage SQL: the stage-rewrite dispatcher and the CTE, set-operation and window runners it hands to.
pub const stages = @import("engine/stages.zig");
/// The one place a SQL query's tables are opened, and its run repeated when one of them changes under it.
pub const sql_open = @import("engine/sql_open.zig");
pub const setops = @import("engine/setops.zig");
pub const cte = @import("engine/cte.zig");
pub const windows = @import("engine/windows.zig");
pub const fanout_plan = @import("engine/fanout_plan.zig");
pub const fanout = @import("engine/fanout.zig");
pub const s3_rebase = @import("engine/s3_rebase.zig");
pub const s3_fetch = @import("engine/s3_fetch.zig");
pub const input = @import("engine/input.zig");
pub const write_window = @import("engine/write_window.zig");
pub const write = @import("engine/write.zig");
pub const csv_write = @import("engine/csv_write.zig");
pub const csv_agg = @import("engine/csv_agg.zig");
pub const rank = @import("engine/rank.zig");
pub const join_topk = @import("engine/join_topk.zig");
pub const print = @import("engine/print.zig");
pub const print_window = @import("engine/print_window.zig");
pub const aggregate = @import("engine/aggregate.zig");
pub const update = @import("engine/update.zig");

pub const fetchS3Schema = input.fetchS3Schema;
pub const READ_CONCURRENCY = s3_fetch.READ_CONCURRENCY;
pub const POOL_SIZE = types.POOL_SIZE;
pub const FOOTER_PROBE_DEFAULT = s3_fetch.FOOTER_PROBE_DEFAULT;
pub const footerProbeBytes = s3_fetch.footerProbeBytes;
pub const footerProbeFor = s3_fetch.footerProbeFor;
pub const OUTPUT_POOL_SIZE = types.OUTPUT_POOL_SIZE;
pub const OutputLane = types.OutputLane;
pub const Error = types.Error;
pub const ColumnarSink = types.ColumnarSink;
pub const QueryArgs = types.QueryArgs;
pub const ObservedSources = types.ObservedSources;
pub const CompressPriority = types.CompressPriority;
pub const BloomSpec = types.BloomSpec;
pub const Context = types.Context;
pub const PoolRegistry = types.PoolRegistry;
pub const QueryResult = types.QueryResult;
pub const WriteResult = types.WriteResult;
pub const AggResult = types.AggResult;
pub const Timings = types.Timings;
pub const runQuery = aggregate.runQuery;
pub const explainAggregate = aggregate.explainAggregate;
pub const AggregateExplanation = types.AggregateExplanation;
pub const Conjunct = types.Conjunct;
pub const ResultExplanation = types.ResultExplanation;
pub const RowGroupTarget = types.RowGroupTarget;
pub const RowGroupRange = types.RowGroupRange;
pub const default_row_group_rows = types.default_row_group_rows;
pub const default_row_group_bytes = types.default_row_group_bytes;
pub const writeAggregateText = text.writeAggregateText;
pub const writeAggregateJsonValue = text.writeAggregateJsonValue;
pub const writeAggregateExplanationJson = text.writeAggregateExplanationJson;
pub const PrintFormat = types.PrintFormat;
pub const writeJsonFloat = text.writeJsonFloat;
pub const writeMembershipJson = text.writeMembershipJson;
pub const kindAt = text.kindAt;
pub const writeTypedAggValueJson = text.writeTypedAggValueJson;
pub const writeAggValueJson = text.writeAggValueJson;
pub const writeJsonQuoted = text.writeJsonQuoted;
pub const writeJsonString = text.writeJsonString;
pub const writeRedactedJsonQuoted = text.writeRedactedJsonQuoted;
pub const writeRedactedJsonString = text.writeRedactedJsonString;
pub const writeJsonText = text.writeJsonText;
pub const TextKind = text.TextKind;
pub const Temporal = text.Temporal;
pub const writeBytesCsv = text.writeBytesCsv;
pub const AnswerType = text.AnswerType;
pub const DecimalColumns = text.DecimalColumns;
pub const writeBytesJson = text.writeBytesJson;
pub const StdoutWriter = print.StdoutWriter;
pub const PrintResult = print.PrintResult;
pub const runPrint = print.runPrint;
pub const runPrintTo = print.runPrintTo;
pub const runPrintSink = print.runPrintSink;

pub const answerTextKinds = text.answerTextKinds;
pub const answerTypes = text.answerTypes;
