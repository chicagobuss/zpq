# Structured aggregate plan v1

The coordinator and native worker negotiate before sending query inputs. A request
`{"operation":"capabilities"}` has no inputs. The worker acknowledges
`structured_plan_versions: [1]` and `prepare_aggregate_version: 1`. A missing or
incompatible acknowledgement refuses dispatch. An older worker's successful
unrelated response is insufficient.

Preparation uses `operation: "prepare_aggregate"`, `plan_version: 1`, inputs and
the caller's original aggregate, optional group_by and filter fields. The native
fragment grammar parses these fields. Footer-only opening and the execution
planner validate the query without running a scan. The response contains:

- `inputs` and `row_group_counts`, in input order;
- `read_bytes`, per input, the compressed bytes of the columns the query reads, less the row groups its statistics prune. The
  coordinator chooses the width and balances the split by it; a worker that predates it omits it, and the split goes
  by row groups.
- `plan_version: 1` and `plan`, the schema-independent tagged syntax;
- `aggregates`, with each merge function and original output name;
- `groups`, the original group output names in key order;
- `avg_decimal`, the DECIMAL type of each AVG's input by worker alias, `{}` with none. The coordinator finalizes a DECIMAL
  mean at that type (`Dec.avg`) and refuses a response without it, which a worker that predates it cannot send.
- `column_types`, the settled type of each column the files store as unlike types: its leaf index and a Parquet `SchemaElement` in
  base64, `[]` with none.
  The coordinator adds a non-empty list to every worker query and refuses a worker that does not answer
  `column_types_settled`.

COUNT, SUM, MIN, MAX and AVG merge. DISTINCT and other holistic aggregates refuse
preparation. Worker aliases `_aN`/`_gN` and AVG partial-state mode are separate
fields; the coordinator constructs no aggregate or GROUP BY SQL.

A worker query carries inputs, row_groups, plan_version and plan. The worker binds
the syntax against its own footer through the common native semantic builders.
Column references retain quoted path semantics. Numeric and predicate literal
tokens stay strings in JSON, preserving precision through coordinators. No bound
column indices, physical-type proofs, regex handles or membership tables cross
the wire. Expression and predicate depths are bounded during binding; JSON
nesting is checked before recursive typed decoding. Unsupported versions and
mixed plan/text fields refuse instead of silently falling back.

Legacy text requests remain supported. The coordinator caches an acknowledgement
for the life of its process only when the worker is a published (immutable) version,
`name:7` or a version ARN, keyed by account, region, name and version, and sends
preparation and every partial to that same version. An alias, `$LATEST` or an
unqualified name is negotiated on every query, before any input is sent. With the
optional coordinator `counts` (and no `*` pattern among the inputs) the plan comes
from preparing the first input alone; the full preparation of every input, with its
footer and schema checks, runs concurrently with the scatter, and the query answers
only if both succeed. A refusal from the full preparation refuses the query and its
partial answers are discarded. Counts remain trusted for scheduling; a range past a
footer still fails that worker.
Query output ordering and LIMIT apply after merging.

## Plan version 2: a flat list of nodes (0.7.0)

Version 1 writes a plan as the nested JSON of the syntax tree, two to four JSON levels per level of expression, so
what a plan may nest is a wire limit (304 levels) and both ends recurse as deep as the plan. Version 2 writes the same
tree as a list of nodes whose operands are indices of earlier nodes. It nests five JSON containers however long or deep
its expressions are, the encoder walks it with a stack of its own and the decoder reads it in one pass, so neither end
recurses over it. It is a wire format, not a limit: the binder's expression depth limits are what they were.

**Capabilities.** A worker answers `structured_plan_versions: [1, 2]`. `prepare_aggregate_version: 1` is the version of
the preparation operation and `partial_aggregate_version: 2` of the partial protocol (below); neither moves with the
plan version.

**Negotiation.** Before the preparation the coordinator asks every worker endpoint for its capabilities and takes the
highest plan version they all list: 2 for a fleet of workers from this release, 1 if any worker lists only 1, so a plan
reaches no worker that cannot read it. What a worker does not say it does not do, and nothing is read as an implicit
version 1:

| A capability answer | Result |
|---|---|
| lists 1 and 2 (or only one of them) in `structured_plan_versions`, and `prepare_aggregate_version` is 1 | that worker's versions |
| `structured_plan_versions` absent, empty, or listing nothing this build speaks; `prepare_aggregate_version` absent or not 1; an error answer | `UnsupportedPlanVersion`: it does not advertise structured plans |
| `structured_plan_versions` present and not an array; the answer is not an object | `InvalidWorkerResponse`: it is no capability answer |
| every worker answers, with no version in common | `UnsupportedPlanVersion` |

Entries of the list that are not the whole numbers 1 or 2 are ignored. Nothing is sent but the capability questions
until a version is settled. The preparation and every query then name that version, and a preparation that answers
another one is refused.

**Refusing a plan version 1 cannot carry.** When version 1 is what the fleet needs, the coordinator parses the
aggregate, group-by and filter fragments as a worker does (no input is read) and refuses a plan version 1 cannot carry
as `PlanTooDeep` before any preparation is sent, wherever the preparing worker is in the fleet and whatever build it
is: a worker of an earlier build opens its inputs and binds before it serializes, and would answer its binder's depth
refusal or an input error instead. A fragment that does not parse is left to the worker to name. A worker given such a
preparation directly (version 1) refuses it the same way before it expands a glob or opens a footer. What version 1
carries: a worker reads a value up to 304 levels deep counting scalars, root at 0 (a deepest container that holds
something may nest 304 containers; an empty one at 305 is read but never written), and the encoder writes at most the
JSON writer's 256 containers in a checked build, 255 inside a response's envelope, counting the whole plan, `join`
included. The rule is the same in every build. For a published (immutable) Lambda version the acknowledgement that is
cached is the set of versions it listed.

**The plan.** A version 2 plan is an object:

| Member | Meaning |
|--------|---------|
| `aggregate` | `true`. |
| `nodes` | The expressions and predicates of the query, in dependency order. |
| `calls` | Per aggregate, in order: `func`, `alias`, `arg`, `where` and `arg2` (a node index or `null`), `default_name`, and `state`, `boolean_only`, `sql_temporals` (false when absent). |
| `keys` | `null`, or per group key, in order: `expr` (a node index), `alias` and `display`. |
| `filter` | `null`, or the node index of the WHERE. |
| `join` | Absent, or the version 1 JSON of the join, which is not part of the node list and is bounded as version 1 bounds it (304 levels). |

A node is an array of its tag and its fields; an operand is a node index. Expressions: `["num", token, floating]`,
`["str", text]`, `["col", name]`, `["lbool", bool]`, `["lnull"]`, `["neg", x]`, `["pos", x]`, `["bin", op, left, right]` (`op` is the operator's name, `add`, `sub`,
`mul`, ...), `["call", name, [args...]]`, `["case", [[cond, then or null]...], else or null]`, `["cast", x]` (to text).
Predicates: `["and", [..]]`, `["or", [..]]`, `["not", p]`, `["cmp", column, make_date, op, literal]`, `["null", column,
is_not]`, `["like", column, pattern, negate, fold]`, `["in", column, make_date, [literals...], negate]`, `["between",
column, make_date, low, high, negate]`, `["bool", text]`, `["xcmp", left, op, right]` (two expressions). `op` of a
comparison is `Eq`, `NotEq`, `Lt`, `LtEq`, `Gt` or `GtEq`. Literals stay text, as in version 1.

A worker refuses a plan before it opens an input, with `bad_json`/`BadFieldType` naming `plan`, if a member is missing,
unknown or of the wrong type; if a node has a tag it does not know or the wrong number or type of fields; if an
operand is not the index of an earlier node, or names a node of the other kind (an expression where a predicate goes
or the reverse); if a node is used twice, or by nothing. Each node is used exactly once because a plan is a tree: the
binder walks it as one, so a node used twice would make the work of a request grow with its sharing, not its size.
Anything nested past five containers outside `join` is `PlanTooDeep`. A binary node's `op` is one of `add`, `sub`,
`mul`, `div`, `mod`, `intdiv`, `concat`: `neg` is the binder's own form of unary negation (a node of its own tag says
`-x`), so a binary node that carries it is refused by the decoder, and by the binder for a version 1 plan
(`BadOperator`). The wire error for every structural defect is the same,
`{"error":"bad_json","reason":"BadFieldType","field":"plan"}`: a coordinator cannot tell a node used twice from one
used by nothing, and does not need to. Each node is referenced exactly once, by an operand or by a root, and the worker
checks that before anything binds; a shared operand is not a version 2 plan (a future wire that shares nodes is a
negotiated version of its own). Version 2 names a plan's encoding only, so it is accepted by `prepare_aggregate`
without a `join` and by a query that carries a `plan`, and refused (`UnsupportedPlanVersion`, before an input is
touched) anywhere else: an aligned preparation answers footer selections and no plan, so it is version 1, and a
partial aggregate's envelope stays version 1.

**Memory.** What a request builds from its JSON beside the query (a decoded plan, the source snapshots, a partial's parsed
fragments, an alignment's snapshots and the interval filter on its key, the walk of a digest) is typed working storage of
the query. It is built only once the request is admitted, in an arena whose backing blocks are charged to the query's
`max_memory` (less what the profiler holds) as the arena obtains them, unused capacity included, so the ledger holds the
arena's live bytes and no byte twice; it is destroyed before the admission is given back, whichever way the request ends.
The engine and a replicated join run on one share, set once after the last of it is built: the budget less the profiler's
buffers, less what the ledger then holds (a plan too big for the budget is `ExceededMemoryBudget`, before an input is looked
at, and so is a request whose storage leaves the engine nothing). A structured aggregate takes the same admission as a text
one: for an embedding caller a plan-only request waits or is refused (`OverCeiling`, `WaitTimeout`) with nothing built for
it, and a malformed plan is reported once the request is admitted. The request's own JSON is parsed before there is a
budget and is not part of this: an Invoke request is at most 6 MiB (the coordinator refuses a larger body, and Lambda a
larger event), while libzpq bounds it only by the length its caller passes (up to what it can address), so an embedding
that takes untrusted bodies bounds them itself.

**Digests.** `plan_digest` of a partial is over version 1's JSON, byte for byte what the integration base hashed, for
every plan that nests up to 306 containers: a request's join is bounded at 304 levels by its own depth check and the
query's object is one more, so every digest a worker of that base ever answered is in this range, joins included. The
digest is written by a writer with no limit of its own (`std.json`'s checked writer asserts at 256 containers) whose
leaves are `std.json`'s, so it does not depend on the build. A plan that nests deeper has no such digest, its expression
tree being one that worker's binder refuses, and is hashed as version 2's JSON; a join past what a writer holds there is
`PlanTooDeep`. A response's plan, which never carries a join, is written up to 255 containers.

**Compatibility.**

Plan version 2 negotiates down to version 1 where a worker only advertises version 1, **but** the 0.7.0 coordinator
requires `partial_version: 2` (for explicit inputs) and `avg_decimal` in `prepare_aggregate` (for glob inputs) to
finalize `DECIMAL` averages consistently. Upgrade coordinators and workers together.

| Coordinator | Worker | Plan version | Result |
|-------------|--------|--------------|--------|
| before 0.7.0 | 0.7.0 | 1 | structured plan v1 parses, but explicit `partial_aggregate` returns `partial_version: 2` (refused by pre-0.7.0 coordinators) |
| 0.7.0 | before 0.7.0 | 1 | refused (`UnsupportedPartialVersion`): pre-0.7.0 workers answer `partial_version: 1` and omit `avg_decimal` in `prepare_aggregate` |
| 0.7.0 | 0.7.0 | 2 | works |
| 0.7.0 | a mix | 1 | refused (`UnsupportedPartialVersion`) if any worker predates `partial_version: 2` / `avg_decimal` |
| 0.7.0 | a worker with no plan version in common | none | `UnsupportedPlanVersion`, nothing sent |

## Partial aggregate (0.5.2)

For inputs that are not `*` patterns the coordinator makes no call before the scatter. Each worker receives
`operation: "partial_aggregate"`, `plan_version: 1`, and a `partial` object holding that worker's inputs, fractional
`row_groups`, and the caller's aggregate, group_by and filter. The worker builds the same mergeable plan
`prepare_aggregate` builds, reads its own footers, and answers with `partial_version: 2`, `schema_fingerprint`,
`plan_digest`, `aggregates` and `groups` beside its partial `agg`. The coordinator merges only when every answer
carries `partial_version: 2` and the same fingerprint, digest, aggregates, groups and `avg_decimal` (the DECIMAL type of each
AVG's input, which a DECIMAL mean is finalized at; version 1 had none), and otherwise refuses naming
the inputs.

A worker that predates `partial_aggregate` receives the envelope but refuses it before it opens an input: 0.5.1
rejects the unknown `operation` (`stringToEnum` fails) and 0.5.0 finds no top-level `inputs`, `s3_url` or `sql`
(`MissingField`). The inputs ride only inside `partial`, which those parsers ignore. `*` patterns keep the v1 path
above, because expanding a pattern still has to list the inputs before they can be split. Supplied row-group counts
only balance the fractions; a count of 0 is still one whole input, so every footer is checked. An exact range past
a footer still fails that worker.
