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
- `plan_version: 1` and `plan`, the schema-independent tagged syntax;
- `aggregates`, with each merge function and original output name;
- `groups`, the original group output names in key order;
- `avg_decimal`, the DECIMAL type of each AVG's input by worker alias, `{}` with none. The coordinator finalizes a DECIMAL
  mean at that type (`Dec.avg`) and refuses a response without it, which a worker that predates it cannot send.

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
reaches no worker that cannot read it. A fleet with no version in common, or a worker whose answer lists no plan
versions, is `UnsupportedPlanVersion` and nothing is sent. The preparation and every query then name that version, and
a preparation that answers another one is refused. The preparation is where a plan too deep for version 1 is refused,
as `PlanTooDeep`, before any worker reads a footer: a worker reads version 1 plans up to 304 levels of JSON, and the
encoder writes them up to 255, the most the JSON writer holds in a checked build. For a published (immutable) Lambda
version the acknowledgement that is cached is the set of versions it listed.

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
`["str", text]`, `["col", name]`, `["neg", x]`, `["bin", op, left, right]` (`op` is the operator's name, `add`, `sub`,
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
Anything nested past five containers outside `join` is `PlanTooDeep`. Version 2 names a plan's encoding, so it is
accepted by `prepare_aggregate` and by a query that carries a `plan`, and refused (`UnsupportedPlanVersion`) anywhere
else; a partial aggregate's envelope stays version 1.

**Digests.** `plan_digest` of a partial is over version 1's JSON wherever version 1 can carry the plan, so a digest
that existed is the digest, and over version 2's JSON for a plan too deep for version 1.

**Compatibility.**

| Coordinator | Worker | Plan version | Result |
|-------------|--------|--------------|--------|
| before 0.7.0 | 0.7.0 | 1 | works: workers read version 1 unchanged |
| 0.7.0 | before 0.7.0 | 1 | works: the worker lists only 1; a plan version 1 cannot carry is `PlanTooDeep` |
| 0.7.0 | 0.7.0 | 2 | works |
| 0.7.0 | a mix | 1 | works; the fleet is as new as its oldest worker |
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
