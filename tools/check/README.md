# zpq-check

`zig build check-runner -Doptimize=ReleaseSafe` installs `zig-out/bin/zpq-check`, the correctness runner. Every case runs
the program `zpq`, so it tests what its users get; the DuckDB 2.0 CLI is the oracle; PyArrow is the strict reader of every file zpq writes
(`readback.py`, which prints what it read and holds no comparison policy). `compare.zig` is the one comparison
policy: NULLs, exact integers and DECIMALs, declared DOUBLE sums, NaN and infinity tokens, booleans, temporals, and
decimal means rounded half away from zero.

```sh
zpq-check --cases tools/check/cases/agg.json [--cases ...] [--only ID] [--no-cache]
```

A landing checks TPC-H and TPC-DS with `.venv/bin/python tools/check/tpc_answers.py --check --generate`, which exits 0 only when that rerun matches `tools/check/tpc_ledger.json` byte for byte.

DuckDB runs with `-no-init`, `threads=1`, and only `TZ` (UTC unless set), `LC_ALL=C` and `PATH` in its
environment. Answers are cached under `~/.cache/zpq-check/oracle`, keyed by that configuration, the DuckDB
binary's hash, the SQL verbatim, and the absolute path and hash of every file a quoted literal (or quoted name) in it
names (a glob: each match's path and hash). Nothing in a key or an answer is rewritten, so an answer is only ever
returned for the same SQL over the same files at the same paths. A question is not cached when a file it names cannot
be hashed or is a symlink, when a glob uses `?` or `[`, when a file reader's arguments are not plain literals (a
computed path), when it calls `glob`, `read_blob`, `read_text` or `last_modified`, or when the SQL holds a carriage
return, an `E'..'` string or dollar quoting. An entry is used only when its stored key and its answer's digest match
and the answer decodes; anything else asks DuckDB again. `--no-cache` asks DuckDB every time.
`-Doracle-cache=DIR` points a run at another cache directory.

Fixtures go in one directory per host, `${XDG_CACHE_HOME:-~/.cache}/zpq-check/work` (`--work`, `ZPQ_CHECK_WORK` or
`-Dcheck-work` override it), so byte-identical fixtures sit at the same path from every worktree and hit the cache.
A run holds an exclusive lock on `<work>/.lock` until it and its children exit; a second run on the directory waits.

## Case files

```json
{
  "fixtures": [{"name": "main", "copy": "COPY (...) TO '{path}' (FORMAT PARQUET)"},
               {"name": "u", "path": "ci/fixtures/parquet/x.parquet"},
               {"recipe": "group_stream", "files": ["group_stream"]},
               {"script": "tools/check/prepare_wire.py", "files": ["flba", "floats"]},
               {"name": "coded", "glob": "coded-*.parquet"},
               {"name": "copy", "zpq": ["query", "{fixture:main}", "-o", "{path}", "--codec", "zstd"]}],
  "schema": ["id", "amt"],
  "jobs": [1, 16],
  "axes": {"product": [{"jobs": 1, "force": {"ZPQ_DENSE": "0"}}]},
  "cases": [...]
}
```

A script's files are named `f<i>-<name>.parquet`, or with the extension its `ext` gives (`"ext": "csv"` for the CSV
corpus, `prepare_csv.py`).

A case names a fixture (`main` by default, or a file path as `input`) and a query: `sql` (with `{path}` and
`{fixture:NAME}`), `query` (`aggregate`, `filter`, `group_by`, `column_order`, `columns`, `select`, `codec`), or
`cli`, the zpq CLI's arguments (`{out}` and `{out.SUFFIX}` name the file it writes). Each point is one process, and
`force` reaches it as environment. `same_as` gives a second command whose outcome must be byte-identical. For `sql` and
`query`, `emit` says what zpq produces: `answer` (JSON, the default), `rows` (JSONL), or a Parquet file with
`answer_parquet`, `rows_parquet` or `copy`. `jobs`, `max_memory`, `trust_stats`, `scan_all`
and `force` (environment overrides) apply at every point.

`axes` is a list of points (`jobs`, `max_memory` with `""` for none, `force`), or the name of a file preset; with
none, the file's `jobs` are the points. Every point must produce identical bytes, or the same refusal and message.
Two engines answer queries for now. A case runs on the one a user gets. What only the earlier one understands, its
switches in `force`, the names of its fast paths (`took`, `avoided`, `took_alike`, `row_route`, `known_red`) and its
traces, makes two cases of one when the file loads: `ID` runs without any of it, and without the points that then repeat
another, and `ID:today` runs as written with `ZPQ_ENGINE=today`. Both keep the switches that both engines read: the
sizes of the processor's caches (`ZPQ_HW_L2_BYTES` and the like) and `ZPQ_SHARE_BLOCKS`. `--only` takes either name. A
case whose own `force` names the engine stays one; the files write `ID:today` out where the two engines are expected to
answer differently. `--force` for a whole run means the earlier engine if it sets anything that this one alone reads. All
of this goes when that engine does. `ZPQ_TILE_ROWS`, a power of two up to 16384, is the most rows the new engine works on
in one step; the stage `corpus-odd` sets 4. Only a zpq built with `-Dengine-switch` listens to it.

For CLI cases with `--summary=json`, a point may add `took: ["path"]` to assert the route at that point, independent
of the first point's oracle. A case's `took_alike: ["path"]` asserts that every point takes each path, or none
does, without naming the route: a route `-j` and the host may not move, where identical bytes alone would pass two routes
whose answers happen to agree. `row_route: "old"` forces the serial heap and requires such an assertion; `"gather"`
requires an assertion and checks the observed route.
`force: {"ZPQ_ROWS_RUN": "1"}` forces the worker-run route over a query with an ORDER BY (it refuses one without):
`row_run` and the mode its workers stored rows in, `row_run_heap`, `row_run_select` or `row_run_full` (`ZPQ_HW_L2_BYTES`
sets the cache that chooses between the first two), or `row_run_unsupported` for a shape it declines and
`row_run_fallback` when it declined while running. The run reads at least the chunks the serial heap reads, so a fault the
heap raises is one the run meets, and on any fault the run replays the heap, which answers or raises its own first error:
`cases/rows_reads.json` damages chunks the heap reads and the run's reads might miss, `cases/rows_types.json` runs every
key type in each storage mode against DuckDB. `ZPQ_ROWS_RUN=0` is the legacy default (what the default selects with the
run route off, whichever way the switch is set); `rows_switch.py`, a tier stage, runs the legacy route and the candidate
side by side over a budget sweep and the 32 MB full sort (legacy refused, the candidate answering at the identical budget
with its ledger within the limit, legacy at 512 MB for the bytes): a legacy answer is never a refusal, and an answer is
the legacy bytes. It also checks the executor's own choice of the run (`src/engine/row_auto.zig`), with no knob set: the
route each keep takes on both sides of every bound of its region (65,536 / 65,537, 99,999 / 100,000, the ten-times-the-keep
rows bound, one worker and two), that the gather the default selects is left as it is, divergences and the DECIMAL case
included, with undamaged twins that assert `row_gather`, that the first error over the region is the serial heap's, and
the refused heap's replacement at the identical budget (`row_run_recovered`). `--reference-binary` compares the default's
bytes with an older release's for the control selectors.

Then exactly one expectation, checked at the first point (a case with none, two, or an empty one is rejected
when the file loads, as is a file with no cases):

- `oracle`: `{"compare": MODE, "sql": ...}` plus the mode's fields (`where`, `mean`, `epoch`, `pred`, `py_agg`,
  `names`, `types`, `orders`, `row_count`, `duck_select`, `ranks`). The modes are in `verdict.zig`. NULL equals
  only NULL, not an empty string and not the text NULL. Integers, DECIMALs, dates, times, booleans and strings
  compare exactly. A DECIMAL average is `mean` (the exact mean, half away from zero, at the result's scale). `answer`
  compares one written Parquet file with the query in DuckDB: the same DuckDB types, including at zero rows and
  when two columns share a name. A column's name is compared only when the query gives it one, an alias or a bare
  column reference, read from DuckDB's parse tree. An unaliased expression is matched by position. An `accept`
  entry is one column whose query type is DOUBLE and whose written type is DECIMAL, or whose query type is HUGEINT
  or INTEGER and whose written type is BIGINT: that column is cast to the written type on the query side, in `sql` and in
  `whole`, and then compared exactly. A value the cast cannot hold fails the check. Any other pair is refused. Rows match with their repeats, and sort columns match in file
  order. Rows may trade places only inside a tie. A sort column that is not in the output fails, and an empty
  `order` fails. When `whole` is set, that text is the query with its outer LIMIT removed; each written row must
  occur there at least as often, and the row count and the sort columns come from `sql`. A `bound` applies only to
  a column DuckDB types as DOUBLE. Points at `-j1`, `-j16` and a tight memory limit are compared by this mode.
  `typed` compares the type strings in the case
  with the written file's type strings. `tied_rows`
  takes rows in any order where the query does not fix one and any tie at a `LIMIT` cut, but each printed row must
  occur in DuckDB's whole answer at least as often as it is printed, and the   `ranks` columns (the ORDER BY
  positions) must match row by row. An empty `ranks` list fails. A printed value that does not already have the
  column's type and scale fails, so a LIMIT check cannot round it. A `double_sums` bound is a DOUBLE column and
  does not apply to a rank column. Without `ranks`, an ORDER BY whose rows merely match as a multiset is not an
  order check. `written_sql` checks a written file against a query: names, types (an integer
  at another width compares exactly) and the multiset of rows. `written_hash` checks the same multiset for files too
  big to load: each written column cast to the query's type, both sides folded to counts and hash sums in DuckDB.
  A cast must lose nothing: every written value must cast back from the query's type to itself (DOUBLE 1.4 as
  BIGINT, 1.004 as DECIMAL(4,2) or a noon TIMESTAMP as DATE fails by its column).
- `refuse`: `{"error": KIND, "diag": SUBSTRING, "exit": N, "no_output": true, "binder_sql": SQL}`, the declared
  refusal of this exact query (a CLI refusal's kind is its JSON `code`, its `(Name)`, else `exit N`);
  with `binder_sql`, DuckDB must refuse that SQL with a Binder Error too (or with the error `duck_error` names, such
  as "Out of Range Error:" for an overflow). A file-level `refuse` map declares
  refusals by case id for cells a matrix generates.
- `same`: byte parity only, with the reason no independent oracle applies.
- `safe`: refusal kinds that are acceptable answers, still identical at every point.

`typed: {"compare": "product" | "parquet", "jobs": N}` also writes the typed answer and checks it against the JSON;
it may stand beside `oracle`.

Some modes judge a written file or an explanation instead: `written_as` (DuckDB reads it as `sql` reads the
inputs; `types` adds PyArrow's), `readers_agree`, `footer` and `plan` (readback.py's view or the `--explain` JSON
`holds` a declared subset: `{"$len": N}`, `{"$list": [...]}`, `{"$all": X}`), `page_index`, `bloom` (filters checked
from the spec's hashing alone), `summary` (`rg_pruned`: exactly that many row groups ruled out by statistics), and `golden`/`golden_rows` (`--bless` rewrites goldens; review the diff).
`stderr_has` and `max_scans` (plan events in a `--profile` trace) apply to any mode. So does `took`: the fast paths
the query must have taken, by their names in `src/core/path_registry.zig`, read from the `paths` of the
`--summary=json` line the CLI case prints (`--explain` names the paths a plan commits to before it reads a row group).
`avoided` is its converse: paths the query must not have taken, so a case that forces a route and gives it a shape it
declines asserts the decline, and a fallback is a result and not a missing mark. Both read the first point, so a case
that forces a route puts the forced point first and the default after it, and every point must print the same bytes.
A file-level `known_red` map names cases, by id, whose `took` path is not taken yet, each with the work item that owns
the fix: the answer must still be right and the path must still be missed, so an entry that turns green fails until it
is removed. The list only shrinks.

Matrices expand parametric cases: every combination of one entry per dimension instantiates `case` (`${VAR}`
interpolates; a list element exactly `${VAR}` splices a list).

Row and scalar modes compare exact values. Corpus modes read floating-point values at the stored width.
Ordered DOUBLE sums compare exactly. Grouped references sum each group's rows in input order
inside each contiguous block of row groups, then add the partials in block order. There are
at most 64 such blocks. Scalar references fold 64-row chunks within each row group, then
merge row groups in file order. A partially selected chunk adds its selected values in
row order. A full chunk adds four values per SIMD lane at offsets 0, 16, 32 and 48, then
reduces the 16 lanes at strides 8, 4, 2 and 1.

Only the `--unordered` AVG goldens in `cli_avg.json` allow worker completion order to vary.
Their `oracle.double_sums` declaration names the unique group key, the DOUBLE state sum column,
and an inclusive `max_ulps` of 32. Distance counts adjacent binary64 values, treating both zeros
as one value. The fixture's FLOAT inputs sum exactly in binary64; only `st_f64__sum` needs
the allowance. Each printed mean must still equal its own sum divided by its count exactly.

A case file can name shared SQL prologues in `setups` and select one with `oracle.setup`.
The variance cases ask DuckDB to export and merge states at the fixture's row-group boundary.
DECIMAL mean references divide scaled integer sums and round once at the result scale.

Empty, limited (`--only`, `--limit`) and failed runs never exit 0.

`zpq-check compare` judges other engines' answers with the same modes, for `bench/`: one JSON request per stdin
line, `{"fixture", "answer", "parquet", "spec"}` with `spec` a case's oracle expectation, and one
`{"ok", "reason"}` line back. It keeps file hashes for the oracle cache between requests, and `--threads N` gives
DuckDB N threads (part of every cache key). `text_numbers` in a spec reads a JSON string in a numeric column as
its number: DuckDB prints HUGEINT that way; zpq never may.

Set `ZPQ_TEST_PARQUET_DIR` to put Parquet test scratch on another disk while keeping builds and compiler caches in their usual locations.

## Past DuckDB's default expression depth

DuckDB's default `max_expression_depth` refuses a chain of 994 operators, so past it the oracle cannot answer with its
settings untouched. Two files cover the two sides of 1000.

- `cases/expr_depth.json` (commit tier, default DuckDB): the boundary DuckDB shows in each clause (WHERE, ON, HAVING,
  `IN (SELECT ...)`, select list, GROUP BY, ORDER BY, QUALIFY), found by asking DuckDB and written by
  `tools/check/deep.py --write-cases`; a chain at the boundary answers where zpq answers constants past 32 levels, and
  one past it is refused as `QueryTooDeep` where DuckDB refuses it with a Binder Error. It holds the flag lowered
  (`--max-expression-depth 100`, `500`: at the limit, and one past it naming its depth and the flag), and the rules the
  fold applies on chains of up to 900 terms: INTEGER, BIGINT and HUGEINT widths, overflow refusals, DECIMAL scale and
  digit limit, `DATE - DATE` and a CAST of a constant.
- `deep.py` (full tier, stage `deep`): chains of 2,000, 20,000 and 100,000 terms, each with its exact value computed by
  Python's integers and `decimal`, held against every engine that can answer it. zpq runs with `--max-expression-depth`
  (the CLI up to what an argument holds) or libzpq's `max_expression_depth` option (every size, 100,000 included); a
  column of the value and its neighbours makes `x < chain`, `x = chain` and `x > chain` count one row each only when the
  chain's value is the expected one. DuckDB 2.0 runs with its depth limit raised and its process stack raised by
  `ulimit -s` (2,000 and 20,000 terms), and judges the types and the refusals: the widths it gives, the overflow it
  refuses, the DECIMAL digit limit. PostgreSQL 16 judges the value at every size. If two engines disagree, the exact value
  decides, and the disagreement is printed as a finding. It also pins admission (a chain at the limit answers and one past
  it is refused naming the flag, for 1,000, 2,000 and 50,000) and the memory refusal (a chain whose tree exceeds a small
  `max_memory`).

PostgreSQL comes from `ZPQ_PG_BINDIR` (a PostgreSQL 16 `bin` directory), else the 16.2 binaries of the `pgserver` wheel,
fetched once to `~/.cache/zpq-check/pg-16.2` with no sudo. `deep.py` starts a server of its own (`initdb`, then `pg_ctl`
under a raised stack with `max_stack_depth=100MB`, TCP on a free port) in the tier's scratch directory and stops and
deletes it when it ends, however it ends. Where the host has no PostgreSQL (`--no-pg`, or an OS it does not run on) that leg
is reported absent, never as passed.

Each host runs the legs its limits allow, and `deep.py` prints its plan first (`--show-plan` prints it alone):

| host | zpq | DuckDB 2.0 | PostgreSQL 16 | sizes |
|---|---|---|---|---|
| Linux | CLI and libzpq | `ulimit -s` 256 MiB, up to 20,000 terms | `max_stack_depth` 100MB, every size | 2,000, 20,000, 100,000 |
| macOS (64 MiB hard stack limit) | CLI and libzpq | its stack raised to the 64 MiB the OS allows (a stack of 32 MiB holds 20,000 terms) | `max_stack_depth` 60 MB, which just holds 100,000 | the same |
| Windows | CLI only, against the exact value | absent (no `ulimit`; the CLI's stack is fixed in its executable) | absent | 2,000 and 4,000 (a command line holds 32,767 characters) |

The macOS row is the design's [I] figure, checked on Linux under `ulimit -Hs 65536`; a run on a Mac confirms it for arm64's
frames. A size or a check a host cannot reach (50,000-term admission and the flat runs need libzpq) is listed under
`cases_absent` in the receipt with the reason, and the Linux run has already held the same chains to both engines.

`stage depth-parity-N` (full tier, shard `cpu`) is the other half of `zpq-check`'s check on the limit: the commit cases of
part N run through the CLI as they are and with `--max-expression-depth 100000` (`zpq-check --answers-only --manifest`),
and the two manifests must be identical (`manifest-diff`). A case that declares a depth refusal (its `refuse.diag` names
the flag) is left out of both, since a raised limit removes it; the runner prints how many cases each manifest holds and how
many it left out, host-dependent ones (an explanation or a profile) and depth refusals separately. An engine's answer is cached under a key that holds the engine binary's hash, the
depth limit and stack it ran with, and the SQL (`--cache`, default `~/.cache/zpq-check/deep`); the full tier passes
`--no-cache`.

## Release gates in the case files

- **Neighbours (G3).** `cases/neighbours.json` holds, for each fast path a headline query takes, that query and its
  neighbours: a filter on another column, the same data in a sibling physical type, and another function of the same
  class. Each case asserts the path ran (`took`), not only the answer. The file's `bench` block is the bench's bound on
  the same cases (`bench/score.py` `bounds`): each neighbour within the stated factor of its headline. A new fast path
  for a headline query brings its neighbours here. Review rule: an admission test may name a function or a physical
  type only where the kernel behind it truly depends on that function or type; a group omits a neighbour only for that
  reason, stated in the commit that adds the group (the `eks` group has no sibling type: its kernel reads DOUBLE
  codes, and other payload types are slower as codes).
- **Type contracts (G2).** `contracts/<type>.json` holds, for each aggregate and function over that type, one case: it
  answers (`same`) or it refuses with a named error (`refuse`). A branch that changes a verdict edits that line, so two
  branches that change one verdict conflict in git, and a branch whose code disagrees with the contract it merges onto
  fails the contract. Values are checked by the type's own case files; the contract pins only the verdict. The fixtures
  (`prepare_contracts.py`) give each type a dictionary-coded and a PLAIN row group.
  A case anywhere else that asserts a verdict over a contracted type must agree with the contract's row, so a branch
  that changes a verdict another branch's cases rely on fails where the two meet (`verdicts.zig`). It asserts one when
  its SQL applies a function the contract has a row for to a bare column of that type, as its fixture's footer types
  it: an answering case asserts "answers" for each such call, and a case refusing with an error some row refuses with
  asserts that refusal for its only such call. A case whose call the scan cannot see cites its row (`"contract":
  "contract:int96:sum"`). `--contracts-only` checks every case this way and runs no query.

## Freed parser memory

The SQL parser builds a query in a C arena that goes when the parse ends, and the binder hands slices of it around. One
kept past the parse is a use after free that a glibc build may answer through: the bytes are often still there. The
tiers build their unit tests, the runner and the CLI of the `cpu-parity` stages with `-Dparser-guard=true`
(`vendor/liteparser/zpq/guard_alloc.c`), where that read faults. It sees the parser's memory alone, not a Zig arena's.
`zig build cli -Dparser-guard=true` makes such a CLI to reproduce one.

## Expression program parity

A bound query's expressions and conditions are also built into one flat program, beside the trees
(`src/core/expr/program.zig`). The check is compiled in with `-Dexpr-parity=true`, which the check tiers and the unit
tests set and a release build leaves off (a release binary has no `program_check` symbol and ignores the variable). With
`ZPQ_EXPR_PARITY=1` in the environment of a process built that way, each program is held to its trees at bind
(`program_check.zig`): the roots the query should have (listed from the bound query by a walk of its own)
against the roots the program has, in order, by kind, index and the tree each came from; then every tree node,
expression and predicate alike, against the node it was interned into: its tag, each operand (a node some visit of the
operand's tree produced), the attribute the binder chose, lane, DECIMAL spec, SQL integer type, nullability,
boolean-ness, FLOAT typing, height, and the columns it reads (as the ordered walk with its repeats, as the sets the
plan-time questions ask, and per column). A difference stops the query at bind with `ProgramMismatch` and the line names
the property and the node; every difference is also written to the parity log.

Every `cases` stage sets the switch for the runner and for each CLI the runner starts, and gives them one log
(`ZPQ_EXPR_PARITY_LOG`) that the runner begins with its own marker. Each process opens an account in the log as it
starts (`open`) and closes it as it ends (`close`, with the counts of what it answered), on every exit path the CLI has,
a refusal included. The run's verdict reads the log, not the cases' exit codes, so a CLI that reports the stop as a
declared refusal hides nothing. **The run fails**, whatever its cases reported, when the log cannot be read or lacks the
marker; when a process opened an account and never closed it; when the log holds the account of fewer processes than
the runner started (a log with nothing but the marker is right only for a run that started none); when a program
differed from its tree or had other roots than its query; when a bound query has no program (a shape the builder has no
node for); or when a plan-time question (`mentions`, `mark_set`, `exact_tree`, `float_safe`, `range`,
`collect_columns`, `append_columns`) was answered by the tree with no declared reason, whether counted at the end of its
process or noted as it happened (`fallback`, which stands alone: the process may not have lived to count). A declared
deferral is counted as one, by reason, and not as coverage; binds that ended with no program for a budget refusal or a
tree already tied to another program are reported. `tools/check/parity.zig` holds the verdict and its own cases
(`zpq-check --self-test` runs them).

`ZPQ_EXPR_PARITY_INJECT=property|root|operand` corrupts every program built, to show the gate red; `undeclared` makes a
process answer its declared deferrals as gaps, and `unclosed` has it leave its account open. With
`ZPQ_EXPR_PARITY_TRACE=1` a stack trace is printed at the first question each walker answers from the tree. With the
check engaged a bind with no query ledger builds its program under a ledger of its own, so every route is held to its
trees; without it, such a bind builds none and the tree answers. The check's own memory (visits, expected roots,
comparison maps) never comes from a query's ledger, so a checked bind refuses where an unchecked one does.

## Grouped-answer comparisons

Ordered GROUP BY gives the same bits at every `-j`: a group's rows are added block by block in input order, over blocks
cut from the work list alone (`plan.blockCount`, `plan.blockStart`).

**In the commit tier (`keyed-k0`, `keyed_k0.py`).** Generates its own inputs and runs the CLI at `-j` 1, 2, 16 and 64:
printed and typed answers (floating-point raw bits and validity, read back by PyArrow and DuckDB) equal across worker
counts, encodings and disabled families; the routes the summary reports; competing faults across files, row groups,
calls and subtrees; and budgets and the terminal refusal. Each comparator has a self-test that it rejects a missing
route, a one-bit change, and a later error. It asks the new engine first (`--engine spine`: no routes to compare or
disable, the rest alike), then the earlier one, which still groups for the original worker protocol and for row-group
ranges. The stage owns `wide-*` and `fault-*` in its workdir and deletes earlier
copies before generating.

## Author test loop

From the repository root, keep a narrow Debug test running while editing. Pass a substring of the test name.

```sh
just test-core-watch 'direct_hash_fold: the fold takes the generic hash route'
```

The recipe prepares the pinned fixtures and runs the core test target directly with Zig's watcher and incremental
compiler. In a checkout with fixtures ready, run the same target directly.

```sh
zig build test-core -Doptimize=Debug -Dtest-filter='direct_hash_fold: the fold takes the generic hash route' --watch -fincremental
```

Before every hand-back, run the complete ReleaseSafe core suite with the pinned fixtures.

```sh
just test-core-full
```

`zig build test-core -Dtest-parts=8` runs the same binary as eight processes side by side, each with its share of the
tests, and fails unless each test ran exactly once. It needs eight cores and about 1 GB a part.

For the CLI on Linux x86_64, `just cli-watch` builds `zig-out/bin/zpq` with Zig's Debug incremental compiler.
The recipe uses source-built BoringSSL because the incremental linker requires unique archive members.

## Tiers

The gates are build.zig steps; CI and the justfile call them.

| Tier | Command | Stages |
|---|---|---|
| edit | `zig build check -Dtier=edit [-Dtest-filter=X]` | core unit tests (ReleaseSafe) |
| commit | `zig build check -Dtier=commit` | fixtures, core unit tests, the runner's self-test and the nightly wrapper's (`tools/check/test_nightly_fuzz.py`), the bench's rules, `grammar` (the committed `parse.c` and `parse.h` are what `lp_parse.y` makes: `tools/grammar.sh check`), `release-checks` (the packaging checks release.yml and Verify run that need no build or network: `tools/generate_cli_docs.py --check`, which includes the manual's pin (the page's digest; the gzip digest depends on the zlib build and is checked only when packaging), `tools/package_release.py --check-docs`, which includes the CHANGELOG section a release publishes, and `tools/check/test_runner_paths.py`), `cross-macos` (the CLI, the runner and the core tests type-checked for the shipped Macs, nothing run: `zig build cross-macos`), `wasm-compile` (the serial and threaded browser reactors type-checked for wasm32-wasi, where `usize` is 32 bits: `zig build wasm-compile`), every commit-tier case file against the cached oracle, `keyed-k0` (grouped-answer comparisons, below), `mixed-files` (one table as a glob of files that disagree, `tools/check/mixed_files.py --short --seed 70`) |
| full | `zig build check -Dtier=full [-Dshard=NAME]` | fixtures, every unit-test binary in Debug, Lambda integration, the self-tests (and `release-checks`), every case uncached, the corpus, decode errors and hardware parity, the query fuzzer against DuckDB at a fixed seed, `mixed-files` at `--long` (every type pair, each grouping route forced, a new seed unless one is passed), ClickBench, path parity, OS contracts, `cross-macos`, `wasm-compile`, libzpq |
| fleet | `tools/check/fleet.sh [--full]` | each push's architecture check over the fleet; with `--full`, also the full tier's shards (tools/check/shards.json) |

### Landing, nightly and release checks

| When | Command on the configured build host | Required coverage |
|---|---|---|
| Landing | `tools/release/land.sh integ/0.7.0` | Commit tier, TPC check, mini matrix on all available hosts with at least one ARM and two x86 |
| Nightly | `tools/release/nightly.sh` from the user timer | Full tier on x86 and ARM, all non-ClickBench fleet cases, the four long fuzzers in parallel for three hours each |
| Release | `tools/release/land.sh --release REF && tools/release/nightly.sh --release REF` | Run from the release commit. Require every eligible host, both full tiers and all four long fuzzers even on a previously checked SHA. The performance matrix stays separate. |

**Landing.** Start from a clean checkout. The command pushes HEAD to a scratch branch, starts the repository runner on
demand, waits for a new Answers run at that branch and full SHA, then stops its runner. A skipped or absent run fails.
Only after that job and the independent fleet check pass does it fast-forward `integ/0.7.0`. A change to either remote tip
during checks stops the landing. Run `tools/release/land.sh --retry integ/0.7.0` to dispatch again at the retained
scratch SHA and finish the landing. The fleet runs outside the job, so CI needs no fleet SSH access. Busy or offline
hosts are named.

**Typed values.** `tools/check/typed_values.py` writes random Parquet files with a column of each type zpq reads except INT96, FLOAT16 and nested types: every integer width, DECIMALs of any precision and scale, and each TIME and TIMESTAMP unit. The layouts and writer choices vary too. It draws filters, groupings, sorts, arithmetic, casts, CASE, scalar functions and windows over them and compares the typed results with DuckDB's. The landing job runs `--short` (600 queries, about a minute) with the date as its seed. The nightly runs `--long` (2,000 queries, each also at eight threads with two execution routes forced). Joins and queries over several files are not drawn.

A refusal passes only if DuckDB refuses the query too or `ALLOWED` in the script names it with the document that says so. `KNOWN` holds filed faults with their task. Each must still differ from DuckDB, so the commit that fixes one also removes its entry and whatever the draw leaves out for it. To replay a failure, run the script again with the printed `--seed` and the same size. Its files, cases and `check.log` stay in the work directory.

**Numbered groups.** `tools/check/numbered_groups.py` writes random Parquet files with integer keys: few or many values, sorted, in runs or at random, NULL nowhere, here and there or throughout a row group. It groups by one to three of them with `count(*)` and SUMs, with and without a filter, at 1, 3 and 16 threads, and compares the rows and their order with DuckDB's. A point that `--explain` gives the plan `numbered_tiles` must then run it, and a draw where fewer than a quarter do fails as a broken check. The nightly runs `--long`. A failure prints its SQL; run the script again with the printed `--seed` to replay it.

**Nightly.** The controller fetches the current integration tip in a private checkout. The timer takes a normal build slot and respects timing locks. It starts only the required runners and stops them on exit. On an unchanged tip with both full tiers and the sweep green, it runs just the fuzzers. The full tiers use the pinned CLI and read-only ClickBench data. The sweep uses `fleet.sh --sweep`. Each long draw prints a fresh seed. The R fuzzer compares stage rewrites on and off. The mixed-files, typed-values and numbered-groups fuzzers run `--long`. A final draw has at most five minutes past the three hours, and none starts that would need longer.

A draw counts only if it left a report with the commit its zpq binary names, its own seed and at least one judged query. Without one, or if a suite finishes no draw, the job fails and names the suite and the reason. `zig-out/nightly/suites.txt` holds one line per suite with its draws, queries judged and commit. To try the job's command in a minute or two, set `NIGHTLY_SECONDS=1 NIGHTLY_QUERIES=100`: each suite then makes one small draw. Outside CI the expected commit is the checkout's HEAD.

In CI, open the x86 evidence artifact for the seeds and replay commands, plus one saved example per cause with its Parquet inputs and SQL in the draw's directory. The nightly log records skips.

The landing mini matrix runs the same 18 complete case files plus the direct fold’s widening cases and all-route DOUBLE check on every available host. The list in `fleet.sh` covers aggregates, numeric boundaries, joins, grouped and window queries, schema differences across files, and Parquet writes. A plain `tools/check/fleet.sh` or a release runs every non-ClickBench case file. Release coverage fails on any skipped host in the eligible inventory.

The fleet compares x86 hosts byte for byte. Between ARM and x86, FLOAT and DOUBLE NaNs compare equal regardless of sign or payload, and all other values, including signed zero, must keep their bits. Only the text cases `sql_casts:varchar:nan-sign`, `sql_scalar:math:asin` and `sql_scalar:math:acos` may also differ between ARM and x86 by the strings `-nan` and `nan`.

The host uses the release preflight config plus `~/.config/zpq/answers.conf` (override with `ZPQ_ANSWERS_CONFIG`). Set the shell variables `runner_dir`, `runner_cache`, `runner_volume` (the dedicated host cache mounted in the job), `build_slot`, `cpus` and `fleet_inventory` there. The `build_slot` executable takes a command and holds one of the configured host build locks for its lifetime. The inventory lists only eligible hosts. Register the runner once at repository scope with the Docker label `zpq-answers`. Keep capacity at one and restrict job containers to the build CPUs and 14 GiB without swap. Drop `DAC_OVERRIDE` and `DAC_READ_SEARCH` so read-only directory checks work as root. Supply Zig 0.17.1 and DuckDB 2.0.1 in the image under `/opt/zig` and `/opt/duckdb`, and mount a dedicated cache writable by the container user at `/root/.cache`. The runner directory has the same layout as a systemd preflight runner. Install uv on the host. The command keeps a private Python environment with the pinned requirements in the runner cache.

For nightly setup, configure `night_dir` (a controller directory with a dedicated `src` checkout and Git remote), `night_inventory`, `night_timing_locks` (a shell array), `night_arm`, `night_arm_dir`, `night_arm_build`, `night_arm_timing`, `tracker_url` and `tracker_actor` in the same file. Register repository labels `zpq-night-x86` and `zpq-night-arm` in the respective `runner` subdirectories. Give each a private `ci-cache`, the same pinned tools and container limits, and a read-only `/opt/clickbench` with working relative links. Mount the controller's `fleet-evidence` at `/opt/fleet` read-only on x86. Use `tools/release/nightly.sh --smoke REF` to verify both toolchains, fixture setup and artifact uploads without starting the full tiers.

TPC data, results and binaries default to paths under `zig-out`. Set `ZPQ_TPC_DATA`, `ZPQ_TPC_OUT` and `ZPQ_TPC_PYTHON` to override inputs, output and the current interpreter. CLI arguments take precedence. To generate the scale 0.1 inputs and repeat the check with the tier's own binaries, run the following from the repository root. Omit `--generate` to use prepared inputs. Set `--duckdb` to override the pinned CLI path.

```sh
zig build check-binaries -Dtier=commit
.venv/bin/python tools/check/tpc_answers.py --check --generate \
  --checker "$PWD/zig-out/bin/zpq-check" --zpq "$PWD/zig-out/bin/zpq" \
  --python "$PWD/.venv/bin/python" --data "$PWD/zig-out/tpc/data" --out "$PWD/zig-out/tpc"
```

### Tier details

The commit and full tiers strip their optimized native executables and shared library (`ReleaseSafe`/`ReleaseFast`,
including `cpu-parity` baseline artifacts) by default; full-tier Debug unit tests keep debug symbols. Run with
`-Dstrip=false` to reproduce a failure with symbolized stack traces. `ZPQ_EXPR_PARITY_TRACE=1` also keeps symbols in
tier builds so the trace can name source frames. Edit tier and standalone targets keep their existing symbol defaults.
Full-tier `fanout-self` and `zig build test-fanout -Doptimize=ReleaseSafe` still run the `ReleaseSafe` CLI against the `ReleaseSafe` Lambda; commit-tier `fanout-self` shares the `ReleaseFast` CLI. `tools/check/run_tier.sh` (used by `just check`, `just full`, `just test-core`, and `just corpus`) and `zpq-check` normalize `umask` to `022` on POSIX before launching builds or checks so direct `zig build check` and CI runs use a standard user umask; `run_tier.sh` also reads Linux cgroup v2 `memory.max` (or cgroup v1 `memory.limit_in_bytes` along the process's memory cgroup hierarchy) when scoped below `MemTotal`, and automatically passes `--maxrss <limit - 3 GiB>` (for example, `--maxrss 16106127360` under `MemoryMax=18G`) to prevent concurrent-compile OOMs.

The commit cases stage runs four workers on Linux and macOS. Use `-Dcase-jobs=N` to change the count or
`-Dcase-jobs=1` to run serially. The scheduler uses the measured per-file weights in `case-times.tsv` and
assigns whole files. An unmeasured file gets the heaviest recorded weight, as in the full tier. The coordinator
holds the work-directory lock, so fixture paths keep the same file stems and oracle keys. Every worker checks
the full set of IDs and type contracts. Case diagnostics are replayed in input order, and the stage emits the
usual single summary and receipt.

For a canonical corruption/hardware recheck, `zig build check -Dtier=full -Dshard=canonical` runs fixtures and
the canonical stage alone. This is a shard pass, not a full-tier pass.

Each stage runs through `zpq-check stage` under its timeout (a hang fails the stage, its process group killed) and
leaves `zig-out/receipts/NAME.log` and `NAME.json`: the SHA and whether the tree was clean, the host, compiler and
oracle, the case files' tree hash, the fixtures, and the counts its runner printed. `zpq-check verdict` passes a tier
only when every stage has a receipt for HEAD from a clean tree, its log still hashes as recorded, it ran something,
failed nothing and skipped nothing it may not. A stage that tests only the earlier engine prints
`ONLY THE EARLIER ENGINE: ` and what it tests; its line and the verdict say so beside the pass (`path-parity`). A unit
test that cannot run on a platform says so with
`if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "epoll")` (`src/test_skip.zig`): it is taken
only where the target lacks the need, and the runner's log line carries it. The receipt keeps each skip's need and
the host's OS, and the verdict excuses a skip only where that host does not meet the need (a Linux host never excuses
a Linux need). Any other skip, a fixture missing for one, fails: `tools/check/fixtures.sh` puts apache/parquet-testing at `tools/check/corpus.pin` and generates
the unit tests' large fixtures (`tools/zpq-gen bench`, `nested`) before anything runs. CPU-feature skips are declared
in `receipt.zig` (`hardware_skips`). Contracts skip only by a named need (`--privileged`).

Every test root imports the `tests.gen.zig` build.zig writes beside it, listing the files under it that declare tests,
so no test file goes unrooted.

The architecture check is pipelined over the hosts an inventory names (`ZPQ_FLEET`, default
`~/.config/zpq/fleet.json`; `fleet.example.json` shows every key: hosts, each target's builders, the o11y feed and
the timing locks). Every target builds at once on its first two idle builders (by the fleet o11y
feed, and only as many builds as a builder's free memory holds), each from a warm cache under `~/.cache/zpq-fleet`
with the pinned Zig at the same path everywhere (`fleet-build.sh`). The first bundle done is used; the two builds'
symbol-stripped hashes are recorded (identical code and data, the reproducibility check), and a host still building
a target another builder delivered stops to run its check. This host runs the x86_64 baseline bundle's answers, the
reference, and makes the fixtures; then each host (`fleet-host.sh`) runs every case file answers-only in parallel
(slowest first, as many at once as its memory cap allows), and `zpq-check manifest-diff` requires its answers to equal
the reference's, case for case. Placement: a host marked `manual` runs only with `--host` or `--release`; a host in a
timing window (its `zpq-HOST-*` units, a bench or timing unit, a held inventory timing lock or
`~/.cache/zpq-bench.lock`, a running full gate) or offline is skipped and reported as skipped, never as failed.
`zig-out/receipts/fleet.json` keeps the placement, phase times and hashes.

The release tier is the GitHub native matrix: each runner builds the CLI as it ships and runs `cases/release.json`
through it, and on Linux the shipped Lambda through the fake runtime (`zig build integration-bin -Dintegration-runtime=DIR`).

## Query fuzzer (`fuzz_r.py`)

`fuzz_r.py` generates queries over several stages (windows over derived tables and `QUALIFY`, tagged `UNION ALL`
prefixes, `NTILE` counts, `COUNT(DISTINCT)` folds, odd literals) and runs each in six cells: ndjson, Arrow and Parquet
at `-j 1` and `-j 16`. Arrow and Parquet answers are compared as a logical table plus schema, never as bytes; NDJSON
compares typed values (`1` and `1.0` differ). With `--oracle duckdb --engine spine` the new engine's answers are held to
DuckDB's, and the written queries of `stage_rewrites.py` come first. (That script checks the earlier engine's rewrites, which no
query reaches any more, so no gate runs it.) The full tier's `r-fuzz` stage runs that at a fixed
seed, 20,000 queries (about 2 minutes), the nightly at a new seed each time, and the release gate 500,000. Without the
two options it compares the earlier engine with itself, `ZPQ_STAGE_REWRITE=1` against `=0`, which isolates what the
rewrites change and can't see a bug both paths share.

```
python3 tools/check/fuzz_r.py --oracle duckdb --engine spine --zpq zig-out/bin/zpq --out DIR [--queries N] [--seed S] [--rule r1|r1q|r2|r3|r4|r5|r6|r7|special|crash]
```

It needs PyArrow and DuckDB (the Python modules). It builds its 14 fixtures with `fuzz_r_fixtures.py` (deterministic)
into `DIR/fixtures` when they are missing, and writes `all.jsonl`, `findings.jsonl` and `summary.json`. Each child runs
under `--timeout` (60 s). 25,000 queries take about 100 s on a 20-thread host. The exit status is 1 when anything
outside the accepted classes differs.

Differences carry a class: P0 `*_row_diff` and `*_order_diff`, P1 `*_schema*`, `*_nullability*` and
`ndjson_type_diff`, P2 `regression_on_fail`, `refusal_drift_on_ok` and `exit_class_diff`. Three narrow classes are
accepted and counted apart: `refusal_to_answer` (the baseline refuses and the rewrite's answer equals DuckDB's),
`count_nullability` and `literal_format` (NDJSON that differs only in text). A cell that merely resembles one of them
stays a finding.
