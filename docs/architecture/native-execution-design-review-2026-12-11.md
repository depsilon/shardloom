<!-- SPDX-License-Identifier: Apache-2.0 -->

# ShardLoom from declaration to durable result

December 11, 2026 · Source review at `ae3fe3508`. December 12 follow-up on
[PR #1732](https://github.com/depsilon/shardloom/pull/1732), merged at `f4af43f0c`,
and [PR #1733](https://github.com/depsilon/shardloom/pull/1733), merged at `c4a3ad108`.
[PR #1734](https://github.com/depsilon/shardloom/pull/1734) merged at
`6e2a1eae7`. The December 13 [public request review](native-request-optimization-coverage-2026-12-12.md)
follows those operators into source demand, match consumption and delivery.
It distinguishes applied work from declarations, opportunities declined
under the execution contract and features that remain advisory.
The [phase plan](phased-execution-plan.md#current-execution) owns item 20 status
and sequencing. This document supplies the design, evidence and acceptance tests.

**One execution path, with thin wrappers at the edges.** A change to how
ShardLoom filters, joins, groups, orders or writes results should take effect
for every equivalent request. The engine already knows how to skip work with
Vortex. The review found several layers independently deciding what a query
meant, what to read and how to execute it. In the same mixed join, one caller
requested an entire unused column. Two native reductions of the same integers
could disagree. Fixing these differences at their shared owners makes the
existing capabilities useful to every caller.

Consider a developer who reads orders from Parquet, joins a Vortex customer
dimension and calculates a moving total. Switching from a notebook to a CLI
job should preserve the values, names, NULL rules, memory policy and physical
work. Adding an unused invoice document should leave its pages unread where
the adapter can prove that safe. Changing the final action from retaining
results to writing files should change what gets materialized and committed.
The developer should never have to choose an execution route to get these
properties.

```text
DataFrame    SQL    typed relation    embedded workflow    CLI
   └──────────┴────────────┴─────────────────┴──────────────┘
                           │ syntax and bindings
                           ▼
        One typed relation and requested action
                           │
    One planner derives demand and admits resources
                           │
        ┌──────────────────┴──────────────────┐
        │  Vortex and compatibility readers   │  input adapters
        └──────────────────┬──────────────────┘
                           ▼
        One native operator pipeline and budget
                           │
            One result owner and completion
                           │
   ┌────────────┬──────────┴───────────┬──────────────────┐
retain       batches             Vortex writer       translations
```

## Recommended order

1. **Make the same request mean the same thing everywhere.** Extend the
   [regression cases and deletion plan](#where-to-remove-parallel-decisions).
   Give the bound action sole authority over inspection and execution. Remove
   redundant renderers, binding decisions and whole-query shortcuts as each
   family passes the same tests.
2. **Make the engine carry less data.** Follow a single report from the
   requested fields back to the source. Preserve exact row positions, validity,
   dictionaries and order as far as possible. Measure where those facts first
   disappear and change the operator that dropped them.
3. **Use the same result everywhere.** Keep native batches under one budget
   across retention, streaming, reuse and writing. Prove the last consumer
   releases its ownership on success, failure and cancellation.
4. **Then tune the remaining work.** Change layouts and worker scheduling only
   where the [acceptance tests](#acceptance-and-retirement) show a cost the
   change can remove. Include dense scans where skipping buys little and
   short queries where repeated setup can dominate. Use Polars as an
   independent check of the completed design.

## What the review established

| Reproduction | Finding at the reviewed base | Correction and remaining limit |
| --- | --- | --- |
| Register an in-memory relation, bind a parameter and collect through Python SQL. Ask for the same frame's explanation. | Collection works. The old explanation passes only `sql(statement)` to a generic unsupported command. A bounded route request can lose live bindings. | Native `LazyFrame.explain()` now inspects the real declaration without touching sources, producers or prepared caches. `route()` checks the bound action. Resource admission and physical planning are pending until execution. |
| Submit a bound frame for collection, streaming and file output with the CLI serializer disabled. | Native actions attempted to render the entire frame as portable SQL first, even for a live bound query. | Actions now pass the frame directly to the native backend. The regression also exercises count, run, fanout and independent readback. The binder still uses SQL to express some operations. |
| Ask for the schema and collected columns of `SELECT SUM(value) FROM 'values.vortex'`. | Schema predicted `sum_value`. The action returned `sum_value_0`. A small standalone statement could also consume a producer before failing its declaration budget. | Python SQL and composed relations now admit the bound declaration before intake. Schema, collection and subsequent selection agree. Explicit aliases survive. |
| Join an eight-row, four-column Parquet fact to a filtered Vortex dimension. Select only ID and amount before a moving window. | Both surfaces produced the correct matches. SQL requested three fact columns. DataFrame requested four. A corrupt unused private page could fail a mixed join. | The private reader may exclude unused payload while the prepared side keeps its checks. Both forms now request three columns, select three keys out of eight, decode three payload rows and skip one entire payload group on this fixture. |
| Sum `2^53 + 1` and `−2^53`. Compare a group with a moving frame over those values. | The group returned 1. The frame lost the low bit and returned 0. The average was also wrong. | The shared reversible frame total now accepts integer coefficients directly. Round once for the published floating result. Includes DISTINCT, removal, unsigned limits, NULLs and ordered spill. |
| Read CSV through all five interfaces, fan out and explicitly prepare. | The common path already works for this example. Real Vortex and JSONL payloads reopen and the fanout records a single execution. | Keep this as a control. A [second mixed fixture](../../python/tests/test_native_shared_provider_binding.py) now verifies both join orientations, projected column counts and integer window values through all five interfaces. The [daily report and denial cases](#december-12-shared-execution-checks) extend these checks to operator selection and first errors. |

The [mixed workflow tests](../../python/tests/test_native_analytical_workflows_binding.py),
[private and protected payload tests](../../shardloom-vortex/src/local_primitive_relational_source_demand_join_lifecycle_tests.rs),
[window tests](../../shardloom-vortex/src/local_primitive_relational_window_shared_tests.rs)
and [five-interface example](../../examples/source-interfaces/run.py) are
executable specifications. The physical counts describe one controlled input.
They establish work avoided there. Speed and broad equivalence remain open.

## One execution path

Only the edges may vary. A surface translates a request, an input adapter
describes and supplies data and a sink translates the result. One ShardLoom
runtime owns the bound relation, source demand, validation, resource admission,
operator selection, execution, completion and evidence. Multiple CPU workers
share this path. Encoding-specific kernels are implementations of its operators.

| Boundary | What may vary | What is decided once |
| --- | --- | --- |
| Python DataFrame, Python SQL, typed native, embedded workflow, CLI SQL | Syntax, names, handles, process transport and result presentation | Resolve references, types, nullability, parameters, effects, output order and action requirements into the same native relation. |
| Input | File and table metadata, parsing, version checks, projection, selected reads, decoder and buffer ownership | Bind source generation and the exact rows, columns and validation obligations each consumer requires. |
| Execution | The physical implementation of an operator may use statistics, encoded values, selections, CPU kernels or admitted native spill. | One planner chooses implementations from the same typed semantics, source facts, resources and sink demand. One execution context owns work and lifetimes. |
| Output | Retain, iterate, encode to Vortex, translate, commit or deliver across a process boundary | One result producer and completion contract. Share ownership or explicitly charge replay. Account for translation loss per sink. |

With equivalent inputs, policy, resources and sink, changing only the frontend
must leave the normalized operators, demand, admission and result identical.
Changing a format may change usable statistics, late reads or kernel selection.
Those choices belong to the same operator. A format name, SQL spelling,
frontend label, workload ID or query size must never choose another evaluator.

**Work flows in two directions.** The sink declares order, fidelity, fields,
finality and whether a consumer can stop early. Propagate these requirements
back through each operator. Include every hidden dependency and required
validation. The source then supplies the smallest proven representation and
its ownership. Forward that representation and its selection until a named
operation requires values. Record what actually happened at completion.

Use [RFC 0031](../rfcs/0031-universal-native-io-envelope.md) for representation
and [RFC 0044](../rfcs/0044-resident-runtime-resource-ownership.md) for
ownership. The existing bound plan, session, selection, source and result
types are the starting point. A new router, intermediate data format or
engine-wide rewrite would duplicate the very decisions this work removes.

## Mixed join validation contract

The [existing join rule](native-shared-performance-2026-10-29.md) requires both
children to permit private source demand before it removes payload from both.
A mixed Parquet and Vortex join demonstrated a narrower case. An unused wide
column was excluded by SQL and requested by the equivalent DataFrame. The
source reader owns demand on its own side. A prepared file on the other side
retains all its selected and build-side validation obligations.

The original correction removed the private child's unused output slots
opposite a single prepared Vortex file. The [December 13 checks](native-request-optimization-coverage-2026-12-12.md#a-query-that-used-to-miss-the-optimization)
also allow a single held Vortex probe to drop unused fields with an
applicable source proof when the build accepts private demand. Follow
the same projection, filter and limit stages as for two prepared files.
Stop at another join or an unsupported operation and keep each computed
expression at its original stage. Keep the
complete streamed build validation and all unproved selected-value checks.
Reuse the binder's key, condition, computed-expression and row-carrier rules.
No pushdown through caller-owned inputs, effect boundaries or unknown ownership.
Rebind the physical projection through the existing demand union. Excluded
private pages can remain unread. Demanded corruption and invalid hidden Vortex
payloads must still fail. Exercise both orientations and control for outer rows,
duplicates, NULLs, repeated narrowing and masked fields. This is a source-scope
and interface-equivalence correction. Engine-time benefit remains unmeasured.

The join's declared output list also matters before native binding. Both
ordinary and as-of joins use [one demand rule](../../shardloom-cli/src/sql_native_relational_pruning.rs).
SQL first enumerates candidates for name resolution. A typed join already
specifies which columns it selects. Preserve that list through a later
projection, including a compacted chain of stages. Resolve its references
before pivot discovery or freezing a retained definition. The native binder
then checks source names, aliases and selected values. The declaration adds
no physical operator and consumes no additional recursive level.

On `91c94110f` a test selected a Vortex field containing infinity, then hid
that field after the join. For a matching row the typed request returned a
total while the other four interfaces rejected the invalid value. This
affected both join kinds. The [regression cases](../../python/tests/test_native_shared_provider_binding.py)
require the same first diagnostic on all five interfaces. With two prepared
files an unmatched row stays outside selected-row validation. With a private
Parquet probe the entire prepared build must validate before probing. A
field excluded from the original selection is outside both checks.

An independent Python check covered 96 join cases on 8,227 source rows,
varying layout, key multiplicity, NULLs, missing matches and the requested
fields. Across the five interfaces we compared results, bound plans, physical
operators and five source demand counters. A separate check covered 24
validation cases. Repeating those cases with 7, 8, 9 and 24 typed projections
gave the same values or first error on either side of stage compaction.

## Where to remove parallel decisions

Read these rows in dependency order with the [item 20 checklist](phased-execution-plan.md#current-execution).
Change a whole family of callers together. Retire its old planner or executor
in the same change that proves parity. Distinct semantics belong in explicit
operators on the common path. Preserve compatible public spellings at the edges.

| Current decision point | Owner to keep | Change and proof required for deletion |
| --- | --- | --- |
| [LazyFrame actions](../../python/src/shardloom/query.py) used to send a complete SQL string and CLI bindings alongside the live frame. [NativeBackend](../../python/src/shardloom/_native_backend.py) discarded them. | The live frame and its bound dependencies in process. Serialize at the process boundary. | **Removed here for action submission.** Collect, count, stream, run, write and fanout use the frame. Check source conflicts in the binder. Keep the test that rejects CLI serialization of a bound parameterized query. The binder can still render SQL internally. |
| [Python session](../../shardloom-python/src/session.rs) and [plan](../../shardloom-python/src/plan.rs) formerly reselected text preparation at depth 12 and 256 KiB. | [NativeRelationDeclaration](../../shardloom-cli/src/native_runtime_plan.rs) and [native preparation](../../shardloom-cli/src/public_relational_native_declaration.rs) | **Removed for Python relations.** Admit the declaration before any producer. Bind aggregate names to their output positions using retained file metadata. The alias pass no longer builds a second SQL statement, reader or relation. |
| [Route and run](../../shardloom-cli/src/public_workflow_route.rs), [embedded workflows](../../shardloom-cli/src/native_runtime_workflow.rs) and [connected actions](../../python/src/shardloom/_native_backend.py) formerly made independent choices. | Bound relation and action, one source resolver and one native operator pipeline | **Consolidated for connected actions and command preparation.** Python passes the live relation and action. Command transports use the parser's explicit-option decision and share registration of portable memory, file and table bindings. A complete file statement keeps its selected preparation through collect and write. An explicit primitive with advisory SQL keeps its declared operation and quota. |
| [DataFrame stages](../../python/src/shardloom/_relational_sql.py) and [connected binding](../../python/src/shardloom/_connected.py) previously selected a complete SQL statement for short chains. | Native relation composition and typed expressions | **Removed the chain-length decision and typed stage rendering.** Contiguous typed projection, filter, simple sort and limit operations use native constructors. A group, measures and optional HAVING share one SQL stage when they use SQL syntax. The process boundary keeps its portable spelling. |
| [SQL classification](../../shardloom-cli/src/sql_native_relational.rs) and [native declarations](../../shardloom-cli/src/sql_native_relation_declaration.rs) previously chose grammar by the presence of names. | One syntax choice before source admission, then the existing typed native plan | **Unified for discovery, inspection and preparation.** Named windows, CTEs and set operations use the same syntax decision as file queries. The [dependency graph](../../shardloom-cli/src/sql_canonical_dependencies.rs) tracks actual lexical references. A referenced input that captures an outer row requires the deferred parameter operator. An unused registration cannot change this decision. Authoritative denials are terminal. |
| [File provider](../../shardloom-vortex/src/local_primitive_relational_provider.rs) and [relational execution](../../shardloom-vortex/src/local_primitive_prepared_relational.rs) can express the same operation. | One operator contract with Vortex implementations | **Removed the second whole-query decision.** The compiler selects file operators within the bound tree after checking types, NULLs, precision, grant and validation. The observation tests distinguish the selected operator from its logical declaration. Failure ends the action. |
| [Primitive producer](../../shardloom-vortex/src/local_primitive_output_fanout_producer.rs) and [relational fanout](../../shardloom-vortex/src/local_primitive_relational_writer_fanout.rs) already share replay infrastructure. | One producer, credited replay and staged publication | **Removed per-sink producer selection.** One prepared relation supplies the bounded collector, streaming writer or credited multi-output replay. Destination validation, ordered commits, partial publication evidence and format-specific conversion remain at delivery. The production row exporter has no separate query loop. |

**Regression cases now covered.** The [native action tests](../../python/tests/test_native_analytical_workflows_binding.py)
exercise both former failures with real bindings and files.

1. Register `orders` in memory with `(id, n)` of `(1, 7)` and `(3, 10)`.
   Join a Parquet file with `(id, name)` of `(1, A)`, `(2, B)`, `(3, C)`.
   With `WHERE o.n > :low ORDER BY id LIMIT 2` and `low=8`, route and
   explain see both sources, and collection returns `(3, C)`. Invalid policies,
   unbounded collection and a missing write destination fail before intake.
2. On an integer Vortex file, the published `sum_value_0` survives selection
   on a SQL result, DataFrame aggregation, identity projections and an unused
   catalog entry. Grouped measures retain their output position. Derived
   expressions keep the derived relation's names. The SQL binder applies
   names before resolving downstream references. No stage count selects an
   alternative evaluator.
3. An embedded command declaring a portable `memory://rows` range used to
   attempt a file scan. The CLI and embedded command now share
   [workflow preparation](../../shardloom-cli/src/public_relational_sources.rs).
   The [range check](../../shardloom-cli/src/native_runtime_tests.rs) filters
   and orders the same range twice. Each result is `6, 4`.
4. A mixed join with Vortex first used to inherit a file-only policy from its
   left input. [The daily report](../../python/tests/test_native_shared_provider_binding.py)
   now groups active customers by region and day, computes a two-day moving
   total and ranks with explicit tie keys. All five interfaces agree on the
   ordered top three, including a NULL daily sum. Each requests three of
   four Parquet fields without writing a prepared compatibility file. The
   test retains a result and a batch across close, rejects a conflicting
   destination, then replays one execution to Vortex and Arrow IPC. Both
   outputs reopen without the original files and a fresh query consumes
   the Vortex result with a different worker count.

### How typed stages and results share ownership

1. **Preserve a typed expression at construction.** The
   [builder](../../python/src/shardloom/query.py) keeps the portable spelling
   and an immutable [typed declaration](../../python/src/shardloom/_deferred_expression.py).
   Binding walks the declaration iteratively and calls native constructors.
   It evaluates no rows in Python. An alias survives, a mutable binary literal
   becomes a snapshot and replacing a public operation cannot reuse stale
   private metadata. Raw SQL, wildcards, qualified references and computed
   fields whose names depend on SQL binding keep their original grammar.
2. **Compose on the retained parent.** The [connected binder](../../python/src/shardloom/_connected.py)
   builds contiguous typed projections, predicates, simple ordering,
   ranges and named reductions over the same relation. The [bound plan](../../shardloom-python/src/plan.rs)
   keeps dependencies, parameters, session and spill permission. It checks
   resource admission before pulling a one-shot producer. [Composition tests](../../python/tests/test_connected_programming.py)
   change a catalog registration after binding, deny a small grant and
   exercise raw and typed expressions in one chain. SQL-only stages enter
   the native binder with the retained parent as an input. The process
   boundary can still render a complete statement. The [declaration checks](../../python/tests/test_dataframe_offset.py)
   cover ordering and `HAVING` with an offset, both before configuring a
   transport and with SQL rendering disabled for a live native parent.

   A join publishes qualified fields. With `f.id`, `f.amount`, `d.id` and
   `d.label`, a typed projection can ask for `amount` but must qualify `id`.
   The [bound parent](../../shardloom-cli/src/native_runtime_plan.rs)
   now supplies its visible names to the [same resolver as SQL](../../shardloom-cli/src/sql_native_relational.rs)
   before pruning. A sort on `label` therefore keeps `d.label` even if
   only `amount` is returned. A rename ends the previous scope. The
   [typed tests](../../python/tests/test_native_expression_binding.py)
   exercise both short and compacted branches of a union and a join over a
   pivot. The pivot's live result can supply names to a direct consumer
   without making that result reusable.

   [DataFrame reductions](../../python/src/shardloom/_reductions.py)
   carry plain group keys, named measures, paired inputs, Boolean filter
   fields, local ordering, quantiles and decimal controls to the native
   aggregate declaration. An expression with implicit output names,
   computed operands, repeated measures, a grouping clause or `HAVING`
   keeps its SQL scope together. Both forms [bind field names](../../shardloom-cli/src/sql_native_relational_typed.rs)
   before pruning using the same measure inputs. Only a name introduced
   by qualification can have a short form. For example, `qty` can still
   refer to a joined field after deduplication or reuse. A typed join
   can qualify its declared source `qty` as `f.qty`. Renaming another
   field to that label, or an explicit SQL `AS "f.qty"`, publishes only
   the literal name. The [binding tests](../../python/tests/test_native_dataframe_aggregate_binding.py)
   check both directions, including ambiguous join keys, recursive inputs
   and refusal before opening a stream.
3. **Prepare once and deliver the same result.** A [primitive declaration](../../shardloom-vortex/src/local_primitive_relational_request_plan.rs)
   lowers to native operators. The [command adapter](../../shardloom-cli/src/public_resident_primitive.rs)
   selects count delivery, bounded rows or a JSON Lines result. The
   [writer adapter](../../shardloom-vortex/src/local_primitive_output_fanout_producer.rs)
   uses the same preparation and staged result infrastructure. No count
   is turned into a new in-memory query to write it. The [delivery tests](../../shardloom-vortex/src/local_primitive_fanout_family_tests.rs)
   exercise repeated use of a preparation, a slow consumer, destination
   conflicts, caller cancellation, quota refund, replaced inputs, a fresh
   retry and independent reopen. Fanout runs the producer once per action.
   Reading a second time from a reusable preparation is a new action.
4. **Make policy follow the bound operator.** A spill grant can change
   ordering and grouping state. A metadata count retains its footer reader,
   including inside a join or a deferred declaration. A positive limit with
   zero offset preserves the single count row. A nonzero offset can suppress
   it. [Public cases](../../shardloom-cli/tests/public_workflow_route.rs)
   distinguish these reads from a scan and check the alias, the actual
   grant and an empty spill directory. For an ordering with a non-key text
   column, validation of losing rows can require the [full-row strategy](../reference/native-query-spill.md#composed-relational-ordering).
   It retains the original quota and cancellation owner.

The [December 12 structural review](native-execution-structural-research-2026-12-12.md)
connects these requirements to recent work on file readers, operator state,
storage and scheduling. It also describes a dictionary selection defect in
the pinned Vortex reader. The correction and its tests live at the provider
boundary. The review also records operator-level checks for seven changes
inside the same binder, scan, join and aggregate owners.

### What the Python plan retains before an action

[SQL and DataFrame declarations](../../python/src/shardloom/_connected.py)
hand the same native plan its sources. An ordinary scalar literal needs
no schema constructor. A typed filter, projection, sort, limit or reduction loads
the SQL renderer only if a stage actually needs SQL syntax. Explicit
types and SQL fragments still use their existing binders.

At composition the [input owner](../../shardloom-python/src/plan_inputs.rs)
checks duplicate references, keeps each distinct leaf once and orders
producers by reference. Unary stages borrow the same set. Combining two
sets retains references to their leaf owners. Releasing a parent plan
therefore releases its preparation without invalidating its children.
A shared producer must have the same callable, fields and streaming
setting. Memory inputs must refer to the same snapshot, even if their
values happen to match.

[Inspection and execution](../../shardloom-python/src/plan.rs) borrow
those declarations directly. The old implementation built temporary maps
from the parent graph at each step. A prepared operation, a live reader
and completed rows have separate lifetimes. Each action still checks
cancellation and its grant, admits producer state and opens fresh readers
as required. A new memory grant can require a new preparation. Schema
inspection cannot pull data from a producer.

Source names stay exact through [SQL and typed binding](../../shardloom-cli/src/sql_relation_sources.rs)
and [source resolution](../../shardloom-cli/src/public_relational_sources.rs).
For example, a caller can register different rows under `memory://a` and
`memory://a/`. File path comparison used to collapse them, causing a union
to read the first input twice. File providers still check physical identity
when opening an actual file. An ordinary unquoted SQL identifier still
resolves against the declared names in its scope.

Before opening a producer, the action checks explicit inputs against the
bound leaves. An unused catalog entry is inert. An extra explicit input or
a name claimed by an inline SQL expression fails admission. The [batch reader](../../shardloom-python/src/batch_input.rs)
then reserves all reader slots and checks every schema under the action’s
grant. This keeps a malformed second declaration from consuming a one-shot
first input. A producer can still fail when it supplies actual data. Schema
inspection holds the same schema credits without invoking a producer.

The [ownership tests](../../python/tests/test_native_input_ownership_binding.py)
combine the same input through two branches, drop the parents, inspect
the schema and collect twice. Conflicting formats, schemas, snapshots,
ranges and producers fail before intake. The [file checks](../../python/tests/test_native_analytical_workflows_binding.py)
exercise typed and SQL stages against actual Parquet data. These checks
establish which work occurs. They do not measure latency.

### One collection, one prepared action

A directory or manifest is one declared input. The [source resolver](../../shardloom-cli/src/public_relational_sources.rs)
holds its admitted listing for that action. An explicit primitive that already
bound the input lends the same listing to preparation. SQL and typed source
declarations [check the ordered public names](../../shardloom-cli/src/sql_native_relational.rs)
before pruning or building the balanced union of file scans. A directory
with `a,b` and `b,a` used to produce values for one projection while SQL
rejected it. All five interfaces now reject that collection before reading
values. Two independent relations in an explicit SQL union may still have
different output names.

The [binder](../../shardloom-cli/src/native_vortex_input_binding.rs) must
preserve each member's identity before sorting. A Unix name containing the
byte `0xff` and a different name with a literal replacement character can
produce identical text under lossy conversion. A directory count could
then silently lose a file. Reject a member that cannot be represented by
the UTF-8 dataset URI before opening it. The [binding tests](../../shardloom-cli/src/native_vortex_input_binding_tests.rs)
exercise both raw names on Unix and the directory itself on Linux.
Manifest entries retain their declared order and reject duplicates.

The limit on logical declarations applies to logical inputs. It formerly
rejected a single directory at its 129th member. The [public cases](../../shardloom-cli/tests/support/public_native_collections.rs)
now verify the exact count of 645 from 129 five-row files with zero arrays
read. Physical membership still needs metadata credit. The CLI worker and
native Python plan release a collection binding at the end of the call.
After adding a part, the same declarations write the current count of five
instead of the old count of two. A separate read verifies both persisted
results. Independently bound files retain their generation checks.

The [footer provider](../../shardloom-vortex/src/local_primitive_relational_provider_partitions.rs)
admits a simple aggregate only when every occurrence supplies the required
exact facts, the bound types agree and replacing the set operation preserves
its validation. Direct `COUNT(*)` needs only cardinality. A scalar Vortex root
supplies that fact without inventing a named column. A missing sum proof,
an input filter, a branch limit or duplicate elimination preserves the
corresponding native work. Repeated scans in a declared union preserve
multiplicity even if the session opened a single file. The [provider controls](../../shardloom-vortex/src/local_primitive_relational_provider_normalization_tests.rs)
also replace the last file during delivery and check cancellation.

A [comparison with file kernels disabled](../../shardloom-vortex/src/local_primitive_relational_source_facts_native_tests.rs)
exposed two different ways of skipping a required error under strict float
policy. For a direct file with `[1, NULL, +infinity]`, `COUNT(v)` uses
validity and returns two. `MIN(v)` observes every non-null value and must
fail. The [footer reducer](../../shardloom-vortex/src/local_primitive_footer_aggregate.rs)
now requires zero NaNs and two exact, finite, ordered bounds for a nonempty
floating extremum. A winning zero still requires encounter order. With
`UNION ALL`, [field alignment](../../shardloom-vortex/src/local_primitive_prepared_relational.rs)
validates the bound fields before the parent count. A hidden float can
therefore invalidate even `COUNT(*)`. A file shortcut may skip alignment
only with sufficient proof on every branch. Tests vary the field width,
file count, requested measure and presence of statistics.

For a two-member count, the [five-interface check](../../python/tests/test_native_shared_provider_binding.py)
observes `group0.Count/UnionAll(file2,file2)` and one physical `file_count`
invocation. Both the reader array count and delivered input rows are zero.
A JSON sink can still evaluate and materialize its result row. The source
report and terminal certificate keep those observations distinct. One
fanout writes JSON Lines and Vortex from a single execution. The test reopens
the actual Vortex file and verifies every row. Neither an output path alone
nor an execution count establishes payload fidelity.

Inspection requests cannot run a projection. A build without the shared native
owner refuses collection and publication. Low-level provider diagnostics
remain available for their own evidence. Public actions do not invoke them
as another way to execute a request.

### When a table needs no physical field

Selecting only an Iceberg identity partition used to decode the first file
column to count rows. Damaging an unrelated ID page made the label query
fail. The [shared table mapper](../../shardloom-vortex/src/universal_format_io/demanded/table/mapping.rs)
now requests only fields needed for the result, validation and deletes.
An empty projection uses the [existing Parquet reader](../../vendor/parquet/src/arrow/array_reader/empty_array.rs)
to obtain each admitted row group's extent. The [same scan](../../shardloom-vortex/src/universal_format_io/demanded/generic.rs)
still advances file-relative positions, applies deletes and constructs the
visible batch before satisfying a limit. No manifest count substitutes for
the scan. Snapshot admission, metadata reads and generation checks remain.

The [partition test](../../python/tests/test_native_table_binding.py) checks
all five interfaces. Without a delete, the four labels survive a damaged
ID page. The reader requests no data pages and decodes no physical fields.
With an equality delete, the hidden ID requires four decoded rows and 284
data bytes on the fixture. Three labels survive. Damaging that same page
must now fail, as must explicitly selecting the damaged ID. The
[certificate](../../shardloom-vortex/src/local_primitive_relational_report.rs)
records the Arrow handoff for the synthesized labels and omits it for an
empty snapshot. Zero payload reads do not imply zero materialization.

The [Iceberg controls](../../shardloom-vortex/src/universal_format_io/demanded/table_iceberg_tests.rs)
keep a stored field with the requested ID authoritative. Another file has
five wide values in three row groups. Deleting positions 0, 1 and 3 leaves
two labels. A one-row limit still starts at position 2. The
[Delta control](../../shardloom-vortex/src/universal_format_io/demanded/table_tests.rs)
combines partition values and a missing nullable field across two files.

### Selections from ranking and filtering

After the native ranking operator checks the winning source positions,
the payload reader can send just the positions in the current batch to
the same selection owner as a filter. One ordered run stays a native
slice, even for a partial batch. Empty and full runs are its endpoints.
Only a gap requires ordinals. The operator preserves the source index
width, caps allocation at the known winner count and checks every position
and batch boundary. A duplicate or descending winner is an error. An explicit
gather can still repeat or reorder positions. The original ranking,
validation, retained output and delivery order remain authoritative.

The [selection tests](../../shardloom-vortex/src/local_primitive_relational_compact_index_tests.rs)
compare all 256 eight-row subsets against a direct row selection. Each
case uses a Vortex mask sliced at bit three, a residual predicate and
ranked source positions starting at row 97. The test checks which cases
can use a slice and compares every output row across batches of three.
Separate controls check duplicates, gaps and positions near `u64::MAX`.

### Table visibility and predicate evidence

The [table mapper](../../shardloom-vortex/src/universal_format_io/demanded/table/mapping.rs)
records each file's start once from the checked physical row counts. A
position lookup subtracts this start from the batch's original source
coordinate. This removes the repeated sum over earlier groups. Without
applicable deletes the mapper checks the batch extent once and uses the
all-visible Vortex mask. A position delete precedes an equality lookup.
The first actual deletion allocates bits under the batch grant.

The mapper widens physical fields before selection and constructs constants
at visible cardinality. A single surviving run shares input storage.
Disjoint runs go through the existing Arrow boundary. The mask drops before
the grant shrinks. The mapper still checks cancellation, required fields
and the visible limit. The [controls](../../shardloom-vortex/src/universal_format_io/demanded/table_iceberg_tests.rs)
cover fully deleted groups, sliced nullable columns, and file-relative
positions across multiple files.

The [shared statistics proof](../../shardloom-vortex/src/universal_format_io/demanded/statistics.rs)
accepts a table constant only after logical field resolution. Pruning
requires all consumers to exclude the region, a delete-free snapshot
and an infallible projection of signed integers, booleans or UTF-8.
Text bounds above 1,024 bytes remain unknown under the existing scratch
grant. A demanded required field backed by optional data keeps the read.
The residual predicate, generation checks and admission still run.

For `label <> 'alpha'`, the five-file test previously retained every
group. It now retains original positions 2, 3 and 4. A stored field
with Iceberg ID 2 wins over a conflicting identity partition, including
after a rename. An unfiltered consumer retains all five groups. In
[all five interfaces](../../python/tests/test_native_table_binding.py)
a three-file query reads one group and decodes one row. Adding an equality
delete restores all three groups and four decoded rows. Both produce
the same one-row result. A Delta partition overrides the file value under
that format's contract. Its negative comparison excludes the only group
with zero payload bytes. The existing region decisions report exclusions
at reader completion. They imply no measured time or byte savings.

### December 12 shared execution checks

The [mixed daily report](../../python/tests/test_native_shared_provider_binding.py)
exposed a difference even with equal results and read counts. The typed plan
invoked seven operators. The DataFrame invoked nine and the three SQL entry
points invoked ten. The extra projections named the same columns in the same
positions. The [native operator compiler](../../shardloom-vortex/src/local_primitive_native_pipeline.rs)
now assigns those names when the join, eligible group or window constructs its
output. It does so after binding, source demand and file-kernel admission.
It preserves computed expressions, changed positions, repeated columns, type
changes and validation-only fields. A hidden join slot cannot intercept a
later filter under a reused name. The [join mapping](../../shardloom-vortex/src/local_primitives/native_relational_join.rs)
identifies visible outputs and keeps their source columns separate.

With a 128 MiB grant and two workers, all five interfaces now invoke seven
operators on the original, narrow and shifted distributions. The
[opt-in observation](../../shardloom-vortex/src/local_primitive_native_plan_observation.rs)
records the bound tree before consumption. It covers two scans with a pushed
filter, an inner join, a grouped sum, an ordered framed sum, a row number,
prefix ordering and the limit. Operator invocations count runtime calls.
A pushed filter can be part of a scan. The observation pairs the logical tree with the actual compiled operators.
The mixed report selects a file projection. An aliased count has one
footer operator. Replacing the projection with its validation-only
reference in a test changes the physical observation with the same bound
tree. Both observations omit identifiers and expression values, share a
1,024-byte limit and decline unsupported or oversized trees. It cannot establish arbitrary expression
equivalence. The tests independently check typed results, order, admission,
source work and failures.

The [command parser](../../shardloom-cli/src/public_workflow_route.rs)
also owns the choice between SQL and an explicit primitive. Supplying
`--vortex-predicate gte:value:4` without declaring a primitive used to
replace `WHERE value < 2` on one flat query and disappear under a CTE.
For the five-row fixture the flat count returned two instead of one.
The parser now rejects this ambiguity before choosing a provider. When the
caller names a primitive, the parser resolves sources and retains any
advisory SQL for the request report. Its `LIMIT` cannot authorize an
unbounded collection. An explicit projection cannot discard a predicate
and a filter cannot discard a projection.

The existing [sort](../../shardloom-cli/tests/public_workflow_route.rs)
and [aggregate](../../shardloom-cli/tests/support/public_aggregate_spill.rs)
interfaces also accept SQL with a matching structured payload to set spill
permission. Without a primitive name the SQL owns the operation. Compare
the two typed declarations, allow the SQL limit to fill an omitted sort
bound and reject disagreement before intake. The payload retains its
explicit spill workspace and quota. The [weighted count case](../../shardloom-cli/tests/support/public_weighted_count_spill.rs)
checks values, cleanup and side-effect-free route inspection.

[Collection and row export](../../shardloom-cli/src/routing/public_workflow_route_tests.rs)
now use one primitive payload validator. Among other differences, the old
writer admitted an unsupported source-order limit for a count. A second
regression involved an explicit sort with permission to spill. Adding
advisory SQL changed the writer choice and lost the replay grant. The
[three-output test](../../shardloom-cli/tests/support/public_primitive_fanout.rs)
checks one execution, the original quota, committed values in JSON Lines,
Vortex and Parquet, and cleanup. The [direct Parquet checks](../../shardloom-cli/src/public_relational_primitive_demand_tests.rs)
also cover predicate, projection, sum, order, offset and limit with
conflicting SQL. No alternate evaluator is tried on failure.

| Boundary | What the checks establish |
| --- | --- |
| Declaration and binding | [Named inputs](../../shardloom-cli/src/sql_native_relation_declaration.rs) preserve lexical shadowing, checked transitive uses, replay and static schema requirements. [Captured catalog entries](../../python/tests/test_native_analytical_workflows_binding.py) keep the original relation after replacement. Missing columns and repeated explicit aliases yield the same first code, category and reason across all five interfaces, including both orders of a conflicting pair. |
| Demand and reuse | Each fresh Parquet reader requests three physical leaves across four groups and eight rows. Dropping the unused fourth field leaves the data byte count unchanged. Restoring full demand reads more. Compatible reuse covers 24 field rows and four regions with zero fresh data bytes. A pinned plan rejects a replaced source. The held result survives. Releasing preparation lets the next action bind the new generation. |
| Bounded ordering | [The streaming prefix operator](../../shardloom-vortex/src/local_primitives/native_relational_sort_streaming.rs) admits eligible integer keys with rich payload. [The late-error control](../../shardloom-vortex/src/local_primitive_relational_provider_payload_tests.rs) keeps ties stable across batches and rejects an invalid losing row. This limits candidate state. The reader can still deliver losing payload for validation. |
| Group ownership | Grouped nullable counts use the [shared compact state](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_compact.rs) under live credit. [Sparse keys, all-NULL groups and pressure](../../shardloom-vortex/src/local_primitive_relational_provider_tests.rs) cover denial, cancellation, refund and fresh use. Scalar footer answers and eligible row counts keep their existing provider. |
| Delivery and recovery | [Staged publication](../../shardloom-vortex/src/local_primitive_output_fanout_tests.rs) rechecks cancellation between commits, identifies the complete first output, removes uncommitted stages and admits retry to the remaining destination. One real report delivery writes Vortex and Arrow IPC. After both inputs are removed a new CLI process verifies the Vortex result and schema, an independent Arrow reader checks the translation and a new native session filters the persisted result. A placeholder path cannot establish CG-3. |

The resource audit follows the [reader and generation](../../shardloom-vortex/src/local_primitive_relational_source_demand_join_lifecycle_tests.rs),
[join build and spill](../../shardloom-vortex/src/local_primitive_relational_batch_join_pressure_tests.rs),
[window failure](../../shardloom-vortex/src/local_primitive_relational_batch_window_fault_tests.rs)
and [destination replay](../../shardloom-vortex/src/local_primitive_relational_batch_destination_pressure_tests.rs)
owners. Their pressure cases check deterministic refusal or admitted native
spill, cleanup and recovery. A deadline now retains `SL_TIMEOUT` and explicit
cancellation retains `SL_CANCELLED` through partial publication. These
correctness fixtures leave the original high-cardinality and wide ordering
failures in the frozen comparison unresolved at their original scale.

### When a later join may filter an earlier one

The [two-dimension control](../../python/tests/test_native_parquet_agg_and_join_filter.py)
has 8,192 fact rows, four products and two active entities. With a float
measure, the product-first order originally delivered 8,198 scan rows. The
entity-first order delivered 70. The earlier join had to validate values
even on rows eliminated by the later join. Skipping that check could hide a
nonfinite value.

The [join operator](../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
now consults the [existing Vortex footer proof](../../shardloom-vortex/src/local_primitive_relational_source_facts.rs)
for direct F32 and F64 fields of the held fact generation. It requires
the same field and type, exact zero NaNs and finite ordered extrema, or a
proven empty valid domain. Missing or contradictory evidence, derived values
and unproved dimension payloads keep the validation barrier. Only an admitted
later probe gets the certificate entry `source_footer_finite_float_join_probe`.
The original join order, completed build indexes and exact match checks remain.

Both orders deliver 64 matching fact rows plus six dimension rows. A duplicate
product raises that total to 71 and doubles only its group's contribution.
[Encoded input tests](../../shardloom-vortex/src/local_primitive_relational_source_facts_native_tests.rs)
cover missing statistics, NULLs, a discarded row with NaN or infinity,
generation replacement and credit release. This evidence concerns delivered
rows on the fixture. It establishes neither storage byte savings nor a timing
gain on the original workload.

**Where the remaining variation belongs.** SQL grammar, typed constructors,
portable command spelling and live Python objects have different input
contracts. They converge before source admission and operator selection.
The public request can select a sink and a grant. It cannot select an
alternate evaluator after execution begins. These cases cover admitted
local workflows. Remote deployment and other SQL expressions require
their own capability evidence.

Inspection without I/O can promise only declared facts. A route awaiting
metadata should state what is unresolved. A cost estimate needs a known basis,
scope and uncertainty. Unknown cost stays unknown. Explicit metadata access
may refine the plan within policy. Bind the completed evidence to the same
action and account for any runtime change. Neither inspection nor estimation
may pull a producer, invoke a function, create a file or evict prepared state.

## How the design should avoid work

### Source capabilities and the Vortex boundary

Start with [bound scan demand](../../shardloom-vortex/src/local_primitive_relational_scan_bind.rs),
[consumer union and rebinding](../../shardloom-vortex/src/local_primitive_relational_source_demand.rs)
and the [adapter contract](universal-input-contract.md). For every referenced
generation combine requirements across consumers. One consumer that needs a
region keeps it live. Explicit materialization, fallible expressions and dynamic
dependencies bound what may move. After narrowing, rebind physical positions.

| Source or delivery boundary | Use when proven | Required control |
| --- | --- | --- |
| Native Vortex | Exact footer answers, segment statistics, encoded scans, dictionaries, validity and selected gathers through approved upstream providers. | Unknown statistics, NULLs, schema changes, incompatible dictionary epochs and strict float policy must preserve the correct native operation or fail clearly. |
| Parquet, ORC, Arrow IPC, Avro | Apply only capabilities actually supported by the [reader](../../shardloom-vortex/src/universal_format_io/demanded.rs). Parquet can read keys before payload for [eligible joins](../../shardloom-vortex/src/universal_format_io/demanded/early_filter.rs). | Compare wanted fields with actual leaf reads, region work, decoded rows and copies separately. A projected IPC decoder alone proves no byte savings. Preserve complete validation for external input owners. |
| CSV, TSV, JSON and JSONL | Share schema policy, bounded parsing and native intake. Drop unused values at the earliest safe point. | Quote boundaries, late errors, all-NULL values and schema discovery. Scanning delimiters may still require reading the file. |
| Memory, ranges, streams and retained results | Reuse immutable owners in session. Carry explicit schema and consumer credit. | A one-shot producer runs only after admission. Preserve caller lifetime, repeated consumers, backpressure, close and retry behavior. |
| Local tables and collections | Resolve membership, partition constants, name mapping, deletes and snapshot identity once. | Mutate membership during delivery. Never reuse a stale generation. Remote access and transactional publication require independent proof. |

Use Vortex first inside `shardloom-vortex`. Keep provider version, admission
and certificate evidence. An Arrow buffer may be an intake or delivery boundary.
Requiring conversion of every column before choosing operations would defeat
encoded execution. Ordinary reads must work without an intermediate durable file.

### Operators should preserve what their neighbors know

1. **Filter and project.** Represent the surviving rows in the current source
   generation. A dictionary predicate should compare domain values once where
   semantics allow it. Retain validity and row identity through aliases and
   selection. Keep residual evaluation and every required error observable.
2. **Join and group.** Carry the exact key domain, equality policy and NULL
   semantics. Apply safe negative membership tests before payload work. Verify
   matches exactly. Prefer IDs or indices until values are required. Reuse
   prepared hashes and compatible aggregate state. A join feeding a group can
   avoid constructing joined rows only when multiplicity, required validation,
   unmatched rows and reduction order survive. Never infer uniqueness from a
   sample. Change dictionary order between batches as a negative control.
3. **Window, sort and limit.** Share partition, order and peer work when they
   are identical. Keep exact accumulator policies aligned across grouped,
   moving, merged and spilled states. Push selection ahead of wide payload only
   if ties, NULL order and errors are preserved. A prefix after a sort or
   filter is generally unsafe as a per-source read limit.
4. **Return, reuse and write.** Keep a native result and its credits alive until
   the last owner releases them. Reconsume directly. Offer explicit bounded
   batches and conversions. For multiple destinations, validate all targets,
   execute once, share or replay under credit, stage, publish and report each
   outcome. A late failure must identify any already-published complete files.
   Reopen real Vortex output in a new session with the original inputs gone.
   Check compatibility output with an independent reader and account for
   metadata loss. A placeholder file or path supplies no CG-3 payload evidence.

The [November 26 foundation](native-source-aware-engine-2026-11-26.md) already
supplies projection unwrapping, selected Parquet intake, dictionary/key reuse,
exact distinct state and shared worker control. Build on those implementations.
A missed opportunity should first be traced to the earliest operator that lost
the necessary fact. Fix it there and test its downstream consumers.

### One result across sinks

Use the existing [result owners](../../shardloom-vortex/src/resident_session.rs),
[buffer accounting](../../shardloom-vortex/src/owned_buffers.rs) and
[publication code](../../shardloom-vortex/src/local_primitive_output_fanout.rs).
Give each output an explicit demand before starting the producer.

| Consumer | What the engine must know in advance | Completion test |
| --- | --- | --- |
| Retained relation or another native query | Required schema, lifetime and shared memory owner | Drop the original frame and read the result twice. Release the last reference and check the charge returns. |
| Batches, Python rows or Arrow | Who may stop, who owns buffers, conversion and copy limits | Hold a batch while demanding another. Close early, distinguish partial consumption from completion and check for leaked credit. |
| Vortex | Encoded values, logical types, nullability, layout and metadata to preserve | Reopen after source deletion. Verify schema, complete values and persisted metadata, then run a selective follow-up. |
| Compatibility writer | Target type rules and explicit losses | Refuse an unsupported conversion before intake where possible. Verify accepted values with an independent reader. |
| More than one target | Union of demands, slowest consumer and admitted replay cost | Observe one producer execution. Fail a late target and reconcile staged files, published files and cleanup with each reported outcome. |

### Make resource ownership and adaptation real

[Live memory](../../shardloom-exec/src/live_memory.rs), the
[compute pool](../../shardloom-exec/src/compute_pool.rs) and the
[resident execution context](../../shardloom-vortex/src/resident_execution_context.rs)
own one operation's resources. A Capillary work unit retains its charge while
queued, running, completed but waiting for consumption and held by a downstream
owner. Release it on consumption or cancellation. Test a slow sink, held
batches, skew, a concurrent request and a failing final writer under the same
ceiling. First reclaim optional state or shrink the next unit. Use already
admitted native spill where supported. Otherwise deny work deterministically
and drain it. Never collect a stream in full as an implicit recovery path.

The [repeated-filter case](native-execution-structural-research-2026-12-12.md#when-a-cache-hit-still-copies-the-data)
shows why file reads alone are insufficient. The second call originally
read zero file bytes and copied 240 bytes between two caches. The session
and scan now share those complete segments under independent admission
limits, with one physical allocation charged until the last alias drops.
The scan reports `shared_session_bytes` separately from `copied_bytes`.
Unknown capacity or extent still requires a bounded copy or no retention.

The [owner map](native-shared-capability-owner-map-2026-11-17.md) distinguishes
applied worker controls from [PulseWeave policy](../../shardloom-exec/src/pulseweave.rs).
For example, [native work sizing](../../shardloom-vortex/src/native_work_sizing.rs)
selects a row count against the pool and feeds completed observations back
into later choices. In [ingest](../../shardloom-vortex/src/vortex_ingest.rs),
`capillary_pulseweave_report` records a planning decision. Its FlowInventory,
ScarcityLedger, EndoPulse adjustment and ProofBound gate cannot establish a
change to the rows a worker actually processed.

The [morsel scheduler](../../shardloom-vortex/src/scheduler_bridge.rs) did
have an observable ownership error. A four-worker request could widen a
one-worker pool grant. The pool now intersects its configured limit, live
scopes and any applied PulseWeave limit before assigning work. A scope drops
its own restriction even if another scope started later. Releasing one of
two equal limits preserves the other. The regression checks the assignment,
peak active workers and credit release. This is a grant correction. It leaves
the ingest proposal advisory and supplies no performance evidence.

For each proposed decision, identify the existing consumer of that decision,
the resource it can vary and the observation after applying it. Planning a
batch window is insufficient evidence of changing one. Keep purely advisory
logic out of ordinary hot execution. Retire duplicated planning or reporting
when no compatibility consumer depends on it.

| Deferred change inside item 20 | Evidence needed to reopen | Bounded change and stop rule |
| --- | --- | --- |
| Order 6, layout and encoding feedback | Across ordinary follow-up queries, establish that the same columns and regions are repeatedly read or decoded despite useful selectivity. Separate writer cost, first use and later reuse. | Feed proven access patterns to the existing Vortex writer policy only when writing or explicitly preparing. Compare default and proposed layouts on fresh queries, shifted distributions, a full scan and a write-once control. Require fidelity and complete-lifecycle gain. Keep the original layout when evidence is absent. |
| Order 7, scheduling selective or skewed pipelines | Identify the constrained operator with admitted versus active workers, outstanding work, ordered handoff, blocked credit and consumer progress. Test whether skew persists after unnecessary work is removed. | Change one existing worker controller within the same grant. Compare uniform, skewed, highly selective, slow-consumer and cancellation cases. Preserve deterministic merges, backpressure and cleanup. Drop changes with no complete gain. Never introduce a pool per source or operator. |

**December 12 decisions.** Defer changing the writer layout. The
[preparation measurements](../benchmarks/native-expanded-query-2026-11-03.md#preparation)
combine compression with writing. The [segment inventory](../benchmarks/native-expanded-work-investigations-2026-11-03.md#what-the-prepared-file-contains)
describes storage, without attributing repeated reads to consumers.
The new report already reuses complete matching regions. A fresh control
reading a restored dependency establishes demand. It leaves repeated waste unproven.
Require a repeated selective miss on compatible generations before changing
encoding or placement.

Retain the pool grant correction. Defer further scheduling changes. The
[source checks](../benchmarks/native-source-demand-2026-10-26.md) establish
pull, backpressure and release. Neither those checks nor the observed
difference between join orders isolates a worker shortage under a fixed
grant. Trace the first validation barrier and the exact probe key that
reaches each reader before changing worker counts. The
[direct join contract](native-join-aggregate-2026-11-16.md) preserves build
order and earlier payload errors. A late selective join cannot suppress them.
No new layout, worker pool or ingest policy is enabled by these decisions.

[Chrysalis](native-chrysalis-resonance-cells-2026-11-16.md) can reuse covered
native extents only with compatible generation, fields, row identity and
ownership. Demonstrate overlap, disjoint, changed-source and pressure cases.
A filtered selection cannot certify a whole extent. Preserve the
[negative Resonance decision](../benchmarks/native-resonance-attribution-screen-2026-11-21.md)
and [retired investigations](native-optimization-pruning-2026-11-16.md). Reopen
a proposal only with new measured work and a materially different mechanism.

### Batching completed records under a shared grant

The [Linux pressure test](https://github.com/depsilon/shardloom/actions/runs/49035150550/job/150833601373)
at `91c94110f` had just 34 bytes left when a 257-byte reservation failed.
This happened in the 256 MiB resident control. The gap and fill spill cases
had already passed. Composing gap filling with a window turns 24,013 inputs
into 48,025 rows, alternating between supplied and generated records. Each
tiny batch the window retains carries its own schema and key storage.

The [common buffer](../../shardloom-vortex/src/local_primitives/native_relational_output_buffer.rs)
charged the two schemas needed during construction to every pending fragment.
Count each completed fragment's schema once against the 256 KiB batching
limit, as the writer already did. When gathering, still reserve both schema
allowances, chunk tables, indices, scratch space and the replacement payload
while the original records are live. The [buffer regression](../../shardloom-vortex/src/local_primitives/native_relational_output_buffer_tests.rs)
checks the boundary, order and release. The old code held 14 records on a
fixture with room for 28.

Temporary macOS counters on the same resident control showed 8,160 retained
batches and 268,430,759 peak reserved bytes before the correction. Afterward
the window held 3,695 batches and reservations peaked at 178,366,247 bytes.
These observations describe this fixture only. The unchanged [pressure tests](../../shardloom-vortex/src/local_primitive_relational_temporal_grid_pressure_tests.rs)
check every row, denial at 16 MiB without spill, success under the original
spill quota, cancellation, cleanup and retry.

## Acceptance and retirement

Use ordinary application journeys to drive the work. Add cases to existing
tests and [typed comparisons](../../benchmarks/traditional_analytics/query_surface/semantics.py).
Avoid a second capability registry. An unimplemented combination stays an
explicit refusal with a named owner and a reproducible missing case.

| Journey, in working order | Perturbations | Required outcome |
| --- | --- | --- |
| 1. Bind, inspect and collect the same orders query | Python SQL, DataFrame, typed native, embedded workflow and CLI SQL. File references everywhere. Live owners only in process. Rename fields, insert identity projections and change catalog bindings after capture. | The same eligible plan, grant, hidden columns and first error. No source I/O for declaration inspection. Explicit limits for unsupported transport. The CLI has no special execution shortcut. |
| 2. Carry mixed-source demand through a report | Filter customers, join orders, group by region and day, run a moving total, rank with an explicit tie key and select the top rows. Add unused wide data, matched and unmatched keys, duplicates, NULLs, overflow and late malformed fields. Swap source sides and formats. | Complete typed reference values, order and schema. Prove columns, regions, keys and payload actually consumed at the reader. Compare a wide scan and an unselective control. Restore a dependency and verify its data and errors return. |
| 3. Deliver and reconsume | Retain, stream with a slow consumer, write Vortex plus a compatibility format, reopen, then run a second query. Force cancellation, bad destination, replay pressure and source replacement. | One execution per requested action, exact ownership release after the last consumer, no partial result reported as complete, fresh-process payload and metadata verification, generation-safe reuse. |
| 4. Generalize under pressure | Hold another result, use one and multiple CPU workers, skew keys, change dictionary epochs, deny memory and exercise eligible spill. Include empty, broad and held-out distributions. | Identical answers, stable denial or cleanup and successful fresh retry. Separate predicted and observed work. A performance candidate requires the frozen complete-cohort decision below. |

For each family, first establish a failing difference or a measured cost.
Capture the same typed operation, policy and sink at the shared boundary in
tests. Exclude ephemeral identifiers and incidental transport metadata.
Compare logical semantics, physical requirements and observed consumption
separately. A shared method name, matching result, certificate flag or lower
read count alone cannot establish all three. Delete the superseded decision
and its fixtures for internal implementation details. Keep public compatibility
and truth tests. Avoid a permanent second executor for comparison.

### What to measure after the design works

Correctness and ownership block every release decision. For a performance
candidate, freeze the affected operations, unchanged controls, held-out data,
baseline revision, build, policy, source state, sink and reference results
before measuring. Use the [benchmarking policy](../skills/benchmarking.md).
For current analytical work a lower complete engine-time total passes after
all required gates. Equal or higher drops the candidate. Keep every observation
and report family losses even if the combined total wins. In the
[November activation study](../benchmarks/native-optimization-activation-2026-11-14.md),
5,189 of 7,498 fresh cases regressed despite a lower combined total. This is
why activation, work avoided and user benefit need separate checks.

Polars is an independent comparator after this work. Compare equivalent work
on identical source bytes with matching schemas, NULLs, sorting, consumption,
resources and engine clocks. Report a separate explicit preparation and reuse
scenario with its first-use cost. Preserve the [native record](../benchmarks/native-expanded-shared-mechanisms-2026-11-04.md)
and [November Polars observation](../benchmarks/polars-propagation-once-2026-11-16.md).
The latter has 90 adapter-induced cardinality errors among 11,579 requests.
The [current comparison adapter](../../benchmarks/traditional_analytics/query_surface/polars_adapter.py)
now broadcasts constant-only projections against the input before selecting
the output fields. [Controls](../../python/tests/test_query_surface_polars.py)
exercise zero, one and 257 rows, signed and unsigned types, duplicate and
renamed fields, and grouped and scalar counts. The frozen observation remains
unchanged. The December 12 maintainer direction holds all new measurements
until the engineering plan is complete. Preserve the original failures.
Any later authorized comparison must report engine execution separately
from the explicit public collection clock. Missing engine timing remains
unavailable. Never compare successful subsets or mix unmatched clocks.
No competitive claim before CG-5 and CG-6.

### Remaining product boundaries

The [Competitive Engine Track](phased-execution-plan.md#competitive-engine-track)
keeps CG-1 through CG-23 independent. The core work serves ordinary local CPU
execution first. Table and object-store work (CG-9, CG-10) must supply snapshot,
generation, range and retry guarantees through the same I/O boundary. Portable
workers and optional Foundry (CG-18, CG-21, CG-23) still need live host evidence.
[Live and hybrid](live-hybrid-fabric-freshness-gate.md) (CG-22) add explicit
state, freshness and recovery requirements. Remote control (CG-23) needs a
separate bounded data-transfer contract. AI, vector and application functions
must declare their type, effects and materialization to the same planner.
Local fixtures and package availability cannot certify those deployments.
No external engine may execute unsupported work. Preserve
`fallback_attempted=false` and `external_engine_invoked=false`.

## Reproducing the local checks

### Operator follow-up

The macOS checks cover the operator changes through `87f578925`, including
the [join correction](#mixed-join-validation-contract) at `493a18c0e` and
the [shared buffer](#batching-completed-records-under-a-shared-grant). The
[comparisons and expected counts](native-execution-structural-research-2026-12-12.md#prove-that-a-read-can-be-omitted)
identify the cases that failed against the binaries from #1733.
The default workspace passed 3,396 tests. The release-feature Vortex
library passed 4,662 with the same 42 manual cases ignored. The CLI passed
1,317 release-feature tests and 1,214 with only `vortex-write`. The
instrumented build passed 40 Rust and 67 Python checks. The optimized
CLI passed three golden workflows, 153 semantics cases including the
expected denials, and eight diagnostic commands. The suites overlap.

The [patched buffer](../../vendor/vortex-buffer/README.shardloom.md)
passed 286 tests and 19 documentation tests. Its pinned archive contains
33 files. All 36 retained and patched file hashes match the provenance
record. The package notice bundle covers 424 registry packages and 30
vendored packages. The layout, file, I/O and Arrow providers passed
783, 205, 149 and 418 tests respectively.

**Run CLI feature checks one at a time per Cargo target directory.**
The staged marker test runs `cargo run` internally. It can replace
`debug/shardloom` during the synthetic spill test. This happened locally.
The CLI without spill support reported zero bytes. The spill-enabled test
binary reported the expected five. Building the test with `--no-run` first
and checking the binary hash before and after the serial run confirmed all
56 spill and resource tests passed. The staged marker checks paths and
metadata. The [fanout test](../../shardloom-vortex/src/local_primitive_relational_writer_tests.rs)
separately verifies a real Vortex payload after cancellation.

To run the selection, visibility, admission and publication controls
together, use the release features. The provider runner requires a new
evidence directory and the [local storage policy](local-development-storage.md).

```sh
cargo test --locked -p shardloom-vortex --lib --features release-user-surfaces -- \
  compact_local_selection ranked_demand widening_ count_runs_ \
  sparse_dictionary_gather integer_tests::identity_tests source_segment_cache_ \
  iceberg_ table_exclusion fanout_cancellation_between_commits \
  native_relational_output_buffer::tests:: grid_pressure_tests::
cargo fmt --manifest-path vendor/vortex-buffer/Cargo.toml -- --check
cargo test --locked -p shardloom-vortex --features vortex-staged-output-fs --test staged_write_readiness
cargo test --locked -p shardloom-exec --lib --features spill-payload-fs \
  spill_payload::tests -- --test-threads=1
cargo test --locked -p shardloom-vortex --lib --features shardloom-exec/spill-payload-fs \
  bounded_execution::tests -- --test-threads=1
cargo test --locked -p shardloom-cli --test required_execution_resources \
  --features shardloom-exec/spill-payload-fs -- --test-threads=1
python3 scripts/ci_provider_tests.py --group buffer --output "${EVIDENCE_ROOT:?}/buffer"
python3 scripts/ci_provider_tests.py --group io --output "${EVIDENCE_ROOT:?}/io"
python3 scripts/check_python_license_bundle.py
```

### Shared execution through #1733

[PR #1733](https://github.com/depsilon/shardloom/pull/1733) merged as
`c4a3ad108`. Its December 12 macOS checks passed 3,396 default workspace tests, 1,316
release-feature CLI tests and 1,214 CLI tests with only `vortex-write`
enabled. The full Vortex library passed 4,617 tests. Its 42 explicitly
ignored manual, external and fixture-generation cases remain separate.
The patched layout provider passed 783 standalone tests. The suites
overlap. Counts are separate and describe the inputs tested.

On macOS with Python 3.13 the optimized wheel passed all 521 installed
tests with no skips. A fresh install verified the packaged CLI and native
library against their build hashes, ran the suite and verified removal.
The optimized CLI passed three golden workflows, all 153 rows of the
admitted semantics matrix (including expected denials) and eight diagnostic
commands. A separate build with the observation feature passed 60 focused
Python cases, including the five-interface checks. The release build omits
that feature. The [grouped CI job](../release/ci-gate-matrix.md) passed 26
output and credit window tests and 14 provider tests locally with the same
instrumented Rust binary.

The first optimized run lost the guidance for an incomplete sampling request.
The Python core suite found that ordering a declaration tried to look up a
transport before one existed. Review then identified the joined-name issue
above. The old binding rejected a unique field and misreported an ambiguous
key as missing. The regression tests now pass. Python's core unittest run
reported 907 tests and 74 skips in the source-only environment. The
release-script shard passed 175 tests. The reduced feature checks warned
about unused helpers. The macOS debug linker warned about compact unwind
table size.

On #1733 the local release-wide conformance check lacked the Python
user-surface and example-replay reports. The latter includes timing
scenarios and remains on hold locally.

### Shared verification commands

Use the [local storage policy](local-development-storage.md) and the current
checkout. The default workspace alone leaves native features disabled.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
python3 scripts/check_contribution_governance.py --no-json
python3 scripts/write_public_api_reference.py --check
cargo test --locked -p shardloom-cli --all-targets --no-default-features --features vortex-write
cargo clippy --locked -p shardloom-cli -p shardloom-python -p shardloom-vortex --features release-user-surfaces --lib --tests -- -D warnings
cargo test --locked -p shardloom-cli --features release-user-surfaces --lib --bin shardloom \
  --test vortex_prepare --test public_memory_inputs --test public_workflow_route \
  --test resident_worker --test capability_runtime_discovery --test capability_discovery_snapshots
cargo test --locked --profile ci-native -p shardloom-vortex --features release-user-surfaces --lib -- --test-threads=4
```

For a focused Python check, use a native build from the same checkout with PyArrow installed.
Point `SHARDLOOM_SURFACE_TEST_BINARY` at its matching feature-enabled CLI.
The [wheel proof](../../scripts/prove_native_python_wheel.py) describes the
installation contract. These source-build checks cover the concrete repairs.

```sh
export SHARDLOOM_REQUIRE_NATIVE_PYTHON=1
python3 examples/source-interfaces/run.py --binary "$SHARDLOOM_SURFACE_TEST_BINARY"
(
  cd python/tests
  python3 -m unittest test_native_analytical_workflows_binding test_native_application_batch_binding test_connected_programming test_native_binding
  python3 -m unittest test_native_expression_binding
  python3 -m unittest -k test_time_grid_ test_native_shared_provider_binding.NativeSharedProviderBindingTests
  python3 -m unittest test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_hidden_join_columns_preserve_selected_and_complete_build_validation
  python3 -m unittest test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_typed_join_outputs_bind_before_narrowing_without_consuming_recursive_depth
  python3 -m unittest test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_typed_dynamic_pivot_keeps_downstream_binding_and_reuse
  python3 -m unittest test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_mixed_file_join_window_prunes_the_private_side_on_every_surface
  python3 -m unittest test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_mixed_daily_report_ranking_replay_and_reopen
  python3 -m unittest test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_projection_errors_match_before_scan_demand_across_all_surfaces
  python3 -m unittest test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_native_wide_prefix_and_sparse_nullable_counts_across_all_surfaces
  python3 -m unittest test_native_table_binding test_native_source_segment_reuse_binding
  python3 -m unittest test_native_parquet_agg_and_join_filter.NativeParquetAggAndJoinFilterTests.test_star_join_orders_keep_validation_and_propagate_proven_filters
)
```

The default report test checks observed invocations on the installed build.
To require both the bound tree and the selected physical operators, build
the test extension and CLI together with the additional observation feature.
Point the Python test package and `SHARDLOOM_SURFACE_TEST_BINARY` at this
matching pair. Keep the feature out of the installed release proof.

```sh
cargo build --locked -p shardloom-cli -p shardloom-python \
  --features shardloom-cli/release-user-surfaces,shardloom-python/python-native,shardloom-vortex/native-plan-observation
(
  cd python/tests
  SHARDLOOM_REQUIRE_PLAN_OBSERVATION=1 python3 -m unittest \
    test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_widened_filter_and_ranked_payload_share_one_plan_across_all_surfaces \
    test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_mixed_daily_report_ranking_replay_and_reopen \
    test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_collection_metadata_and_ordered_fields_match_every_surface \
    test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_typed_hidden_cast_validation_demand_and_shape_match_all_surfaces \
    test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_aliased_scalar_count_star_selects_shared_provider_on_every_surface \
    test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_strict_float_footer_and_alignment_match_all_surfaces
)
```

Use the same fixtures with an unavailable file, an unused catalog entry,
a low budget and a corrupt hidden field. Check both the first failure and
the next successful action. A local checkout result establishes no hosted CI,
published package, live deployment or comparative timing result.
