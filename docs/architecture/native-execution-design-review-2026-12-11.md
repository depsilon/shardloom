<!-- SPDX-License-Identifier: Apache-2.0 -->

# ShardLoom from declaration to durable result

December 11, 2026 · Source review at `ae3fe3508` and local changes in this worktree.
The [phase plan](phased-execution-plan.md#current-execution) owns item 20 status
and sequencing. This document supplies the design, evidence and acceptance tests.

**One execution path, with thin wrappers at the edges.** A change to how
ShardLoom filters, joins, groups, orders or writes results should take effect
for every equivalent request. The engine already knows how to skip work with
Vortex. The problem is that several layers independently decide what a query
means, what to read and how to execute it. In the same mixed join, one caller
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
| Read CSV through all five interfaces, fan out and explicitly prepare. | The common path already works for this example. Real Vortex and JSONL payloads reopen and the fanout records a single execution. | Keep this as a control. A [second mixed fixture](../../python/tests/test_native_shared_provider_binding.py) now verifies both join orientations, projected column counts and integer window values through all five interfaces. Full plan and denial parity remains open. |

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

For a private demand-capable child opposite a single prepared Vortex file,
remove only the private child's unused output slots. Keep the existing mask
and validation for the prepared fields, even when no consumer retains them.
Reuse the binder's key, condition, computed-expression and row-carrier rules.
No pushdown through caller-owned inputs, effect boundaries or unknown ownership.
Rebind the physical projection through the existing demand union. Excluded
private pages can remain unread. Demanded corruption and invalid hidden Vortex
payloads must still fail. Exercise both orientations and control for outer rows,
duplicates, NULLs, repeated narrowing and masked fields. This is a source-scope
and interface-equivalence correction. Engine-time benefit remains unmeasured.

## Where to remove parallel decisions

Read these rows in dependency order with the [item 20 checklist](phased-execution-plan.md#current-execution).
Change a whole family of callers together. Retire its old planner or executor
in the same change that proves parity. Distinct semantics belong in explicit
operators on the common path. Preserve compatible public spellings at the edges.

| Current decision point | Owner to keep | Change and proof required for deletion |
| --- | --- | --- |
| [LazyFrame actions](../../python/src/shardloom/query.py) used to send a complete SQL string and CLI bindings alongside the live frame. [NativeBackend](../../python/src/shardloom/_native_backend.py) discarded them. | The live frame and its bound dependencies in process. Serialize at the process boundary. | **Removed here for action submission.** Collect, count, stream, run, write and fanout use the frame. Check source conflicts in the binder. Keep the test that rejects CLI serialization of a bound parameterized query. The binder can still render SQL internally. |
| [Python session](../../shardloom-python/src/session.rs) and [plan](../../shardloom-python/src/plan.rs) formerly reselected text preparation at depth 12 and 256 KiB. | [NativeRelationDeclaration](../../shardloom-cli/src/native_runtime_plan.rs) and [native preparation](../../shardloom-cli/src/public_relational_native_declaration.rs) | **Removed for Python relations.** Admit the declaration before any producer. Bind aggregate names to their output positions using retained file metadata. The alias pass no longer builds a second SQL statement, reader or relation. |
| [Route and run](../../shardloom-cli/src/public_workflow_route.rs), [embedded workflows](../../shardloom-cli/src/native_runtime_workflow.rs) and [connected actions](../../python/src/shardloom/_native_backend.py) formerly made independent choices. | Bound relation and action, one source resolver and one native operator pipeline | **Consolidated for connected actions and command preparation.** Python passes the live relation and action. Command transports use the parser's explicit-option decision and share registration of portable memory, file and table bindings. Continue removing legacy dispatch where the remaining primitive options have equivalent names, error order, cancellation and delivery. |
| [DataFrame stages](../../python/src/shardloom/_relational_sql.py) and [connected binding](../../python/src/shardloom/_connected.py) previously selected a complete SQL statement for short chains. | Native relation composition and typed expressions | **Removed the eight-operation cutoff.** All native chains now use bound inputs. A group, measures and optional HAVING form one stage. SQL expression lowering still uses per-stage syntax. Migrate those producers to existing typed constructors where complete expression, name and denial parity can be shown. The process boundary still needs portable spelling. |
| [Canonical SQL classification](../../shardloom-cli/src/sql_canonical_plan_lowering.rs) and [native SQL declarations](../../shardloom-cli/src/sql_native_relation_declaration.rs) have two representations. Named relations change precedence. | One binding contract for syntax, scopes and types, then the existing Vortex relational plan | Port remaining specialized syntax into the authoritative binder by semantic family. Begin with named scans, joins, group, window, CTE and set operations. Test shadowed names, duplicate columns, correlations, invalid syntax and authoritative denials. Remove each duplicate parser/lowerer after identical complete results and first errors. |
| [File provider](../../shardloom-vortex/src/local_primitive_relational_provider.rs) and [relational execution](../../shardloom-vortex/src/local_primitive_prepared_relational.rs) can express the same operation. | One operator contract with Vortex implementations | Keep per-kernel alternatives where encoding, exactness or memory requires them. Remove whole-query special cases once the common operator can invoke the same provider and prove equivalent NULLs, precision, validation and output. Keep explicit decline reasons. Never retry a failed action via another evaluator. |
| [Primitive producer](../../shardloom-vortex/src/local_primitive_output_fanout_producer.rs) and [relational fanout](../../shardloom-vortex/src/local_primitive_relational_writer_fanout.rs) already share replay infrastructure. | One producer, credited replay and staged publication | Make every writer consume the common result owner. Preserve destination validation, target ordering and truthful partial publication. Delete row-export execution branches once each target proves identical results, failure semantics and fidelity. Keep row conversion only at an explicit consumer boundary. |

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

**Next deletion boundary.** Capture an equivalent normalized bound operator
tree, including hidden demand and policy, at preparation for the daily report.
Compare it across all five interfaces under one grant. Add invalid aliases,
columns, source changes and an inadmissible write. Compare the first diagnostic
before retiring any remaining SQL classification or primitive dispatch.
A consumer cannot identify a plan from the final row count or a route label.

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

| Pending decision inside item 20 | Evidence needed to start | Bounded change and stop rule |
| --- | --- | --- |
| Order 6, layout and encoding feedback | Across ordinary follow-up queries, establish that the same columns and regions are repeatedly read or decoded despite useful selectivity. Separate writer cost, first use and later reuse. | Feed proven access patterns to the existing Vortex writer policy only when writing or explicitly preparing. Compare default and proposed layouts on fresh queries, shifted distributions, a full scan and a write-once control. Require fidelity and complete-lifecycle gain. Keep the original layout when evidence is absent. |
| Order 7, scheduling selective or skewed pipelines | Identify the constrained operator with admitted versus active workers, outstanding work, ordered handoff, blocked credit and consumer progress. Test whether skew persists after unnecessary work is removed. | Change one existing worker controller within the same grant. Compare uniform, skewed, highly selective, slow-consumer and cancellation cases. Preserve deterministic merges, backpressure and cleanup. Drop changes with no complete gain. Never introduce a pool per source or operator. |

[Chrysalis](native-chrysalis-resonance-cells-2026-11-16.md) can reuse covered
native extents only with compatible generation, fields, row identity and
ownership. Demonstrate overlap, disjoint, changed-source and pressure cases.
A filtered selection cannot certify a whole extent. Preserve the
[negative Resonance decision](../benchmarks/native-resonance-attribution-screen-2026-11-21.md)
and [retired investigations](native-optimization-pruning-2026-11-16.md). Reopen
a proposal only with new measured work and a materially different mechanism.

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
unchanged. A fresh comparison needs separate authorization. Never compare successful
subsets or mix unmatched clocks. No competitive claim before CG-5 and CG-6.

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

The initial local audit at this base included a full feature-enabled Vortex
library run with 4,592 passes and 42 explicitly ignored manual, external and
fixture-generation cases. Subsequent changes to declarations, the scheduler
and command preparation require fresh checks. Keep the current PR's checks
separate from that historical run. The macOS debug linker warned about
compact unwind table size.

Use the [local storage policy](local-development-storage.md) and the current
checkout. The default workspace alone leaves native features disabled.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
cargo clippy --locked -p shardloom-cli -p shardloom-python -p shardloom-vortex --features release-user-surfaces --lib --tests -- -D warnings
cargo test --locked -p shardloom-cli --features release-user-surfaces --lib
cargo test --locked -p shardloom-vortex --features release-user-surfaces --lib -- --test-threads=3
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
  python3 -m unittest test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_mixed_file_join_window_prunes_the_private_side_on_every_surface
  python3 -m unittest test_native_shared_provider_binding.NativeSharedProviderBindingTests.test_mixed_daily_report_ranking_replay_and_reopen
)
```

Use the same fixtures with an unavailable file, an unused catalog entry,
a low budget and a corrupt hidden field. Check both the first failure and
the next successful action. A local checkout result establishes no hosted CI,
published package, live deployment or comparative timing result.
