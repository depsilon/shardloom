<!-- SPDX-License-Identifier: Apache-2.0 -->

# One composable ShardLoom programming model

Status: accepted October 24 maintainer addition, following the active
[surface-parity](native-user-surface-execution-parity-2026-10-24.md),
[provider-refresh](native-vortex-provider-refresh-2026-10-24.md),
[warm-source reuse](native-warm-source-reuse-2026-10-24.md),
[public naming](shardloom-public-naming-2026-10-24.md),
and [ingestion](native-ingest-ownership-preparation-2026-10-24.md) packages.
The October 25 ordering decision inserts
[consolidated dependency maintenance](dependency-intake-2026-10-25.md)
immediately after ingestion. A later instruction combines both in PR #1605
and inserts [complete-workflow work elimination](native-workflow-work-elimination-2026-10-25.md),
then the [batch/window and shared CPU speed pass](native-ingest-batch-window-scheduling-2026-10-25.md)
after maintenance. Reuse the earlier package's immutable plan/setup foundation
and shared execution contracts here; named plans and interface composition
remain this package's responsibility. The October 26 maintainer override now
places [everyday analytical completion](phased-execution-plan.md#everyday-analytical-completion)
immediately after this package's PR is ready. It extends the SQL scope with
statistics, temporal/value semantics, explicit batch functions and broader
query-family coverage. The [phase plan](phased-execution-plan.md) owns that
expanded scope and the later sequencing of
[universal I/O](native-universal-io-performance-coverage-2026-10-24.md) and
[rich-data lifecycle](native-rich-data-lifecycle-2026-10-24.md).
CG-1 through CG-23 remain independent certification gates.
The following [AI-data package](native-ai-data-workflows-2026-10-24.md) consumes
these same plans, results and explicit application-function boundaries for
model-ready batches, feature preparation, retrieval and agent access.
RFC 0033's CG-21 workflow
contract, RFC 0044's shared native execution, and the existing SQL/expression,
resource, extension and remote-API RFCs remain governing boundaries.

## Product contract

Build on the accepted 1.0.0 runtime. The preceding work-elimination and CPU
investigations were dropped; their unmerged rewrites and specialization are not
implementation prerequisites. SQL/DataFrame transitions and named-plan
references must retain encoding, multiplicity, dependency and consumer facts
needed by shared native optimization. Do not build a specialization layer in the
facade or materialize an intermediate merely to expose a different syntax.
Prepared structure is not retained mutable aggregate state or an answer cache.

`sl.context(...)` with explicit resources is the ordinary entry point. Read a
file, build DataFrame expressions, name the plan, use it in SQL, continue with a
join/window/filter, then write. Changing syntax must not execute, collect,
serialize rows, create a temporary data file or convert through Arrow.

Use one public DataFrame concept, documented as lazy. Consolidate the existing
wrappers deliberately rather than introducing another parallel class. SQL,
readers, `table()` and transformations return that composable object. `collect()`
returns the existing native-backed `Result`; `to_rows()` remains an explicit
conversion. Batch delivery returns a stream and a write returns a completed
receipt. The preceding naming pass should prepare this terminology without
claiming the new composition contract already exists. With no public adoption,
update actual known callers directly; do not invent compatibility machinery.

The maintainer's review is against `16ff752d`. Current source confirms separate
[`LazyFrame` and `SqlWorkflow`](../../python/src/shardloom/query.py) concepts and
[`SessionLazyFrame` and `SessionSqlWorkflow`](../../python/src/shardloom/session.py)
wrappers. [`SqlSourceBinding`](../../shardloom-cli/src/native_runtime.rs) and
[`NativeRelationDeclaration`](../../shardloom-cli/src/native_runtime_plan.rs) are concrete
binding/ownership seams. This inventory does not establish that every proposed
mixed operation is absent. Recheck the actual APIs, tests and capability index
before implementation; extend their shared machinery instead of recreating it.

## Ordered implementation

1. **Composable SQL and DataFrames.** Bind SQL results and DataFrame plans into
   the same logical relation. The optimizer must see the complete computation
   across the boundary, retaining eligible projection/filter pushdown, native
   grouping, ordering and source reuse. A table-shaped report wrapper is not
   sufficient. Reuse the parity package's normalized binding and reports.
2. **Session-local named plans.** Add create/replace, `table()`, list, schema
   inspection and drop through an in-process catalog. Register immutable plan
   snapshots and source ownership, without executing them. An already-bound
   query keeps its meaning when a registration is replaced or dropped. A view
   is not a result cache, and two references do not imply one stored execution.
   Resolve relations in the binder, never by replacing SQL text. Define name
   normalization, duplicate registration, unknown names and cycles explicitly.
   Cross-context registration must preserve lifetime, authorization and shared
   resource contracts or fail deterministically before effects. A persistent
   metastore is not required for temporary views.
   Extend the existing bounded nonrecursive CTE implementation to scoped plan
   references with nested WITH, shadowing and column-name lists. Replace repeated
   text expansion with bound relations; materialization controls need explicit
   ownership, effects and resource semantics. Prove deep/wide composition beyond
   the current 64-name/256-KiB expansion and 24-level plan bounds using scalable
   traversal and admission. Recursive CTE execution is a following implementation
   group with termination, cycles, iterative state, spill and cancellation defined;
   it is not a permanent exclusion or a prerequisite for accepting ordinary
   composition. Sequence that larger addition with the following analytical
   completion priorities. Audit GROUPING SETS, ROLLUP, CUBE, aggregate
   FILTER and ordered aggregates against actual shared providers before selecting
   missing implementations, coordinated with the statistics/reducer package.
3. **Functions, types and reusable windows.** Expose supported native expressions
   through `shardloom.functions`, schemas/types through `shardloom.types`, and a
   reusable `Window`/specification API. Do not introduce a `shardloom.sql` module
   that collides with the existing callable. Audit basic expressions, aliases,
   casts, exact aggregates/distinct counts, conditionals/nulls, text/byte length,
   regex, temporal operations, nested constructors/access and windows. Reconcile
   existing kernels and constructors first. A function's shared definition
   should drive binding, type/null rules, documentation and native selection;
   do not implement calculations in Python. Preserve decimal scale/precision,
   timestamp units/timezones, nested nullability, frame bounds, ties and null
   ordering throughout readers, expressions, results and writers.
4. **Typed parameters and explicit relation bindings.** Add named scalar
   parameters, including exact decimal/date/null values, through typed syntax
   nodes. Specify positional parameters separately if supported. Missing,
   extra, ambiguous and unsupported parameters need deterministic diagnostics.
   Value parameters, relations and identifiers are distinct contracts, never
   interchangeable string substitution. `relations={...}` uses the same binder
   as the catalog but has query-local scope. Prepared structure reuse must bind
   fresh values and recompute parameter-sensitive pruning/physical decisions;
   prior selection, aggregate state or results must not leak.
5. **Reusable transformations and observations during actions.** Connect the
   existing `plan_transform` mechanism to the unified DataFrame. Python builds
   the plan once; native expressions perform data operations. Named expression
   templates may expand through the same typed binder. Add selected aggregate
   metrics at an explicit plan position during a write or other action, without
   another input pass. Cover counts, null checks, sums and min/max for supported
   types. The optimizer cannot move the observation across a filter, join or
   range when that changes its domain. Publish complete metrics only after
   execution completes; distinguish completed data processing from successful
   output publication. Cancellation, producer errors and failed publication
   cannot become a successful write or complete quality check.
6. **Local standard integrations.** Connect notebook SQL to an explicitly
   selected existing context/catalog. Implement DB-API and columnar ADBC
   adapters around that same plan/session/result contract, including real typed
   parameter binding, schemas/metadata, incremental fetch and cancellation.
   Define support/transaction claims honestly and validate them with independent
   clients. Driver dependencies require the existing license/provider review.
   Do not make a second implicit global session or an alternate compute route.

Explicit application batch functions are requested in the following analytical
completion package, with schema, null/determinism, effects, cancellation,
exceptions, ownership and memory contracts under RFCs 0011/0023. Native plan
composition remains the preferred reusable-logic path. Persistent catalogs and
remote plan submission retain separate transport, recovery and authorization
contracts; they are not prerequisites for local composition. A future
Spark connector needs explicit partitioned exchange; a distributed DataFrame
cannot be treated as a local zero-copy buffer. No Spark/PySpark dependency,
compatibility claim or external query-engine execution is authorized.

## Acceptance is one connected workflow

Use the existing conformance/report tooling to read different supported formats,
filter with expressions, register a plan, query it with nested CTEs and typed parameters, add a
DataFrame join/window, observe selected metrics and write/reopen the result.
Exercise the equivalent query-local relation binding too. Verify complete
values, types, order where defined, publication and metric completion.

Before the action, instrument that registration and syntax composition do not
scan/copy payload, execute producers or create output/preparation files. Inspect
the composed native plan and actual execution report to prove optimization
visibility across boundaries. Metadata/schema inspection remains an explicit,
source-grounded admission activity, not permission to sample data silently.
Test replacing/dropping views after binding, repeated references, close/drop
lifetimes, cross-context rejection/admission, retained results, resource shrink,
parameter changes, malformed names/types, cancellation and partial publication.

Run supported functions through SQL and DataFrame declarations against one
typed semantic reference, including nullable/mixed-numeric and Unicode/byte
cases. Verify reusable window frames and resource behavior, not just spelling.
Notebook/DB-API/ADBC acceptance exercises the same named plans and parameters;
six disconnected happy-path examples do not establish the connected contract.

Freeze finite performance/resource controls before measuring changes. Keep the
fastest correct native path fast, preserve existing engine-time definitions and
exactly-once isolated Full43 rules, and use targeted mixed workloads where
Full43 does not activate the feature. No performance, release or CG completion
claim follows merely from exposing a new namespace or method.

## October 26 implementation contract

The maintainer has authorized queue items 17 through 22, with this package first.
The [October 26 local acceptance](../benchmarks/native-connected-programming-2026-10-26.md)
passes the connected workflow, installed adapters and isolated Full43 controls.
Hosted CI and review remain separate. This section records the design and acceptance
boundaries; the published 1.0.0 package predates these additions. RFC 0044 remains the implementation phase;
CG-1 through CG-23 remain independent gates.

- Keep one lazy public DataFrame and the existing native-backed Result. SQL
  syntax, DataFrame operations and named relations retain immutable declarations
  and their source owners. Resolve names into bound relations, never SQL text
  replacement or an intermediate data conversion.
- A context owns its temporary catalog. Normalize ordinary identifiers
  consistently, reject duplicate creation unless replacement is explicit, and
  snapshot bindings when a query is constructed. Replacement/drop changes future
  binding only. Query-local relations shadow catalog entries; nested WITH scopes
  shadow enclosing scopes. Reject self/forward references and cross-context
  registrations before effects. Repeated references share declaration structure,
  not mutable operator state or previously computed answers.
- Parse named scalar parameters into syntax nodes and bind exact typed values
  before native planning. Reject missing, extra and malformed parameters. A
  parameter cannot stand for an identifier or relation. Each newly bound value
  participates in preparation identity and parameter-sensitive decisions.
- Replace CTE text expansion with scoped, shared query structure. Account for
  metadata and traversal work before source effects; exercise wide declarations,
  long ordinary compositions and cancellation. Do not remove safety guards merely
  to admit a larger fixture. Recursive execution stays with item 20's separate
  termination/state contract.
- Extend `NativeRelationDeclaration` to retain immutable child declarations and
  a typed operator template. Template input slots are bound before provider
  preparation; they cannot be interpreted as file paths or executed. SQL roots
  keep their parsed syntax and resolved named-plan snapshots. Construction
  shares declarations; action admission accounts for each consumer's native
  operators before lowering them. No result or mutable operator state is cached
  by naming a relation or changing its frontend syntax.
- Observations belong to a specified plan position and share the action's input
  pass. Data completion and output publication are separate outcomes. Failed or
  cancelled actions do not publish complete metrics or a successful write receipt.
- Notebook, DB-API and ADBC adapters consume the same context, typed bindings,
  metadata and bounded result streams. Verify their actual standard interfaces
  with independent clients before claiming driver support. Declare transaction
  limits explicitly; no implicit global context is introduced.

Vortex-first provider decision: `implement_shardloom_kernel` for SQL scope/name
binding and frontend plan composition, which are ShardLoom responsibilities rather
than upstream array or scan APIs. Reuse the admitted Vortex 0.90 provider through
the existing `NativeRelationDeclaration`, `VortexRelationalPlan`, resident source,
shared preparation and native sink boundaries. No new storage representation,
decoded Arrow execution substrate, external evaluator or provider dependency is
needed. Actual execution retains existing resource, materialization, Native I/O
and no-fallback evidence.

Schema inspection reuses the native binder and the pinned compatibility providers'
format metadata. Parquet reads its footer through the existing Arrow metadata
provider; Arrow IPC converts its verified footer schema without opening row or
dictionary blocks. Footer sizes and metadata workspace are admitted before
decoding metadata, source generations are checked, and no compatibility ingest,
batch producer or query executes. Schemaless text still needs an explicit data
action; schema hints alone are not a claim about all file columns.

Long ordinary chains use an ordered native streaming pipeline: projection,
filter and range stages retain their exact position and shared expression
semantics. Iterative declaration/SQL lowering and stage binding avoid recursive
ownership and callbacks for those chains. Native metadata and per-action stage
state remain resource-admitted; cancellation is checked during traversal and
execution. Short plans retain their existing representation and provider
selection. Stateful and correlated nesting retains its independent admission
contract; this does not turn an unbounded recursive query into an admitted plan.

Observations extend that ordered pipeline with a pass-through consumer of the
existing native aggregate kernels. SQL scalar/aggregate admission supplies the
same argument expressions, result types and null rules as ordinary aggregation;
the observation's private projection cannot narrow or replace downstream rows.
COUNT, COUNT(DISTINCT), SUM, MIN and MAX retain action-local state under the
same memory owner. Distinct counts use the aggregate membership directory
and require memory proportional to the number and width of distinct keys.
No upstream scan or array interface supplies named relational action completion,
so ShardLoom owns this thin orchestration while reusing its admitted Vortex
expressions and reductions. No second source pass or external provider is added.
Observation names are unique across a complete bound action, including repeated
named-plan references. Correlated repeated execution and DISTINCT aggregates
other than COUNT remain unsupported. A failed/cancelled producer, consumer or publication
discards provisional metrics; completed data observations and the write's commit
receipt remain separate fields. Early stream close does not certify completion.

Acceptance uses complete mixed workflows and targeted negative controls, then one
isolated standard Full43 pass on the final coherent implementation. Record engine
time only in routine comparisons. Freeze the targeted fixture identities, expected
values, source-read counts and resource ceilings before executing the candidate;
preserve failures and do not repeat measurements to select a favorable result.

The [connected programming reference](../reference/connected-programming.md)
documents the implemented source API. Shared scalar definitions now own names,
aliases, arities, type rules and null rules for SQL/native binding and inert
discovery; their [generated reference](../reference/native-scalar-functions.md)
is checked against the actual native catalog. Existing kernels remain the
evaluation providers. The optional ADBC 0.24 driver uses the reviewed upstream
FFI implementation and the same context/Arrow result boundary; see the
[dependency review](../dependencies/adbc-local-driver-review.md). No external
query evaluator is introduced.

## Primary design references

PySpark is a programming-model reference only. Its documented
[`SparkSession.sql`](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.SparkSession.sql.html)
returns a DataFrame and supports typed literal parameters. Its classic and
Connect view-resolution timing differs, so ShardLoom must define its own stable
binding-time snapshot semantics rather than inherit accidental behavior.
[`createOrReplaceTempView`](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.createOrReplaceTempView.html)
documents session-scoped view lifetime. The
[`observe` API](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.observe.html)
is a reference for aggregate observations during actions. The
[ADBC specification](https://arrow.apache.org/adbc/current/format/specification.html)
describes its standard columnar interface and points to the canonical API
definitions. Verify those exact definitions when implementing the driver.
