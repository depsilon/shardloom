# What work does a public request actually avoid?

This is an item 20 implementation review under RFC 0044. It follows the
[shared execution review](native-execution-design-review-2026-12-11.md)
and the [source-aware program](native-source-aware-engine-2026-11-26.md).
The call a user writes should remain ordinary SQL or a typed expression.
Choices belong in the bound engine, away from language and transport wrappers.

## Reopening the prepared join decision

At `b4f8332cc` a prepared million-row sum completed from exact metadata.
The wide top-k scan requested seven of 38 declared fact fields. In contrast,
all 34 prepared join cases in the frozen DataFrame cohort requested all 38.
The engine considered direct match aggregation in 16 cases. Three declined
on duplicate keys and 13 on representation. No batch consumed matches
directly. The same join work was present in the earlier observations too.
This highlights an opportunity and does not explain a change in elapsed time.
Test plain SQL and typed declarations independently, including explicit
join outputs and projection after a join. They can impose different hidden
validation obligations.

## Observed execution on December 13

This review starts at the [#1734 merge](https://github.com/depsilon/shardloom/commit/6e2a1eae760cd693fa99b2e7affe540851ddcb69).
The fixtures below exercise public requests and read completed execution
evidence. They use small generated inputs and record no performance result.
The [separate comparison on the #1737 merge](../benchmarks/native-requests-2026-12-13/README.md)
includes all 34 original prepared joins. It identified a difference between
files created by the ordinary result writer and files created by preparation.

### A query that used to miss the optimization

The [join checks](../../python/tests/native_join_selection_cases.py) generate
8,197 fact rows with missing and repeated integer keys, nullable measures,
nine unnecessary integer fields and a text label. They issue this query
through SQL, a typed plan, DataFrame, an embedded command and the CLI.

```sql
SELECT f.bucket AS bucket, COUNT(*) AS hits, SUM(f.amount) AS total
FROM 'f.vortex' AS f JOIN 'd.vortex' AS d ON f.k = d.k
GROUP BY f.bucket ORDER BY bucket NULLS LAST
```

The count below means rows folded directly into aggregate state. Both
implementations return all matches. A zero in that column means the query
used ordinary native join output before aggregation.

| Vortex request with unique keys | Fact fields before → after | Dimension fields before → after | Directly aggregated matches before → after |
| --- | ---: | ---: | ---: |
| SQL with explicit outputs | 3 → 3 | 1 → 1 | 0 → 622 |
| Join then project in the DataFrame | 13 → 4 | 3 → 2 | 1 → 622 |
| Same DataFrame with a hidden list on each side | 14 → 5 | 4 → 3 | 0 → 622 |

SQL only asks for two values besides the keys. The DataFrame first declares
a wider join. Its later projection cannot erase an earlier error. The
fourth fact field and second dimension field are text to validate on matches.
Lists add a further obligation on each side. A valid Vortex integer descriptor
allows its unused values to be dropped. Floating-point data requires an
applicable finite-value proof. A name alone is insufficient after an alias swap.
These are requested scan fields. They do not measure bytes fetched.

The first three pairings use the same format on both sides. Across five
interfaces all 30 unique-key cases used direct aggregation and all 15
duplicate-key controls kept the exact repeated rows. The two mixed pairings
put a Vortex probe opposite a private Parquet or Arrow IPC build. They add
20 unique-key cases and 10 duplicate controls with the same outcomes.
These checks compare complete results and executed scan fields.

The [mixed join checks](../../shardloom-vortex/src/local_primitive_relational_source_demand_join_lifecycle_tests.rs)
cover inner, left, right, full, semi and anti joins. A single held Vortex
probe can drop a hidden integer after checking the source descriptor. The
streamed build still validates its complete retained payload before matching.
A hidden invalid float on a matched probe still fails. In the
[daily report](../../python/tests/test_native_shared_provider_binding.py)
the scan applies the customer filter on `active` and emits only `k` and
`region`. The check inspects both the filter and the output fields on all
five interfaces.

The [wrapped probe cases](../../python/tests/native_join_selection_cases.py)
exercise both mixed pairings. Previously a rename before the join made the
same reader request all 14 fact fields again. A rename, a limit and a
rename followed by a simple filter and limit now request five fields each.
They keep the key, bucket, amount, text and list. A computed filter adds
one operand and a computed projection adds two. The tests check the actual
scan, aggregate updates and every output row. The Rust checks swap the
names of an integer and a float, reject a selected nonfinite value and
preserve the first expression error even on a probe with no matches.

The second fixture has 4,351 rows. It covers two join orders, a simple
predicate, a computed predicate and an unfiltered control. The two simple
probes can reach the scan.
The computed predicate blocks that pushdown while the later aggregate can
still consume matches. Independent [encoded cases](../../shardloom-vortex/src/local_primitive_relational_join_selected_tests.rs)
check matched and unmatched invalid values, including nested children and a
second join key. An error after updating state must never cause replay.

### Prepared files and direct matches

The merge narrowed all 34 fact scans but still declined 13 chains on
representation. The other three considered chains contained duplicate
keys. A read-only [physical inspection](../../shardloom-vortex/examples/physical_encoding_inventory.rs)
covered the fact, entity and product files at all four sizes. It checked
the union of the 18 fact fields requested by those 13 chains, all dimension
fields and dictionary values, excluding zone metadata. Of 17 distinct
stored encoding IDs, two were missing from the match reader. OnPair
appeared in `entity_label` and fact text. Decimal byte parts appeared in
`price` and `amount`. The inventory shows where an encoding occurs.
It cannot prove which optimization a request used.

The [match reader](../../shardloom-vortex/src/local_primitives/native_relational_match_source.rs)
now accepts these native leaves for selected access. It still checks
every child and host buffer before the first update. The persistent
transfer contract is unchanged. A deferred, unrecognized child still
disqualifies its parent. Duplicate keys still require ordinary native join
output to preserve multiplicity.

The [payload reader](../../shardloom-vortex/src/local_primitives/native_payload_storage.rs)
pushes checked, nonnullable positions into decimal byte parts before
assembly. A hidden column used to reconstruct all 1,024 values four times
for four positions. The [selection test](../../shardloom-vortex/src/local_primitives/native_payload_decimal_tests.rs)
now observes one provider call for four values. Raw decimal owners and
existing coordinate wrappers bypass provider setup. When a mask or chunk hides
the owner, resolution follows the selected coordinate to its leaf.
Wide assembly reserves the new value buffer before provider execution and
keeps its credit on the buffer through the last clone. Public copies
reject observed values outside precision. Private movement preserves raw
values until observation.

The new `prepared` case retains the original controls. It prepares the
8,197-row Arrow IPC fact file with high-cardinality labels and a nullable
fee. It pairs that Vortex probe with Vortex, Parquet and Arrow IPC builds.
Physical inspection of the five generated probe files found OnPair in
`label` and decimal byte parts in `fee` on every file. The Rust fixture
also requests the OnPair compressor explicitly and checks the resulting ID.
Before the fix the three DataFrame cases and ten wrapped probes each
reported zero direct updates. Each now reports 622, and the 15 public
calls across five interfaces return the expected groups. Together with the
original controls, 90 public calls, 20 wrapped probes and 18 two-join
checks passed. The [integrated comparison](../benchmarks/native-requests-integrated-2026-12-13/README.md#what-happened-to-the-prepared-joins)
then confirmed direct updates on all 13 previously declined requests.
The three duplicate-key cases retained ordinary output.

### Retaining the same ordered rows

In the #1737 comparison the five-million-row Arrow IPC and Vortex
top-k requests each validated 5,000,000 rows in 2,442 batches and copied
75,702 rows into retained ordering buffers. That is 31 per batch.
The counters alone do not show how often the winners changed.

A [public test](../../python/tests/test_native_shared_provider_binding.py)
makes the answer unambiguous. All 8,192 rows have the same ordering key
and distinct payloads. `ORDER BY score NULLS LAST LIMIT 3 OFFSET 1`
must keep the first four input positions and return the last three of
those. All five interfaces return the same three payloads and validate
the same number of rows before and after the change.

| Format | Retention copies before → after | Rows copied before → after | Rows validated |
| --- | ---: | ---: | ---: |
| Arrow IPC | 16 → 1 | 64 → 4 | 8,192 |
| Vortex | 16 → 1 | 64 → 4 | 8,192 |
| Parquet | 17 → 2 | 68 → 8 | 8,192 |

Parquet admits a separate read of the winning payload group on this
fixture. It copies four key and position rows, then four payload rows.
IPC and Vortex use the same bounded ordering operator on complete records.
The [shared owner](../../shardloom-vortex/src/local_primitive_relational_transform.rs)
now records validation and actual copies for both. No format gained an
extra execution route.

The [operator](../../shardloom-vortex/src/local_primitives/native_relational_sort_streaming.rs)
first validates the incoming payload and keys and computes the stable
prefix. The [retained table](../../shardloom-vortex/src/local_primitives/native_relational_batch.rs)
can drop the incoming batch when the previous prefix is one owned batch
and its complete ordinal sequence is unchanged. Equal keys alone cannot
prove this. A [later winner](../../shardloom-vortex/src/local_primitive_relational_batch_order_prefix_tests.rs)
forces another copy. Pending small batches keep the existing compaction
rule. Late payload failures, ties, source release, cancellation and spill
retain their existing contracts. Across the 318 matched requests on
[#1745](../benchmarks/native-requests-integrated-2026-12-13/README.md#what-the-requests-actually-did),
detached ordering rows fell from 688,437 to 221,174. The integrated
observation cannot isolate this change's contribution to execution time.

### Exact SQL literals and delimited input

The [admitted semantics matrix](../../scripts/check_admitted_semantics_matrix.py)
caught a regression in `CAST(amount AS numeric(10,2)) >= 10.00`. The
[binder](../../shardloom-plan/src/sql_cast_literal.rs) now uses the original
digits opposite an explicit decimal cast. Both operand orders, signs,
parentheses, ranges, membership and null-safe comparisons retain the
declared scale. A binary cast compares against the string's UTF-8 bytes.
Computed floats and columns still require a compatible type. The
[SQL tests](../../shardloom-cli/src/sql_native_relational_aggregate_expression_tests.rs)
check `9007199254740993.01`, a parenthesized debit and an inexact
`TRY_CAST`. All 153 matrix cases pass with the original references.

Typed expressions skip SQL tokenization. Previously, the same filter
could succeed in SQL and fail in a native DataFrame on every input format.
The [comparison rule](../../shardloom-core/src/expression_comparison_literal.rs)
now resolves a text or integer literal against an explicit decimal cast
and a text literal against a binary cast. Only the parser can supply the
original digits of an unquoted SQL number. A Python float stays typed
when sent through the CLI. For an exact fractional amount, use
`sl.col("amount").try_cast("decimal128(24,2)") == "9007199254740993.01"`
or pass a Python `Decimal`. An inexact string on the right is an error
even when bad values in the input column become null.

The [native binder](../../shardloom-vortex/src/local_primitive_relational_expression_bind.rs)
reserves parsing space once per literal and keeps binary storage charged to
its [last owner](../../shardloom-vortex/src/local_primitive_relational_literal_ownership_tests.rs).
The [five-interface check](../../python/tests/native_optimization_breadth_cases.py)
combines adjacent amounts above the exact Float64 integer range with an
escaped Unicode key. It reverses the typed operands and checks every field
and value on Vortex, Parquet and Arrow IPC. The
[transport checks](../../python/tests/test_native_source_schema_binding.py)
cover integer limits, strings, exact decimals, binary keys and refusals.

The [text adapter](../../shardloom-cli/src/sql_local_source_runtime/direct_text.rs)
shares one decoder across discovery and projected replay. Once a CSV or TSV
column resolves to text, replay keeps the field spelling. Previously a
mixed column could collapse `0001` and `1` into one group or round two
different amounts to the same value. The [regressions](../../shardloom-cli/src/public_relational_format_demand_tests.rs)
cover inferred fields, partial hints, declared UTF-8, nulls, repeated reads
and numeric promotion. A numeric column inferred as Float64 still has
Float64 precision. Declare UTF-8 at ingestion when exact decimal spelling
matters, then cast to the required precision and scale.

### Wide filters and reuse of resident columns

One three-row Parquet file exposed two problems. At 256 fields a flat filter
could overflow the command's stack. At 128 fields, composing a result could
request more than 323 MiB for metadata because the reader charged the same
batch schema for every column.

The [SQL binder](../../shardloom-plan/src/sql_binder_expr.rs) now groups
adjacent `AND` or `OR` terms into a balanced tree while preserving their
order, precedence and explicit parentheses. [Lowering](../../shardloom-cli/src/sql_canonical_fields.rs)
uses the same shape for wide null tests and `IN` lists. An expression with
excessive subtraction or ordered `CASE` nesting gets a diagnostic. Neither
can be reordered safely. The 24-level limit remains in force.

The [reader](../../shardloom-vortex/src/universal_format_io/demanded/coverage.rs)
reserves metadata once per intersecting input batch, including any variadic
handles. It also reserves space for each field delivered. The original
[resident store](../../shardloom-vortex/src/resident_columnar_coverage.rs)
skipped optional reuse beyond 128 fields. That explains the historical
failure at 128 fields while 256 succeeded. The
[shared reader](source-aware-execution-review-2026-12-13.md#reusing-wide-parquet-projections-within-the-session-grant)
now admits coverage within the session grant. The
[coverage test](../../shardloom-vortex/src/universal_format_io/demanded/coverage_tests.rs)
extends a 64-column request through 128 and 257 columns under 64 MiB.
It checks values, partial and complete hits, delivery under pressure and
release of output credit while completed columns remain available. The
[public tests](../../python/tests/test_native_source_schema_binding.py)
compare SQL filters and DataFrame `dropna` over 128 and 256 columns under
128 MiB on both transports. Other cases bind partial declarations on CSV,
TSV, JSON arrays, JSON lines, NDJSON, Parquet, Arrow IPC, Avro, ORC and Vortex.

### Where to check a public request

An opportunity can be considered and declined. Count it as applied only
where a reader, operator, allocator or sink actually uses the decision.
The links below point to implementation or executable evidence. Earlier
measurements retain their original limits in the
[coverage inventory](native-optimization-inventory-2026-11-13.md).

| Question | Execution owner and positive evidence | Counterexample or limit |
| --- | --- | --- |
| Does a public request get one decision? | [Admission](../../shardloom-cli/src/public_workflow_admission.rs) checks the full set of bound sources. [Primitive binding](../../shardloom-cli/src/public_primitive_binding.rs) consumes structured input directly. The [prepared command](../../shardloom-cli/src/public_prepared_command.rs) owns the native operation for collection or output. | Conflicting options and limits, incompatible source policies and invalid destinations fail before a source opens. A predicate containing a literal pipe survives both preparation and execution. A changed resource grant rechecks spill admission. |
| Is the whole input schema known? | [Wildcard edits](../../shardloom-plan/src/sql_wildcard.rs) and [column expansion](../../shardloom-cli/src/sql_canonical_fields.rs) bind actual visible fields. [File tests](../../python/tests/test_native_source_schema_binding.py) check partial hints, intermediate projections, forward fill, melt, null thresholds and output readback. | An annotation on one field does not hide another. Renaming into an unmentioned existing field fails. An explicit list containing a literal star differs from the all-fields selector. |
| Is a retained reader still valid? | [Command sessions](../../shardloom-cli/src/public_execution_session.rs) hold up to 16 readers for the same grant. [Source identity](../../shardloom-vortex/src/source_identity.rs) and [session tests](../../shardloom-vortex/src/resident_session_tests.rs) cover generations and aliases through the last consumer. [Segment tests](../../python/tests/test_native_source_segment_reuse_binding.py) distinguish shared and copied storage. | Rebinding an alias invalidates that declaration even if the name points back later. Another valid name keeps its own generation check. A prepared operation holds no completed rows. |
| Did metadata actually avoid a read? | [Preparation evidence](../../shardloom-cli/src/public_preparation_evidence.rs) matches the prepared artifact generation to the executed file scan. Whole-file pruning checks and metadata answers with zero provider scans are distinguished from persisted layout information. See [footer aggregates](../../shardloom-vortex/src/local_primitive_footer_aggregate_native_tests.rs) and [pruning](../../shardloom-vortex/src/local_primitive_file_pruning_tests.rs). | A plain projection, empty result, metadata on another input or creation of an artifact alone gives no consumption credit. A reused count can receive credit even when preparation did no new work. |
| Which rows or regions can be skipped? | The [source-aware tests](../../shardloom-vortex/src/local_primitive_relational_source_demand_source_aware_tests.rs) exercise Vortex file kernels, wrapped Parquet key selection, masked Bloom filters and shared worker limits. [Ranked demand](../../python/tests/test_native_ranked_demand_binding.py) checks selected payload. [Transfer](../../shardloom-vortex/src/vortex_ingest_reader_transfer_tests.rs) checks ownership at the I/O boundary. | A dense read, required validation or a weak byte-saving estimate can keep the ordinary native read. IPC, ORC and table adapters supply only the capabilities and visibility they prove. Region decisions require completion and do not accumulate across repeated EOF. |
| Which columns and coordinates survive a join? | [Join demand](../../shardloom-vortex/src/local_primitive_relational_join_demand.rs) traces bound fields. [Match sources](../../shardloom-vortex/src/local_primitives/native_relational_match_source.rs) borrow supported storage or preserve a deferred array. [Match inputs](../../shardloom-vortex/src/local_primitives/native_relational_matches.rs) materialize needed selections in match order. [Positions](../../shardloom-vortex/src/local_primitives/native_payload_rows.rs) check native coordinates before payload access. | The first key still requires complete admission. The build retains its validation contract. Hidden values are checked in column and selected-row order. Duplicate keys, non-fact probe origins and unsupported storage keep ordinary native execution. |
| How do encoded operators reuse work? | [Shared provider cases](../../python/tests/test_native_shared_provider_binding.py) cover dictionary epochs, equality, ordinals, exact distinct, regional reductions, compatible windows, as-of and correlated membership, typed nested and vector values. [Activation controls](../../python/tests/test_native_optimization_activation_binding.py) inspect partial counts, skew, runtime filters and cyclic joins. | Exact equality follows hashing. A unique input can decline a partial reduction. An allocated Bloom filter may see zero probes under direct integer addressing. A masked child cannot authorize a payload read. |
| Where are state and lifetimes bounded? | [Bounded ordering](../../python/tests/test_native_bounded_ordering_binding.py), [recursion](../../python/tests/test_native_recursive_composition_binding.py) and [output credit](../../shardloom-vortex/src/local_primitive_relational_credit_window_tests.rs) cover order reuse, early close, materialized relations, cancellation and replay. The [run writer](../../shardloom-vortex/src/local_primitive_query_run_writer.rs) hashes the first 4 KiB and last 64 KiB as accepted bytes pass it. | This is a bounded envelope with held file identity and generation checks. It does not attest every interior byte. A small grant reduces block size and fan-in or refuses work. Explicit spill stays inside the native operator. |
| Do buffers and destinations belong to the right request? | [Variable copies](../../shardloom-vortex/src/local_primitive_result_variable_tests.rs) reuse the selected execution context. Other constructors share built-in kernels while keeping allocator state private. [Session memory](../../shardloom-vortex/src/native_session_memory.rs) isolates writer and spill grants. [Writer checks](../../shardloom-cli/tests/support/resident_unary.rs) independently reopen real outputs. | Destination preflight runs on every action. One failed write cannot leave a reused writer with another request's allocator. Stub paths and placeholder artifacts supply no CG-3 payload evidence. Compatibility formats remain translations. |

### Admission boundaries

The [capability map](native-shared-capability-owner-map-2026-11-17.md)
and [orders 1–5](native-source-aware-engine-2026-11-26.md) remain the
references for the underlying mechanisms. Capillary units carry actual
credit. Applied worker grants and adaptive row sizing limit live work.
The [Parquet controls](../../shardloom-vortex/src/local_primitive_relational_source_demand_track_b_tests.rs)
allow complete compatible coverage to be reused and prevent sparse matches
from publishing complete Chrysalis coverage. Prepared sampling, ordered
windows and rich providers keep their own typed admission and result bounds.

Scout triage and the layout advisor can inform explicit intake or writing.
No query silently writes a new layout. A PulseWeave report, FlowInventory,
ScarcityLedger, EndoPulse adjustment, ProofBound gate or Bayesian work-shaping
recommendation alone proves no worker or I/O change. The previous negative
Resonance decision stands. Orders 6 and 7 retain the [reopening conditions](native-execution-design-review-2026-12-11.md#make-resource-ownership-and-adaptation-real)
for layout feedback and skew scheduling. Automatic changes based solely on
these reports would add work to ordinary requests without a proven consumer.

### Cleanup and compatibility

The route facade delegates request parsing, input policy, binding, output
planning, session reuse and evidence to their respective owners. The grouped
reducer is split by state and reduction family under
[one implementation](../../shardloom-vortex/src/local_primitives/grouped_aggregate/mod.rs).
The isolated move in `97a787e2d` preserves all 224 methods after normalizing
module visibility, order and formatting. Later changes to selection and
group updates are separate from the move. For a public request, start at
[the route](../../shardloom-cli/src/public_workflow_route.rs), follow
[the prepared command](../../shardloom-cli/src/public_prepared_command.rs),
then inspect the executed scan or operator. A CLI field describing an
available optimization alone proves nothing about its use.

Python loads [report families](../../python/src/shardloom/_client_reports.py)
and the two capability catalogs on demand. [Import tests](../../python/tests/test_public_exports.py)
exercise legacy names, annotations and old pickle references. The source
fingerprint used by native acceptance now includes every nested Python
module. Changing an extracted implementation invalidates that evidence.

The registered Python names, resolved types and argument defaults remain
available. Some string annotations now qualify report types and their
defining modules are private. The removed internal threshold expansion no
longer imports `itertools.combinations` into `shardloom.query`.
Rust consumers exhaustively matching `LogicalProjectionItem` must handle
`EditedWildcard`. The SQL binder expands it before physical demand analysis.

The feature audit covers the default workspace, release surfaces and all
seven nonempty combinations of local primitives, Vortex writes and universal
format I/O. At `6e2a1eae7`, 43 attributes in first-party Rust source
allowed `dead_code`. At `79691e194`, four allowances remain, all conditional
on non-Unix builds. The two other occurrences are checked `expect` attributes
on memory reservations in [prepared relations](../../shardloom-vortex/src/local_primitive_prepared_relational.rs)
and [file statistics](../../shardloom-vortex/src/native_file_statistics.rs).
Those builds retain the lease through drop even if they never inspect its
size. A diagnostic, public export, gated implementation or differential
oracle may legitimately lack an ordinary request caller. This audit cannot
prove the absence of unreachable code in arbitrary downstream builds.

### Reproduction

Use the checkout's ordinary native test environment and the storage rules
in [local development](local-development-storage.md). The installed wheel
proof exercises the five public interfaces without plan observation enabled.
For a targeted rerun, use the CLI and extension from the same build.

```sh
cargo test --locked --profile ci-native -p shardloom-vortex --lib --features release-user-surfaces
cargo test --locked -p shardloom-cli --features release-user-surfaces --lib --tests
python -B scripts/check_admitted_semantics_matrix.py --skip-build --binary "$SHARDLOOM_SURFACE_TEST_BINARY"
git grep -n -w dead_code HEAD -- 'shardloom-*/src/*.rs'
SHARDLOOM_REQUIRE_NATIVE_PYTHON=1 python -B -m unittest \
  python.tests.test_native_shared_provider_binding \
  python.tests.test_native_source_schema_binding \
  python.tests.test_native_bounded_workflows_binding \
  python.tests.test_native_optimization_activation_binding \
  python.tests.test_native_primitive_binding
```

### When to compare again

The [integrated comparison](../benchmarks/native-requests-integrated-2026-12-13/README.md)
advances both complete references from `8f6d0625e` to `cb096110f`.
It includes the original 34 prepared joins, both star orders and the
duplicate controls. The [December 14 comparison](../benchmarks/native-requests-source-2026-12-14/README.md)
uses the same requests on the locally approved combined build and
advances both references to `a8aa9697b`. The [December 15 comparison](../benchmarks/native-requests-scans-2026-12-15/README.md)
advances both to `70e1d4f32`. Its complete totals declined even though
170 same-file and 54 prepared requests took longer.

The [later combined comparison](../benchmarks/native-requests-grouping-2026-12-15/README.md)
moves only prepared Vortex to `3c26f9c29`. Keep `70e1d4f32` for matched
inputs. The [subsequent operator comparison](../benchmarks/native-requests-operators-2026-12-15/README.md)
advances prepared Vortex to `6c52d0a85` while retaining the same
matched reference. All 489 requests passed, including the separate
interface checks. Both orders of the same-file star join again pushed
two filters. The largest matched calls grew more expensive in aggregate
despite unchanged reported work. Follow the [remaining operator work](phased-execution-plan.md#remaining-work-within-item-20)
through the ordinary public requests.
The [timing policy](../skills/benchmarking.md) requires separate
authorization for another broad pass. For a full comparison use this procedure.

1. Pin the merged revision, ordinary build, resource grants, input generations,
   references, declarations and case order. Keep the original guard failure
   for high-cardinality grouping and the engine error for top-k visible.
   Keep the complete `b4f8332cc` run as historical evidence. The earlier
   incomplete run has no complete prepared total.
2. Evaluate the frozen 159 prepared Vortex requests as one population. Keep
   the 34 joins visible within it. Evaluate all 318 matched Parquet and Arrow IPC
   requests as the separate cross-engine population. Retain all four sizes,
   including the null-heavy and skewed inputs. Keep the 12 additional
   Parquet interface checks for joins, top-k and windows separate from
   both populations. Do not select cases by time.
3. Validate complete results and inspect source fields, direct updates,
   duplicate declines and resource evidence outside the isolated execution.
   Report a complete engine total only for a fully valid population. A lower
   total is a gain. An equal or higher total is not a gain. Record any
   correctness or ownership requirement independently of the timing decision.
4. Keep the public `collect()` comparison separate. Reuse the saved Polars
   2.1.0 observations only on matching requests and inputs. They provide
   no engine clock or prepared Vortex comparison. Claims still require
   CG-5 and CG-6.

## Implementation and acceptance

1. Trace source declaration, resolved fields, filter placement, physical
   reads and operator work, then compare typed output or first failure.
   Use the same prepared action and reader for observation and execution.
   Include a negative control for every new admission. A plan or a field
   echoed by every interface cannot establish that work was skipped.
2. Give selection validation one owner. Borrow already checked Vortex host
   coordinates for numeric, dictionary and nested consumers. Check bounds
   and nullability before payload access. A masked parent cannot authorize
   a child read. Release transient storage and detach retained output.
3. Keep key, required value and validation-only demand distinct. Narrow
   only when the omitted work is provably unnecessary for the entire bound
   action. Validate matching rows in the original column and row order.
   Preserve full build validation where that is the existing contract.
4. Keep the [unique join contract](native-join-aggregate-2026-11-16.md).
   Resolve encoded values in the native provider on the required domain.
   Never perform an eager payload pass to decide eligibility. Duplicate
   dimensions retain exact multiplicity. Once a match changes aggregate
   state, failure propagates without replay.
5. Split oversized owners along these responsibilities. Retire unused
   code only after checking feature gates, test oracles, public exports,
   generated registrations and dynamic entry points. Keep one decision
   for each optimization and check behavior from the public surface.

### File declarations and actual columns

An input declaration can describe just one field. A CSV hint sets its
type. For Vortex and other self-describing inputs the file owns the schema.
Neither case grants permission to project away unnamed fields. Only an
explicit projection or an authoritative resident input supplies the complete
set of names before binding. A derived stage must use its immediate input.

Bind wildcard edits alongside the existing `* REPLACE OR ADD (...)`
projection. `* RENAME (a AS b, ...)` and `* EXCLUDE (a, ...)` resolve
simultaneously against visible names, preserve every other slot in order,
and become ordinary native projection expressions before physical demand
analysis. Reject unknown or repeated inputs, ambiguous or duplicate outputs,
an empty result schema and attempts to mix these edits with aggregation in
the same scope. Do not expose sort helpers or correlated outer columns.
The same Rust binder owns SQL and DataFrame edits. An explicit request to
override an embedded reader schema remains invalid. A Python workflow's
optional field declarations stay available to schema and quality reports.
Check this on incomplete declarations, subsequent filters and aggregates,
multiple transports, and an independently reopened output.

### Whole-row operations

A partial type hint is not a list of fields to test for nulls, cast, fill,
or reshape. Explicit edits name their own inputs. Bind an open-ended
declaration exactly once at the native schema boundary, after any earlier
projection or callback. Do not issue a discovery read while constructing a
lazy frame. Preserve validation of explicitly selected names.

Use the existing logical SQL expressions and wildcard expansion. A single
unaliased projection of `COLUMNS(*) IS [NOT] NULL`,
`CAST(COLUMNS(*) AS type)` or `COALESCE(COLUMNS(*), literal)` maps the
operation over the visible input in order. Compare `NUM_NULLS(*)` or
`NUM_NONNULLS(*)` with an integer threshold for row selection. Use a
balanced conjunction or disjunction for the common any/all cases. Intermediate
thresholds must grow linearly in expression count rather than enumerating
combinations. Resolve explicit columns before simplifying a constant result.
Do not expand over correlated outer columns or hidden ordering helpers.
These are binding rules. After binding the existing expression, filter,
projection and source-demand owners retain their ordinary responsibilities.

For a forward fill, expand the all-fields selector at the unary schema
boundary. Retain the existing per-column native state, null semantics,
row order and resource checks. No fields are inferred from the first batch.
Check the same incomplete hints through the embedded and command transports,
including nulls outside the hint, projections, empty inputs and invalid names.

## Audit checklist

| Stage | Obligations to check |
| --- | --- |
| Request and reuse | SQL and typed binding, policy, one prepared action, complete-expression reuse, generation changes, materialized relations and session segment ownership |
| Universal I/O | Exact footer answers, pruning and projection, Vortex scan and file kernels, Parquet key-first selection and runtime filters, IPC selection, table visibility and generation identity |
| Encoded computation | Dictionary domains and epochs, row index and exact key equality, distinct, ordinals, count and numeric reuse, typed kernels, ordered reduction, windows and bounded rank before payload |
| Joins | Immutable sealed build, runtime filters, unique and duplicate probes, validation-only fields, direct aggregation and selected gathering |
| Resource control | Shared worker grants, Capillary units, memory leases, spill and cleanup, cancellation, bounded replay and result lifetime |
| Delivery | Persistent Vortex readback, compatibility translation, manifests, multiple sinks, application effects and refusal boundaries |

Use the [optimization inventory](native-optimization-inventory-2026-11-13.md)
and [propagation review](native-optimization-propagation-2026-11-15.md)
as leads. Retain the existing boundaries for Chrysalis publication,
Resonance, [PulseWeave](pulseweave-runtime-control.md) proposals, layout
feedback and adaptive scheduling. Reports, laboratory providers and deferred
work are not active runtime optimizations. No external engine executes a
residual. Placeholder artifacts do not prove Vortex output. The correctness
and competitive evidence gates stay separate.
