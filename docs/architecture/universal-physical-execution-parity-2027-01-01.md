# Series 4 — Universal physical execution and representation parity

**Approved P0 initiative under item 20.** January 1, 2027.
The [living phase checklist](phased-execution-plan.md#series-4--universal-physical-execution-and-representation-parity)
controls order and status. This record specifies the design, owners, test
populations and exit criteria. The [completed ledger](phased-execution-completed-ledger.md)
records verified revisions. Approval to implement does not certify a capability.

## 1. Mission and scope

Equivalent values, physical access, validation coverage, coordinates, ownership,
consumer obligations and grants must give an operation the same opportunities.
Parity does not require equal elapsed times. For example, an exact complete
statistic can discharge a measure which another reader must decode. For each
material difference, identify the first differing operation, the missing or
additional proof, the work actually done and the cost in live ownership.

```mermaid
flowchart TD
    A[SQL · DataFrame · typed · workflow · CLI] --> B[Shared logical plan and physical demand]
    B --> C[Native Vortex]
    B --> D[Columnar readers]
    B --> E[Record and text readers]
    B --> F[Resident arrays and external producers]
    C & D & E & F --> G[Bound physical values and evidence]
    G --> H[Operation-specific representation choice]
    H --> I[Shared native kernels]
    I --> J[Joins and grouping]
    I --> K[Expressions and aggregation]
    I --> L[Ordering and selection]
    J & K & L --> M[Shared result ownership]
    M --> N[Collection and streaming]
    M --> O[Native and compatibility writers]
    P[Resource grants and live leases] --> H & I & M & N & O
```

The diagram assigns responsibilities. Preserve one native execution route.
Vortex arrays, compute and file layouts remain the native substrate and
highest-fidelity persistence target. Keep SQL, public APIs, checked arithmetic,
decimal precision, floating policy, ordering, cancellation, deadlines, source
generation, single consumption, result ownership and certification intact.
No new engine, scheduler, worker pool, generic array system, global representation
cache, forced Arrow expansion or compulsory stored conversion. No query, schema,
literal or benchmark recognition in eligibility. No external query execution.

| Source family | Physical responsibilities to verify |
| --- | --- |
| Direct Vortex and native resident arrays | Layout, pruning, projection, original coordinates, encoded children, owners and generation |
| Parquet | Exact metadata, row groups, physical codes and selected columns, page and definition-level checks |
| ORC | Stripe boundaries, stream costs, projection, allocation handoff and proved run skipping |
| IPC file | Indexed messages, paid coordinates, dictionaries, compression and shared backing |
| IPC stream | Forward-only framing and validation, no implied indexing |
| In-memory Arrow | Per-buffer credit, alignment, padding, validity, copy or transfer |
| Avro | Record blocks, schema resolution, complete framing and typed intake |
| CSV, TSV, JSON and JSON Lines | Discovery, validated framing, replay and exact extent only where proved |
| Iceberg, Delta and Hudi | Supported snapshot and file binding, partition mapping, deletes, visibility and generation |
| External batches | Original effects, lifetime, explicit replay, order and terminal validation |
| Future readers | Bind physical access, validation, mapping and ownership to existing decisions |

The list is an audit population. Keep each entry point within its existing
support contract. Reject unsupported semantics deterministically. An optional
decline happens before consumption. A committed read, preparation, operator
or publication failure terminates that request without starting it again.

## 2. Baseline, ownership and intake

Build on [PR #2020 at 9679175c8](https://github.com/depsilon/shardloom/commit/9679175c8f4468ba58fd5c0280113d637aa6b3c6)
and its parents. Preserve [Series 3](architectural-performance-review-2026-12-30.md#architectural-acceptance),
[Series 3B](architectural-performance-review-2026-12-30.md#series-3b),
[RFC 0044](../rfcs/0044-resident-runtime-resource-ownership.md) and the
[universal input contract](universal-input-contract.md). Keep independent
source evidence, metadata priority, original codes, late materialization,
scheduling, ownership, writer planning, delivery, independent reader controls
and public certificates. Reuse 3B's mixed-source tests, staged inventory,
projection operations, preparation and writer observations. Expand the missing
controls below in place.

[G223](../benchmarks/overall-workload-2026-12-22/shared-sealed-dimension-matches/README.md)
is the retained performance parent. [G245](../benchmarks/overall-workload-2026-12-22/shared-physical-execution-decisions/README.md)
is the integrated architectural reference with 444 verified results and a
`drop` decision. Preserve both and every intervening result. Record later
accepted revisions separately. The recorded G245 engine totals in seconds are

| Input | 111 queries | 22 TPC-H queries |
| --- | ---: | ---: |
| Parquet | 4.008301 | 1.552614 |
| Direct Vortex | 7.053283 | 2.759714 |
| ORC | 5.152693 | 1.943414 |
| Arrow IPC | 3.572493 | 1.260746 |

### Existing provider check

The workspace pins Vortex 0.97.0. Its [slice](../../vendor/vortex-array/src/arrays/slice/array.rs),
[chunk](../../vendor/vortex-array/src/arrays/chunked/array.rs),
[extension](../../vendor/vortex-array/src/arrays/extension/array.rs),
[filter](../../vendor/vortex-array/src/arrays/filter/mod.rs) and
[dictionary](../../vendor/vortex-array/src/arrays/dict/mod.rs) owners already
describe physical values. Use their ranges, offsets, storage, validity, masks
and codes. ShardLoom binds those facts to the current consumer, worker grant,
operator coordinates and validation domain. Before adding an abstraction, record
the lookup in the pinned provider, the existing local owner, why a narrower
extension is needed and the real production caller. Avoid per-value dispatch.
The paths below are relative to `shardloom-vortex/src` unless qualified.

## 3. Completed physical evidence · 4A · P0

Start here. Extend `shardloom-core/src/{native_io_decisions,native_join_work}.rs`,
`local_primitives/native_relational_observation.rs`,
`resident_execution_context.rs` and `local_primitive_prepared_relational.rs`.
Keep planning observations separate from completed execution. A decision is
never permission to execute. Use request-local, saturating counters and bounded
descriptors. Accumulate locally and merge each worker exactly once through
`WorkerExecutionDelta` into `NativeJoinAggregateWork`,
`NativeIoCapabilityDecisions` and the existing certificate. A caller-thread
zero cannot stand for unobserved worker work. Keep unknowns distinct from
zero. No per-row locks, logging, allocations or shared atomic increments.
Detailed diagnostics stay out of scored builds. Failure or cancellation cannot
certify successful completion.

Describe composition independently for primitive, constant, dictionary, run-end,
packed, frame-of-reference, sliced, chunked, filtered, selected, temporal,
decimal, variable, composite and deferred values. Capture logical type, physical
width, nullability, validity form, segment count, distinct backing owners where
known, selection form, maximum visible and underlying extents, encoded state,
generation relationship and direct access. Omit values, SQL, paths and user
identity. Distinguish considered, admitted, executed and declined. Distinguish
unsupported layouts, fragmented coordinates, unknown validity, value domain,
owner or generation, unavailable projection or selection, incomplete population,
incompatible selection, consumer limitations, budget denial, setup cost, reuse,
error ordering, unsupported measure and join shape.

| Owner | Report at the boundary where the quantity is known |
| --- | --- |
| Source and reader | Regions considered, excluded, opened, revisited, requests, data and metadata bytes |
| Decode and representation | Rows, values and fields decoded, borrowed, prepared, expanded and materialized values |
| Selection | Input, surviving and fetched payload rows |
| Join | Build, probe, candidate and exact match counts per stage |
| Group and aggregate | Input, ordinal assignments, groups emitted, direct contributions, ordinary updates, merges |
| Validation | Checked cells, proof reuse and remaining obligations |
| Ownership and replay | Copied and transferred bytes, pinned capacity, recorded and replayed rows, retained bytes, spill |
| Scheduling and delivery | Admitted lanes, completed tasks, batches produced, acknowledged and retained |

Report events and rows separately. Multiple joins can match more rows than
reach the final reducer. Compare all 22 shapes in §17 plus grouped joins,
selective lookups, wide sums, wide Top-K, high cardinality, duplicate-heavy
joins and constrained memory on independent untimed fixtures. Locate the
first divergent operation before changing kernel eligibility. CPU and worker
profiling stay paused.

## 4. Bounded physical value access · 4A · P0

Use `local_primitives/native_relational_{keys,key_view,borrowed_keys,match_source}.rs`
and `native_payload_rows.rs`. Keep `KeyColumn`, `KeyView`, `SegmentedKeys`,
`NativeNumericOwner`, `IntegerKey`, `Operand`, `LocalSelection`,
`SegmentPositions`, `resident_leaf` and `resident_slice`. Direct primitives,
single slices, validated keys, constants, direct numeric owners and exact
metadata keep their cheap path. Only a consumer able to use several children
should request an additional traversal.

Intersect the requested half-open range with child offsets after checked
translation through each outer slice. Skip empty children, preserve original
order, nested offsets, extension identity, filters and every relevant validity
mask. Carry the original immutable owner, logical and physical starts and lengths,
mapping and largest underlying extent. Keep source, filtered, gathered, joined,
null-extended and repeated coordinates distinct. Coalesce only adjacent,
physically contiguous ranges with identical owner, representation, order,
selection and validity domains. Repetition preserves multiplicity.

Bound the whole traversal to 16 wrapper levels and 4,096 resolved segments,
including nested fragmentation. Use checked arithmetic, cancellation and
credited descriptors. No dense expansion of coordinates. Preflight the entire
domain and largest transient workspace before publishing any partial result.
Test primitive and temporal spans, nested slices, empty and uneven children,
repeated references, boundary NULLs, a one-row view of a large encoded page,
filtered packed integers, constant runs, patches, corrupt temporal storage,
depth and segment limits, denied credit, cancellation and a bad last child.

## 5. First production disparity · 4A · P0

Reproduce the [dropped carried-key experiment](../benchmarks/overall-workload-2026-12-22/shared-carried-key-slices/README.md)
before broadening joins. Its Vortex Q03 observation moved from 215.778 to
148.030 ms and the full comparison lost. Preserve that disposition. Use the
common coordinate resolver on previously declining owners, with evidence
from this build. Do not reinstate an experimental branch by name.

Build independent sales lines, orders and account data. Join lines to orders
and orders to accounts. Filter a retail segment, order date before the cutoff
and ship date after it. Group by order, date and priority. Sum exact decimal
price times one minus discount. Rank revenue descending, date and order
ascending, limit ten. Include repeated matches, duplicates and missing
dimension keys, multiple batches and a filtered slice spanning two date
extensions. Run native Rust and the installed release-shaped Python binding
against Parquet, IPC, ORC and direct Vortex. Verify data, schema, order,
multiplicity and group count independently.

Trace `local_primitive_relational_join_measure_page.rs`,
`native_relational_match_carry.rs`, `native_payload_validation_typed.rs`
and `native_relational_aggregate_matches.rs`. In `Source::carry_key` and
`prepare`, reuse checked keys, direct borrows and admitted top-level chunks.
Resolve declined coordinate shapes before requiring a physical temporal leaf.
Validate original unit, storage, offsets, validity and masks. Bind through
`KeyColumn` and `SegmentedKeys`, accounting for descriptors, retained owners
and the largest underlying decode. One row on a 4,096-row page still needs that
page's workspace. Publish borrowed access only after the whole domain qualifies.

Reconcile `join_work.direct_aggregate` fields `chains_considered`,
`chains_declined_representation`, `source_batches_direct`,
`source_batches_declined`, `match_rows`, `aggregate_rows` and
`validated_cells` with the independent answers. Establish the actual counts.
Do not assume the historical 25,298. Verify no extra scan or unnecessary joined
payload reconstruction, underfunded admission, cancellation and release.
Complete this demonstration before changing join scheduling.

## 6. Operation-aware representation choice · 4B · P0

Bind once per field, consumer and scope. Different fields in one batch may
have different needs. Preserve the proven route unless an eligible alternative
dominates under the same guarantees.

| Access | Candidate evidence and decision |
| --- | --- |
| Sequential scan and aggregate | Complete facts or direct encoded, constant, run, dictionary, packed or borrowed primitive access |
| Sparse selection and payload gather | Selected coordinates and physical read units, retained owners, bounded tiles |
| Repeated random access, hash equality and grouping | Existing sealed owner, compatible dictionary, segmented borrow or compact prepared key |
| Ordering | Original ordinal, NULL and comparison policy, selected payload and reordering |
| Arithmetic | Validated physical width, precision, validity and typed coefficients |
| Replay and serialization | Declared reuse, complete ownership, native or bounded sequential conversion |

Compare binding plus accesses times encoded work, preparation plus accesses
times prepared work, and selection plus selected gathers and retention.
Use observed width, both extents, segments, selection size, minimum reuse,
known dictionary size, existing owners, validation, credit, additional live
backing and output width. Begin with deterministic dominance. No invented
cycle costs or format penalties. Only justify complete local materialization
with evidence. Reuse solely for identical generation, field, type, owner,
coordinates, validity, execution policy and validation scope.

Verify preserved constants and dictionaries, packed reduction, one preparation
for repeated fragmented access, selective payloads, single-use borrowing,
denial before consumption, terminal failure after commitment and invalidation
on generation change.

## 7. Scoped validation · 4B · P0

Consolidate equivalent obligations in `local_primitive_relational_join_probe.rs`
and the existing owners of `ProbeValidation`, `validated_scan`,
`validated_input`, `safe_storage`, `intake_validated`,
`provider::validated_payload`, `Source::validated` and `Source::prove_text`.
Keep structure, buffer bounds, mask, logical type, dictionary ID, UTF-8, decimal
coefficient, precision and scale, temporal storage, float policy, value domain,
coordinates and generation independent. Tie each proof to its owner, file
generation where applicable, field, type, extent and obligations.

Distinguish full populations, intervals, selected positions, referenced entries,
whole dictionaries, lower-level storage and logical values. A subset cannot
validate its parent. Equivalent proofs from direct files and typed intake should
be reusable. A private reader alone proves nothing about unchecked values.
Compare ordinary evaluation order for invalid unmatched build values, discarded
facts, hidden invalid UTF-8, late temporal and decimal errors, pruned overflow,
multiple simultaneous faults, late failure after delivery, cancellation and
unreferenced invalid dictionary values.

## 8. Join lifecycle · 4B · P0

Audit `local_primitive_relational_join_{stage,dimension,aggregate,aggregate_probe}.rs`
and `local_primitives/native_relational_{join_build,join_integer,join_probe,match_source,match_measures}.rs`.
For each provider record build representation, retained batches, fragmentation,
key preparation, index and membership evidence, probe layout, exact match
owner, position eligibility, remaining validation and payload construction.
Use the existing signed `Operand` where it supplies valid contiguous, nullable,
selected, segmented, constant, dictionary, matched or permitted null-extended
access. Preserve hashes, exact equality, specialized indexes and multiplicity.

Distinguish short input, unfinished build, unsupported index, nonunique or
unsupported join, incompatible representation and low observed hit rate in
interleaved probing. Never force an algorithm or probe twice for evidence.
Reuse a sealed index, immutable keys, membership, payload, mappings and proofs
only within identical build generation, projection and semantics. Position
reducers should receive original group owners, matched ordinals, repeated
coordinates, exact integers and validated decimals. Use existing joined rows
when the actual obligations require them.

Exercise unique and duplicate inner, null-extended left, semi, anti, composite,
chained and selective joins, skew and collisions, sparse and dense hits,
residuals and empty builds. Include Q02, Q03, Q05, Q07, Q08, Q09, Q10, Q17,
Q19 and Q21 shapes. Verify duplicate order and original diagnostics.

## 9. Grouping and aggregation · 4B · P0

Use `native_integer.rs`, `native_relational_aggregate_integer_blocks.rs`,
`local_primitive_relational_batch_integer.rs` and `demanded/integer_input.rs`.
Prefer complete exact metadata, exact regions, constants, repeated runs,
dictionary codes, packed or directly available numeric blocks, typed batches,
then ordinary values. Each contribution records the half-open domain, examined,
selected, valid and NULL populations, bounds, checked arithmetic, owner and
completion. Reconcile the entire population once. Prevent any overlap between
metadata and decoded contributions. Keep `IntegerFacts`, `Destination`,
`SignedReduction` and the existing finalizers.

Original codes or runs require the real dictionary, cardinality, validity,
checked bounds, credited lifetime and decoder completion. Preserve efficient
decoded IPC integers. Test-only IPC and ORC providers confer no production
code access. Reuse segment resolution for integer, temporal, dictionary text,
composite, joined, selected, repeated and NULL groups. Require domain identity
before comparing codes. Use existing group IDs and ordinals. Share preparation,
masks, positions, group assignments, totals, counts or extrema only with
identical filters, type, arithmetic, precision, NULL semantics, selections and
diagnostic order. Review dropped threshold, sum, reservation and conditional
measure experiments before new state.

Exercise COUNT, SUM, MIN, MAX and AVG for empty and all-NULL input, high and
low cardinality, dictionary changes, mixed pages, sparse and dense selection,
nullable decimal, last-contribution overflow, multiple lanes, constrained
memory and mixed sources. Include Q01, Q06, Q09, Q14, Q17 and Q18.

## 10. Bind physical operations to source evidence · 4C · P0

Extend `universal_format_io/demanded/{evidence,projected_read,independent,source,admission,ranked_admission}.rs`.
Keep `Evidence`, `Population`, `Scope`, `IndependentRegions` and prepared demand
as the source of truth. Reconcile the 3B provider bindings before changing a
caller. An admitted capability must carry the operation that can perform it.

| Independent question | Evidence required |
| --- | --- |
| Can values arrive in order? | Forward cursor and completion contract |
| Is the population exact? | Held, complete logical extent including applicable visibility |
| Can units open separately? | Validated boundaries and independent ownership |
| Are coordinates exact? | Proven absolute positions, origin and interval |
| Can fields be projected? | Physical ordinals including hidden, partition, virtual, missing and validation columns |
| Can projections be priced? | Costs for exactly those fields and physical units |
| Can regions or rows be retrieved? | Bound opener, granularity, coordinate mapping and workspace for each supported mode |
| Can keys survive? | Retained owner, compatible evaluation and validation domain |
| Can original values contribute? | Admitted representation, lifetime and completion boundaries |
| What has been validated? | Applicable obligations and coverage from §7 |
| Can buffers move? | Allocation-level proof, pool identity and retained capacity |
| Can the request replay? | Declared use, generation, order and funding |
| Can the producer overlap delivery? | Original effects, boundaries and consumer agreement |

Message addresses supply no count by themselves. Count supplies no positions.
Independent regions do not imply per-column prices. Bind sequential, region or
selected-row access with a provider-owned physical implementation. Shared
admission cannot infer a Parquet file from key-first eligibility, route every
indexed price through IPC, treat all other held workspaces as ORC or use a
format name to select preparation. Keep physical parsing, metadata, reader
construction, field and region mapping, pricing, validation, compression,
retrieval, buffer proofs and generation checks in adapters. Shared operators
choose the operation, sufficient evidence, cost, grants, completion and
certification. Dispatch at binding or region boundaries.

Extend the independent materialization fixture through preparation, capability
construction, shared eligibility and cost check, opening, real selection,
payload emission, completion and certification. Require matching decisions
from two implementations, a missing-proof control and a late failure with one
cursor. Supplying evaluator arguments directly proves only evaluator behavior.
Keep actual IPC capabilities separate from the test adapter.

## 11. Late materialization and Top-K · 4C · P0

Use `local_primitive_relational_{ranked,batch_ranked,batch_ranked_ranges}.rs`
and the existing `ranked`, `ranked_admission` and `projected_read` bindings.
Keep comparison, ties, NULL placement, offset and restoration of output order
in the relational owner.

| Choice | Conditions and work to price |
| --- | --- |
| Complete projection | Narrow or dense work, sequential access, inseparable validation, missing proof or unaffordable additional read |
| Keys then regions | Independent keys, proven winning coordinates, affordable directory and a lower worst-case complete physical cost |
| Keys then exact rows | Original positions, legal key reuse, true physical selection, funded assembly and a physical saving |

Compare directory acquisition + key reads + worst eligible payload to a
complete projected scan. Charge the largest possible winning regions. For row
retrieval include minimum decode units, positions, compression blocks, key
reuse, required validation, reader metadata, assembly and reordering. A short
logical slice can retain an entire physical allocation.

* Preserve Parquet group pricing, selected-row decoding, original projection,
  filter-only key removal and held metadata.
* Revisit [ranked ORC stripes](../benchmarks/overall-workload-2026-12-22/shared-ranked-stripe-selection/README.md)
  through the new binding. The earlier ORC engine reduction of 248.342 ms was
  dropped. Prove independent stripes, per-projection prices, disjoint key and
  payload binding, then winning-stripe selection. Skip runs only under a valid
  decoder contract. Require separate proof of exact positions.
* Fund applicable IPC message directories. Preserve dictionary dependencies,
  compression, framing checks and retained backing capacity. Streams and other
  sequential readers use the same bounded ranking with complete projection.
* Use Direct Vortex layout projection and supported positions with generation,
  extent, validity and original selection mapping intact.

Test Top-1/4/16/32, 1–64 fields, sparse and dense winners in one and all
regions, ties, offsets, NULL ordering, hidden and computed keys, denied memory,
invalid unselected payload under each validation obligation, replaced
generation between phases and cancellation in each phase.

## 12. Whole-operation admission · 4A · P0

This work runs with §§3–5 before further two-phase execution. Audit the 3B
inventory in `early_filter_inventory.rs` against `batch_work.rs`, `coverage.rs`,
`early_filter.rs`, `selection.rs`, `native_work_sizing.rs` and
`local_primitive_relational_range_budget.rs`. A decoder tile capped at 8,192
rows cannot bound projected keys retained until a group finishes.

Peak = shared state + operator state + sum of simultaneous lane owners +
outstanding output. Per lane price the **maximum overlap** of key decoding,
predicate evaluation, selection and promotion, retained fragments, validity,
gather indices, descriptor capacity, payload decoder, reconstruction,
downstream state and pending batches. Count backing allocations kept by small
views. Transfer existing credit once. Do not sum incompatible phases or
double charge same-pool leases. Reuse `ReaderCost::{Combined,Separate}`,
`Budget::{direct,ordered,delivery}`, `AdaptiveWorkSizer`, `LiveMemoryPool`,
`MemoryLease` and `ReservedVec`.

Bind projections and retained population, backing bounds, selection and
transition storage, grants and actual reservations **before** dropping coverage
or invoking `stage_keys`. If the optional strategy lacks proof or funding, issue
the ordinary legal demand before consuming keys. A committed read finishes or
propagates its original error. Never rewind.

Use two physical groups of 1,048,576 rows, dictionary INT64 `k = row_index % 4`
and a separate integer payload. Compare the two independent answers.

```sql
SELECT MAX(k), MAX(v) FROM t WHERE k < 3;
SELECT MAX(v) FROM t WHERE k < 3;
```

The projected key alone could retain 786,432 × 8 bytes per group. Verify
one and four workers, simultaneous lane grants, fragmented, contiguous,
all and empty selections, memory immediately below and above admission,
cancellation after partial accumulation, late payload failure and restoration.
Assert actual route, populations and releases. The historical diagnosis was a
late optional reservation risk. A hard-cap breach was never demonstrated.

## 13. Scan and execution lifecycle · 4D · P1

Preserve PulseWeave, FileKernel, Chrysalis, capillary work, the compute pool,
cancellation authority, range scheduler, partition semantics, ordered
publication and live grants. Extend existing `local_primitive_relational_`
scan, scan_parallel, scan_assist, batch_parallel, ranges, range_budget and
`native_work_sizing.rs`. Supply actual unit count, rows, projected costs,
workspace, output ownership, independence, indivisible unit, ordering,
reader limits, consumer state and reusable work where available.

| Lifetime | State that may persist |
| --- | --- |
| Session | Immutable source and generation-bound metadata |
| Prepared operation | Bound expressions, descriptions and resolved fields |
| Execution | Active predicates, source owners and declared replay |
| Lane | Scratch, compatible decoder state and prepared access |
| Region | Coordinates, statistics and dictionary domain |
| Batch | Masks, selections and temporary values |
| Consumer | Output references and stateful operator owners |

Keep mutable selections, predicates, observations and cursors inside their
actual scope. Observe Direct Vortex preparations, executions, requested rows,
empty pages, segment requests, completed reads, predicate evaluations, field
and projection rebindings and decoder extent before changing the current
one-task-per-lane file reader. Require a different mechanism and measured
physical problem before revisiting single-child or aligned probes. Adapt
bounded work sizes to width, decode cost, density, pressure and synchronous,
retaining, partial or ordered consumers. Preserve independent limits on grants,
regions, outstanding owners, decoder continuations, operator tiles and output.

## 14. Complete preparation, replay and coverage · 4D · P1

Inspect `complete.rs`, `generic.rs`, `local_primitive_relational_batch_replay.rs`,
`resident_memory_columnar_coverage.rs`, `resident_memory_transfer.rs` and
`dataset_prepare.rs`. Verify the 3B preparation decisions for ordered regions,
continuations, owned buffers, first-batch profiling, stable boundaries,
dictionary retention, generation through publication and reusable native
ownership. Providers construct physical tasks. Consumers establish separate
requirements for query, preparation, native ingest, public Arrow, recording,
ordered delivery and external production. Preserve the validated-copy route
where physical ownership is unproved.

Reuse only matching immutable generation, field, exact coordinates, logical
representation, validation, retained ownership and current credit. On wider
demand use covered fields and read missing ones. Selected coverage cannot
certify a complete column. Test repeated CTE consumers, mixed joins, subqueries
and early termination. One-shot effects start and finish or fail once in
declared order. Replay must be declared and funded. Verify release on all exits.

## 15. Universal writer planning · 4D · P1

Trace `writer_physical.rs`, `writer_physical/prefix.rs`, relational output replay,
writer fanout, compatibility design and sink, native sink and `vortex_ingest.rs`.
Reconcile completed 3B work. Each prepared destination requests the fields,
scope and physical statistics it can use. Merge compatible numeric prefixes,
occupancy, width, validity and complete-chunk requirements for identical
generation, projection and interval. Capture once under credit. A complete
chunk still needs full-domain proof. Record fresh probes separately from reuse.

Compare direct and fragmented replay over equal **logical** intervals, including
the 300/300 split for 600 rows. Keep the 1,024-row maximum, coefficient width,
slice offsets and validity. Avoid additional production, scans or allocations
on the ordinary complete path. Decline conservatively under pressure. Test 0,
1, 127, 128, 255, 256, 511, 512, 600, 639, 640, 1,023, 1,024, 1,025 and
16,385 rows with all-valid, all-NULL, sparse, eleven-value and diverse inputs,
slices, irregular fragments, large decimal coefficients and changing
distributions. Inspect physical choices under full, partial and denied grants.

Shared objectives may preserve representation, prefer or avoid a dictionary,
separate stable bytes or retain existing choices. Lower independently to
native layout and compression, Parquet physical leaves and encoding, ORC
stripes and streams, IPC buffers and framing, Avro schema and blocks or typed
text conversion. Unsupported objectives preserve valid behavior. Produce
fanout once, retain replay ownership, bind each destination and its grants,
stage and publish as a unit, independently reopen and test partial-failure
cleanup. Keep these controls untimed.

## 16. Delivery and streaming · 4D · P1

Keep `OutputConsumer` and the existing FIFO ledger. Require an explicit capable
consumer, immutable extent and compatible original producer effects, legal
boundaries, exact plan output, funded outstanding owners and certifiable
completion. Otherwise keep ordinary delivery. Preserve two slots, 2 MiB per
batch and 4 MiB logical total. No new queue or implicit overlap.

Test final acknowledgment before certification, corruption of the final
region, cancellation draining started work, early close and reuse. An
acknowledgment releases logical credit. Physical credit survives through the
last retained Arrow alias even after session close. Audit
`for_each_arrow_batch_with_output_window` callers. Keep one typed route. Add
a Boolean translation only if a real supported Rust contract requires it,
without weakening producer or consumer proofs. Preserve public SQL, Python,
workflow and CLI behavior.

## 17. Continuous parity controls · 4A–4E · P0

Keep identical populations for single-format comparisons. Use **asymmetric**
mixed inputs, including 257 rows over −128…128 and 389 over 64…452, interleaved
and reversed order, different physical fragmentation, left/right payloads,
seventh/eleventh NULLs and opposite progressions. Include overlapping and
exclusive keys. Preserve deterministic ordering with a source discriminator.
Derive union, join, fanout and reopened answers independently. Deliberately
omit, duplicate and exchange sources. Require each wrong answer to fail and
inspect read evidence where available.

Maintain at least 200 reads and 80 write/reopens over the ten existing file
representations including IPC file and stream, across Python DataFrame, SQL,
typed requests, embedded workflows and CLI. Preserve the stronger 3B matrix.
Verify ordinary and requested delivery separately. Record unsupported
combinations explicitly. Use independent data for all analytical shapes.

| Shape | Evidence to reconcile |
| --- | --- |
| Q01 | Decimal grouped reduction |
| Q02 | Multiway joins and correlated minimum |
| Q03 | Carried temporal key and direct aggregate rows |
| Q04 | Membership and existence |
| Q05 | Chained dimensions |
| Q06 | Selected decimal arithmetic |
| Q07 | Multiple predicates and temporal groups |
| Q08 | Conditional aggregation |
| Q09 | Composite join and arithmetic |
| Q10 | Grouped join and ordering |
| Q11 | Reuse and threshold population |
| Q12 | Conditional measures |
| Q13 | Outer join and nested aggregation |
| Q14 | Conditional decimal aggregation |
| Q15 | Reused aggregate result |
| Q16 | Selective payload and distinct |
| Q17 | Repeated demand |
| Q18 | High-cardinality grouping and membership |
| Q19 | Complex selective predicates |
| Q20 | Correlation and membership |
| Q21 | Repeated joins and witnesses |
| Q22 | Anti-membership and scalar aggregation |

Generate identical logical columns as primitive, sliced, nested sliced,
unevenly chunked, constant, dictionary, run-end, packed, frame-of-reference,
filtered, selected, nullable, temporal and different-width decimal values.
Mix representations in one operation. Prove each refusal or failure and
subsequent recovery.

| Positive control | Remove or invalidate |
| --- | --- |
| Exact metadata | Incomplete facts |
| Independent region | Partial directory |
| Selected rows | Addresses alone |
| Shared dictionary | Different owner |
| Temporal access | Restricted or invalid storage |
| Borrowed key | Unsupported final segment |
| Reused generation | Replaced source |
| Shared validation | Wider unproved selection |
| Direct aggregate | Incompatible measure |
| Funded preparation | Denied optional credit |
| Ordered overlap | One-shot effects |
| Successful completion | Corrupt final payload |

For each capability and entry point distinguish **production support
verified**, **production support conditional**, **independent provider
contract verified**, **conservative production decline**, **unsupported** or
**deferred**. Identify the concrete owner and implementation, evidence and
scope, decision and reason, actual work, answer, error precedence, memory
release, cancellation, recovery and certificate. A test-only operation proves
only the tested contract.

## 18. Independent acceptance decisions · 4E · P0

1. **Correctness is mandatory.** Reject on any mismatch in complete values,
   schema, ordering, NULLs, multiplicity, arithmetic, validation, error order,
   ownership, cancellation, generation or no-fallback certification.
2. **Architecture requires executed behavior.** Show a new representation
   reaching a shared kernel, inherited provider behavior, removal of a
   duplicated decision, equivalent policy on equivalent evidence, an admitted
   lifetime or a tested physical limit. Include the negative control.
3. **Performance follows the existing [procedure](../skills/benchmarking.md)
   and [workload](../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md).**
   Preserve G223 as the retained parent until superseded by a qualified
   decision. Use the sum of all 111 Parquet SQL-through-Arrow observations.
   Engine execution is already included in collection. A lower total qualifies
   after the other gates, a tie or regression drops the performance candidate.
   Preserve correctness fixes and explicit architectural decisions separately.
   Only a proven isolated supplemental reader qualifies for the existing
   reader-specific procedure.

Authorize one isolated comparison at the end of 4E. Same SQL and input
hashes, resource grants, five-second limit and single execution. Verify all
444 answers, including the precise accepted `monthly_like` behavior. Use the
same ordinary build for all four inputs. Preserve rival observations. No
warmup, retry, diagnostic instrumentation, profiling or overlapping jobs.
Leave CSV, TSV and Avro timing paused. Preserve raw results, refusals and
regressions. Report routine times on the engine clock only.

Maintain a supplemental scorecard for each format's full workload, TPC-H
and family totals, combined four-input work, actual specialization coverage,
representation declines, validation and materialization counts and peak live
ownership. Keep untimed diagnostic populations and scored runs separately
identified. For matched complete observations on the same clock, also report
the fourth root of the product of the four candidate/parent ratios. Below one
means a lower geometric mean. Display every format's change including
regressions. Missing, mismatched or invalid observations leave the associated
comparison unavailable. The geometric mean carries no retention authority.
A balanced decision rule and per-format protections need a future explicit
policy change.

## 19. Verification gate · continuous and 4E

Use the matching pinned toolchain and the [storage rules](local-development-storage.md).
Guard builds and tests, resolve Cargo's target directory from metadata and
verify the checkout, features, hashes and nonzero discovery of each relevant
suite. Start with focused reproduction. Run these integrated gates.

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace --all-targets
cargo clippy --locked -p shardloom-cli -p shardloom-python -p shardloom-vortex \
  --features release-user-surfaces --lib --tests -- -D warnings
cargo test --locked --profile ci-native -p shardloom-vortex \
  --features release-user-surfaces --lib -- --test-threads=4
cargo test --locked -p shardloom-cli --features release-user-surfaces \
  --lib --bin shardloom --test vortex_prepare --test public_memory_inputs \
  --test public_workflow_route --test resident_worker \
  --test capability_runtime_discovery --test capability_discovery_snapshots
cargo build --locked -p shardloom-cli -p shardloom-python \
  --features shardloom-cli/release-user-surfaces,shardloom-python/python-native,shardloom-vortex/native-plan-observation
```

Point `SHARDLOOM_NATIVE_TEST_LIBRARY` and `SHARDLOOM_SURFACE_TEST_BINARY` at
the matched observation-enabled library and CLI. Validate that observation
is working and include new physical parity tests.

```sh
PYTHONPATH=python/src:python/tests \
SHARDLOOM_REQUIRE_NATIVE_PYTHON=1 SHARDLOOM_REQUIRE_PLAN_OBSERVATION=1 \
python3 -B -m unittest \
  test_native_shared_provider_binding test_native_join_aggregate_binding \
  test_native_join_demand_binding test_native_dataframe_aggregate_binding
```

Separately build ordinary release binaries without observation features.
Verify installed wheel, actual CLI, native provider, reader and decoder,
physical writer reopen, generation, public API, licensing and provenance,
contribution governance and harness self-tests. Record actual discovery,
skips, failures, recovery and artifact identity. Never substitute a debug
extension for the installed release control.

## 20. Implementation sequence and exits

The [live checklist](phased-execution-plan.md#series-4--universal-physical-execution-and-representation-parity)
is authoritative. Verify inherited work before extending it. Each stage
carries tests, source references, executed decisions and outstanding limits.

| Stage | Sections | Required exit |
| --- | --- | --- |
| 4A | 3–5, 12 | Resolve a reproduced representation gap on the production route with bounded, reversible admission |
| 4B | 6–9 | Explain and justify every material join, grouping and aggregate decline on the declared controls |
| 4C | 10–11 | An independent provider inherits the complete operation from binding to certification without relational changes |
| 4D | 13–16 | Equivalent capabilities reach applicable scans, execution, preparation, replay, collection, streaming and persistence |
| 4E | 17–19 | Record integrated correctness and architectural decisions, run the authorized comparison once, retain evidence and stop for review |

## 21. Implementation and decision records

Extend the existing owner at the strongest legal boundary. Start with
observations and the release-shaped carried-key reproduction. Work in
dependency order. Maintain an entry for each mechanism with opportunity,
physical evidence, prior disposition and technical difference, upstream
provider check, existing owner and changed location, eligibility and refusal,
cost and reservation lifetime, precise positive and negative controls, real
execution reach, verification result, regression and remaining dependency.
Keep a distinct correctness, architecture and performance disposition. No
query, literal, benchmark distribution or schema name can select runtime
behavior. Preserve `fallback_attempted = false`, `external_engine_invoked = false`
and `claim_gate_status = not_claim_grade`.

### 4A implementation record

The independent development fixture returned the same ordered ten rows
through the installed G245 library. Three readers reported 25,298 direct
aggregate rows and 144,965 intermediate match rows. Direct Vortex reported
zero in both counters. This is a gap in observed work. The existing
`bind_projected` only counts a chain after publishing its position plan,
so its zero does not establish which proof failed.

Vortex 0.97.0 exposes borrowed `children_iter`, slice ranges, chunk offsets,
filter masks, extension storage, primitive buffer handles and physical decimal
width. It cannot identify the ShardLoom consumer, release grant or completed
worker scope. Keep a bounded summary on that scope, merge through
`WorkerExecutionDelta` and publish it alongside the existing join certificate
only with `native-plan-observation`. Retain the existing direct, observed and
declined counts in ordinary builds. Compute the owner count and retained bytes
only for fully identified native value allocations. A lease identity is local
to inspection of an immutable root. It never enters a report or an admission
test. Totals count work and maxima describe individual domains.

The pinned Vortex slice, chunk, filter and extension arrays already provide
the value, validity and coordinate owners. `Mask::rank` and `Mask::slice`
restrict one selected interval without a gather vector. Vortex cannot prove
that a complete ShardLoom join domain is admissible before the first
contribution, or price the grant for all its carried keys. Keep
`resident_leaf` and the single-level path. Where an outer view crosses
children, walk checked offsets once into credited, bounded references.
Keep the original physical leaf extent for admission. On a complete proof,
use existing borrowed keys and prepare only the remaining intervals through
`KeyColumn`. Unlike the earlier two-pass carried-slice trial, this retains
a single binding for the exact subset of every child and never resolves a
second set of coordinates while publishing.

The shorter joined fixture also crosses a dictionary boundary. The pinned
Vortex `SequenceData::validate` already proves its base, step and final
integer fit the declared storage. `native_payload_validation_dictionary`
checks each valid code in the actual owner with bounded stack state. Reuse
both checks before carrying a small integer dictionary, including when
the physical labels form a sequence. A bad code keeps its original
selection and diagnostic order. No code or label crosses dictionary owners.

The same source exposes a signed `Widen` child in Vortex decimal byte
parts. Vortex 0.97.0 checks signedness and relative width on construction.
The existing selected decimal reader resolves its stored coefficient with
`WidenArray::to_stored_integer`. Allow that child during selected decimal
binding while inspecting all children and retaining the selection's own
precision and validity checks. This does not establish a complete-domain
validation proof or a transferable owner.

### 4B provider and consumer checks

Vortex 0.97.0 already offers FastLanes unpacked chunks, frame references,
physical primitive slices and validity. In ShardLoom, `native_bitpacked`
checks the resident buffer and presents bounded initial, complete and final
tiles. `SignedReduction` already provides checked population admission, exact
totals and referenced extrema. Bind these in the existing integer block owner
only for a complete visible interval of an unpatched signed domain. Preserve
the source's integer width when restoring its frame. A primitive already has
a typed consumer and needs no change. A missing domain proof must decline
before any state is published.

The native join already stores prepared keys, matched positions, repeated
segments, source masks and a sealed index. Keep `Operand::probe` for matched
and null-extended integer views. A direct signed 32-bit owner can supply
the same tagged integer hash as a signed 64-bit owner by lossless widening.
Keep this grant local to a proved key view. It cannot license a raw integer
directory, a new arithmetic type or a fallible lookahead. Vortex supplies
the typed storage. The ShardLoom join owns the probe shape, ordinary prefix,
match order, collision resolution and exact equality checks.

File statistics supply evidence only through `provider::validated_payload`
on the held field and its complete declared type. The scan and join use
that same proof for finite floating values or legal decimal coefficients.
Predicate pushdown, validation of derived values and permission to skip
unmatched values are independent obligations.

### 4A and 4B execution evidence

The [installed comparison](../benchmarks/evidence/physical-parity-2027-01-01/README.md)
records completed work for all four inputs. Each of the 22 analytical shapes
and six operator controls ran on independent data. The observation build
keeps plan and worker evidence separate. No new performance decision follows
from this check.

The Vortex temporal key crosses a filter, slice, chunked extension storage,
frame and packed integers. Restoring its exact coordinate domain gave the
same grouped operation on every input. All four produced 25,298 direct
aggregate rows from 144,965 intermediate matches with 485,491 validated
cells, 16 direct fact batches and ten final groups after ordering. The
smaller RETAIL control reached 48 direct contributions. A late patched
child, unsupported temporal unit, insufficient grant or excessive
fragmentation declines before publication. Failed or cancelled committed
work still returns its original error.

The join uses the existing prepared source as its scope. Both the build
and the fact side must prove any key reused through a match frame. A
column needed as a selected expression operand must retain that access.
Vortex decimal leaves expose buffers, declared precision and masks.
`native_payload_validation_typed` checks resident bounds and mask shape.
`native_relational_match_carry` validates coefficients against their
declared precision, then publishes segments only after the entire
domain qualifies. A bad unmatched coefficient declines the optional
proof, preserving normal error order. This proof cannot certify other
coordinates or an encoded decimal reconstruction.


### 4C physical projection binding

Vortex 0.97.0 already provides projected native scans and selection
coordinates. Its layouts do not describe the compressed stream extents
of another provider. Keep the original reader, its metadata lease and
its validated footer parser. The pinned ORC provider can select a held
stripe, project physical roots and advance nullable streams. It does not
export exact per-projection stripe bytes or a bounded way to advance one
already admitted stripe. Expose only those operations. The engine retains
the existing ranking owner, issued positions, key values, checked region
map and final completion barrier.

The [prior stripe trial](../benchmarks/overall-workload-2026-12-22/shared-ranked-stripe-selection/README.md)
stays dropped. The new admission prices the actual projected streams,
including directory reads, repeated footers and the most expensive
possible winning regions. Require identity-mapped optional integer
fields and a reusable rank record before authorizing disjoint stream
access. Missing evidence or denied optional credit leaves the original
demand unopened. A winning stripe still pays its full projected read
and decoder workspace. Only a verified sparse selection may skip
integer runs inside it. Crossing a selected boundary, a malformed run or
a changed generation fails the committed operation. No shared policy
inspects a source name, and no additional scheduler or output queue is
required.

### 4C access, cost and commitment

The engine now tries the strongest proved operation before whole-region
retrieval, even when the winning prefix is shorter than the number of
regions. On a 2,048-row Rust fixture the group reader previously delivered
512 payload rows for three selected positions. The
[ranked comparison](../benchmarks/evidence/physical-parity-2027-01-01/README.md#ranked-retrieval)
records the same distinction on the installed binding under independent
sessions. Parquet can read disjoint chunks. IPC messages require their
own directory and still supply whole payload batches. ORC integer roots
can supply exact positions within a stripe only if paying for complete
projected streams, including repeated framing, still saves bytes.
Unpriced roots, unreadable coordinates and unsupported validation domains
have no such permission. A declined optimization leaves the original
native demand available. Once opened, malformed input, changed identity
or cancellation terminates the request.

The [independent message provider](../../shardloom-vortex/src/universal_format_io/demanded/contract_tests/message_projection.rs)
supplies a test-only physical operation, from binding through opening,
charged key windows, payload composition, generation validation and
certification. The ordinary IPC provider still declines staged filtering.
The same physical bytes can therefore exercise either evidence set without
a new relational implementation. No diagnostic observation can grant
production access.

### 4D scan and lifecycle review

Vortex 0.97.0 [RepeatedScan](../../vendor/vortex-layout/src/scan/repeated_scan.rs)
already prepares once and returns a task for each admitted split. A completed
task can return no array. ShardLoom's relational scanner owns the requested
range, actual expression binding, live worker grant and delivery. The file
contract counts provider invocations and delivered rows. It cannot establish
the number of bounded tasks per invocation. Collect those facts at the
existing request and worker completion boundaries in the observation build,
then reconcile both counts with the independent contract. Keep page requests,
returned arrays, compared operands and physical storage reads separate.
Report the maximum underlying child extent visible through a returned array.
An upstream decoder's unexposed intermediate buffers remain unknown.

#### Credited writer handoff

The [writer control](../../shardloom-vortex/src/local_primitive_columnar_compat_design_tests.rs)
first failed on the sixth producer batch with 16,385 nested rows and
2,621,440 bytes. The prior conversion still held its peak reservation. A
second trace showed that a short slice could inflate the width estimate
from 83 to 984 bytes per row. The next conversion charged the prior
slice's fixed headers again. Extra small groups consumed footer credit.

Upstream Vortex already slices struct children with their validity. The
[native conversion](../../shardloom-vortex/src/native_arrow_preparation.rs)
charges a fixed header per array. Keep the full current conversion, both
schemas when a nested slice requires a compact copy, and the live native
values charged together. Narrow the width estimate only for the current
pre-write split. Keep completed adaptive row feedback.

The pinned [Parquet writer](../../vendor/parquet/src/arrow/arrow_writer/mod.rs)
writes leaves synchronously and consumes its in-progress group on flush.
Carry one set of top-level headers per group plus all value, validity,
nested and view bytes. After each conversion drops, return only excess
credit above the fixed encoder, outstanding group and actual footer
inventory. Reconcile provider observations against the current reservation.
Keep the peak separately for reporting. Other codecs retain their
conservative envelopes. No input or completed write is retried.

The original grant now completes. For all 15 populations in §15 the
three deliveries (whole prefix, fragmented prefix and replay) agree under
full, partial and denied interner grants. Each of the 135 files is reopened.
Check schema, every group's dictionary and byte-split choices, decimal
coefficients, nested values, booleans, order, NULLs and final credit.
The independent [carried-key fixture](../../python/tests/test_native_carried_key_binding.py)
also substitutes MAX for SUM. All four readers report the measure refusal,
then account for the 48 ordinary grouping rows. Both results are computed
independently from the input lines.

#### Scope, publication and recovery

The [scan record](../benchmarks/evidence/physical-parity-2027-01-01/README.md#direct-vortex-scan-lifecycle)
covers 22 analytical and six operator controls. All 66 analytical scan
preparations reused their projection. The existing scheduler keeps decoder
tasks, delivered batches, retained owners and acknowledgments separate.
The observations give no reason to rebind per page or change lane grants.

* [Complete preparation](../../shardloom-vortex/src/universal_format_io/demanded/complete.rs)
  binds an ordered region producer, continuation policy and profile scope
  from the held reader. A profile can come from held metadata, discovery
  or the first live frame. Only a private, independently credited buffer
  can cross the corresponding ownership boundary. Public or foreign
  allocations still require the validated copy. ORC stripes and IPC
  messages do not confer the Parquet region producer's contract.
* [Receipt tests](../../shardloom-vortex/src/universal_format_io/demanded/admission_tests.rs)
  replace the input with identical bytes or cancel after EOF and before
  publication. Parquet, ORC, IPC file and stream, Avro, CSV and TSV reject
  both cases. Fresh preparation succeeds, reads zero artifact bytes for
  the existing digest, drops the held identity and returns pool credit.
  [Coverage controls](../../shardloom-vortex/src/universal_format_io/demanded/coverage_tests.rs)
  require compatible complete intervals before adding missing fields.
  Repeated consumers of a declared external producer keep one start.
* [Writer observations](../../shardloom-vortex/src/writer_physical/prefix.rs)
  keep up to 1,024 logical positions including NULLs. The final length
  determines both halves. Destination requests share one compatible
  observation. A prefix cannot authorize the native complete-domain
  decision for a longer chunk. Native and compatibility writers retain
  their own schema, encoding and publication requirements.
* [Streaming checks](../../python/tests/test_native_output_window_binding.py)
  cover requested delivery, refusal, terminal validation and retained
  aliases. The CLI, native runtime and Python adapter use the typed
  consumer. No in-tree Rust caller needs a second Boolean entry point.
  The two FIFO credits still cap each batch at 2 MiB and the window at
  4 MiB. Only the last alias releases the backing lease.

### 4E integrated refusal review

The installed controls expose a common refusal on Q10 and different
build obligations on Q18. Before changing admission, identify the domain
that fails. A parent with multiple encodings or a truncated traversal
cannot establish which child failed. Keep this inspection in the
observation build and use the worker completion merge.

Vortex 0.97.0 [take](../../vendor/vortex-array/src/array/erased.rs)
can retain an entire input behind dictionary codes. Its physical label
domain may exceed the selected population. Test referenced coordinates
against the full domain, including repetitions, NULLs and a final invalid
code. Preserve `KeyColumn`, the original owner, logical validation and the
ordinary execution contract where the proof or credit is missing.
The [shared dictionary checks](../../shardloom-vortex/src/local_primitives/native_payload_dictionary_codes.rs)
own code bounds. A text reference bitmap cannot bound all integer gathers.
Account for any temporary decoding at the underlying extent.

#### Carried dictionary and decimal keys

In 4D all four readers grouped returned orders through assembled rows.
The first refusal came from a small take into a larger dictionary.
A 2,048-row gather can legally reference 8,192 labels. The bounds-only visitor now checks the referenced codes
against the original label domain, independently of the text bitmap.
The admitted sequence or complete primitive child, outer gather, local
selection and backing owner stay together. A sliced required record
can supply its unmasked field only when the held child covers the whole
interval with the same dtype and no record-level mask. The match source
retains the parent. Other projections keep their existing validity checks.

[Carried keys](../../shardloom-vortex/src/local_primitives/native_relational_match_carry.rs)
bind only the positions in the current gather. The existing selected text
reader checks the original offset and token domains, including one- and
two-byte OnPair codes. It produces checked strings for the referenced
positions. Narrow decimal parts reuse the Vortex take on admitted integer
storage. Invalid, deferred or unfunded optional proofs leave the original
ordered match evaluation responsible for the values. A proved gather
cannot extend validation to unused labels.

#### Restricted positions and multiplicity

[Join output](../../shardloom-vortex/src/local_primitives/native_relational_join_output.rs)
now applies the same restriction to a row pair and a pair of borrowed
positions. Before compacting, the first join checks the hidden probe
fields on the original matches. Later frames lack that probe batch and
decline such a restriction. A sealed semi or anti stage may lend a
probe coordinate only. Its witness cannot enter the grouping key.
[Match frames](../../shardloom-vortex/src/local_primitives/native_relational_matches.rs)
take repeated build positions in terminal order. Proving that each
physical decimal segment can supply coefficients leaves every selected
value check in force. The engine does not prepare an entire dimension
for a sparse gather.

The controls check full-domain code bounds, unused invalid labels,
nested text, compressed token widths, nonzero slice offsets, repeated
matches, hidden invalid values before filtering, unsupported tails, denied
credit, cancellation and final owner release. The independent
[pre-group count](../../benchmarks/traditional_analytics/query_surface/parity_join_rows.py)
uses source rows, quantity sums, exact dimension multiplicity
and one membership result per order. It runs only on development
inputs outside native execution. The installed control checks both the
final ordered answers and the direct contributions before any limit.

#### Validation on the original join input

An ordinary join could move a later filter past a proved float on the
probe side, yet declined the same proof for a retained build field.
[Both consumers](../../shardloom-vortex/src/local_primitive_relational_join_probe.rs)
now look up the original scan and ordinal. The
[matched-position consumer](../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
follows the stage that owns the value. The existing Vortex statistics
must prove the exact type and complete finite or decimal domain of
that held field. No other file, alias or partial selection can lend the
proof. The lookup takes place at binding and requires no new read.

[Chained file controls](../../shardloom-vortex/src/local_primitive_relational_source_facts_native_tests.rs)
check ordinary output and aggregation. With finite evidence the ordinary
remap count changes from zero to one and the aggregate can push both
filters. With no evidence the first join still checks the payload before
the later dimension can discard it. A key-only count allows the binder
to remove a proved decimal but retains the check on an unproved one.
NaN and infinity keep the original failure on repeated execution.
Replacing the held file invalidates the prepared request.

#### Completion of range-built indexes

The [range owner](../../shardloom-vortex/src/local_primitives/native_relational_join_build.rs)
can finish an index from ordered marks or prepared positions. Its coordinator
previously marked that index complete before the ordinary seal could report
the retained table. This made a completed build invisible to the diagnostic
reader. The discrepancy affected counts on the four-lane control. Serial
execution and the range that needed the ordinary hash build reported one
seal each.

Both paths now [complete the join](../../shardloom-vortex/src/local_primitives/native_relational_join.rs)
once after successful index construction. Sharing that same join adds no
event. The [reader test](../../shardloom-vortex/src/local_primitive_relational_join_build_range_tests.rs)
checks one seal and all 16,384 retained rows with one and four lanes.
[Cancellation](../../shardloom-vortex/src/local_primitives/native_relational_join_ordered_tests.rs)
before publication records neither. A summary that stores no right-hand
rows can still complete one build. Retained rows measure the held table.
Key examinations have a different population. Earlier observations of these two fields
are incomplete for the affected route.

### 4E integrated decision

**Correctness passed for the covered inputs.** The [verification record](../benchmarks/evidence/physical-parity-2027-01-01/README.md#integrated-verification)
identifies the installed artifacts, feature gates, counts and ignored tests.
The asymmetric checks require both inputs to participate. A rejected
specialization keeps the original native operator. An error after a
committed read ends the request. No completed certificate authorizes a
future operation.

**The architectural exit is met for the declared controls.** The four
installed providers agreed on per-shape contributions, ordinary assembled
rows, ordinary aggregate value rows, finalized groups and sealed build
counts. Direct joins reached all 25,298, 93,253 and 336 eligible contributions
in the three independently counted populations. These are fixture counts.
No runtime decision depends on those numbers or the query identity.
[Physical work](../benchmarks/evidence/physical-parity-2027-01-01/README.md#integrated-execution)
shows where the original layouts and validation obligations still differ.
[Provider limits](../benchmarks/evidence/physical-parity-2027-01-01/README.md#what-each-provider-established)
distinguish deployed readers from independent test adapters.

**Performance is a separate decision.** [G246](../benchmarks/overall-workload-2026-12-22/shared-representation-parity/README.md)
records the single authorized comparison against G223 and preserves G245.
The performance decision is `drop`. G223 remains the retained performance
parent. All 444 answers passed. The four-input scorecard is supplemental.
Stop here for architectural review. The separate Vortex trial review
remains queued after that boundary.

## 22. Review standard

Prioritize segmented, sliced and encoded value access, validation inheritance
and operation-specific choices. Next verify portable reader binding, late
materialization, scan lifetimes, preparation and writer decisions. A new
physical adapter should be able to use existing intelligence without changing
the logical operators. Document each remaining difference by physical
capability, semantics, ownership, cost or resource limit. An implementation
plan, successful build, equal logical plans or matching answers alone cannot
close a stage.
