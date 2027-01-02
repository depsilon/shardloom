# Series 5A shared computation controls

The clearest difference in the ordinary aggregate is how often the engine
sets it up. Q12 delivered the same 25,199 joined rows in 117 to 597 calls.
Q03 instead varied the number of partial states for exactly 62 terminal
match frames. Q01 shows why aligning calls alone cannot establish efficiency.
Parquet and Vortex already agree on calls, typed preparations, expression
passes and arithmetic populations there.

**Decision.** Start with 5B on shared grouping and arithmetic inputs. Compare
access under identical boundaries, including the day-count control and the
incremental Q01 measures from [section 5.4](../../../architecture/universal-execution-efficiency-2027-01-01.md#54-expression-execution-and-fusion--p0).
Check which identical owners are prepared again, which validity and
coefficient passes repeat and which intermediates survive only until the
next consumer. Test the same decision on the conditional grouped control.
This order keeps all of 5B–5H in scope. Give every compatible input the
same computation. A different execution needs a documented semantic,
physical, ownership or resource constraint. The [5D comparison](grouping.md)
revisits Q03 partition choice. The [5E comparison](joins.md) follows Q05
and Q09 into direct aggregation and measures restriction placement on
Q18, Q19 and Q21. Q17 remains a repeated-ownership control.

This is an untimed investigation. No retention decision changes. G223
remains the performance reference and G246 the architectural comparison.
Each installed result has `fallback_attempted=false`,
`external_engine_invoked=false` and `claim_gate_status=not_claim_grade`.

[5B shared preparations](inputs.md), [8A memory evidence](memory.md) and
[5C arithmetic through publication](arithmetic.md) precede the
[5D grouped execution checks](grouping.md).
The [inheritance review](inheritance.md) records historical decisions,
live owners and remaining limitations.

## What determines a computation boundary

The links below identify the current owners. The last column distinguishes
required constraints from choices a shared consumer can change.

| Boundary | Current binding | Reason and latitude |
| --- | --- | --- |
| Input region | [Native scan admission](../../../../shardloom-vortex/src/local_primitive_relational_scan_parallel.rs) counts splits. [Batch admission](../../../../shardloom-vortex/src/local_primitive_relational_batch_parallel.rs) asks the held reader for independent regions or reuses a completed recording. | Physical capability and ordering. Only validated coordinates can be split or revisited. Source-order limits and recordings constrain independent work. |
| Reader delivery | A cursor hands over a credited array. A one-region reader can lend completed batches to exact reductions. Recording keeps the original. | Ownership and resources. Transfer requires a live owner. One callback per delivery is convenient for ordinary transformations, but an immutable interval can be sliced within its credit. |
| Computation tile | [Worker steps](../../../../shardloom-vortex/src/local_primitive_relational_transform.rs) preserve projection order. [Aggregation](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate.rs) binds columns for a delivery and can update an open state across deliveries. | Semantics require the selected coordinates, encounter order and first error. Repeating setup per delivery is an implementation choice. A batch invocation count says nothing about the number of inner arithmetic blocks. |
| Execution partition | [Budget](../../../../shardloom-vortex/src/local_primitive_relational_range_budget.rs) applies minimum rows, unit count, workspace, operator inventory, lanes and the shared pool limit before assigning ranges. | Resources, physical capability and ordering. An exact reduction can balance pages or whole groups. Its computation partitions need not mirror every input boundary. |
| Aggregate partition | [Parallel reduction](../../../../shardloom-vortex/src/local_primitive_relational_scan_parallel.rs) starts one state per range or lent work unit, seals it, adopts the first and merges later partials in order. Exact assistance may combine earlier. | Semantics restrict legal merging. State per work unit is a scheduling choice. Simultaneous partials need real credit. Worker completions include unrelated operations in the same request. |
| Publication batch | [Prepared execution](../../../../shardloom-vortex/src/local_primitive_prepared_relational.rs) hands final output to the consumer and verifies completion before certification. | Ordering and ownership. An internal aggregate can emit results consumed by another operation. Final delivery and owner lifetime have separate limits. |

## Installed computation

[Completed counts](completed.csv) contains 22 analytical and six operator
controls on four physical inputs. The release-shaped diagnostic wheel used
the [same independent request and answer hashes](../physical-parity-2027-01-01/README.md#how-to-read-the-checks)
and the same operator generator. The [runner](../../../../benchmarks/traditional_analytics/query_surface/physical_parity.py)
checked results, schemas, ordering and source identity. All 88 analytical,
24 operator and 280 ranked checks passed. Ranked results exercised
publication accounting and do not enter the 112-row table.

| Artifact | Identity |
| --- | --- |
| Diagnostic code | `e7b121c8f51f5d9cbe322962db69f3238399dd2f` |
| Installed wheel SHA-256 | `b2b2589a9e590392b05d78e49f47120daabae46dffd32e9051ec1b71da063fcd` |
| Loaded extension SHA-256 | `d3d307547aafbc46f923e33fb7b544bb24ffc9e674c4b78b9ca539cbf0908421` |

The earliest differences below refer to the shared boundaries measured.
These request totals cannot establish which thread ran first or how much
time any operation cost.

| Completed work | Parquet | Vortex | ORC | IPC |
| --- | ---: | ---: | ---: | ---: |
| Q01 aggregate inputs | 2,384 | 2,384 | 2,386 | 2,384 |
| Q01 aggregate value preparations | 16,688 | 16,688 | 16,702 | 16,688 |
| Q01 decimal expression passes | 9,536 | 9,536 | 9,544 | 9,536 |
| Q03 carried keys prepared / reused | 0 / 2 | 2 / 0 | 0 / 2 | 0 / 2 |
| Q03 states / merges | 16 / 15 | 4 / 3 | 16 / 15 | 2 / 1 |
| Q03 incoming group remaps | 8,871 | 7,060 | 8,871 | 4,548 |
| Q03 incoming measure capacity, bytes | 726,528 | 522,240 | 726,528 | 347,136 |
| Q03 matched key binary searches | 318,717 | 199,050 | 318,717 | 318,717 |
| Q12 joined and aggregate deliveries | 117 | 596 | 597 | 596 |
| Q12 typed measure bindings | 234 | 1,192 | 1,194 | 1,192 |
| Q12 expression results | 1,404 | 7,152 | 7,164 | 7,152 |
| Q17 grouped / joined aggregate calls | 2,059 / 306 | 2,059 / 306 | 2,067 / 297 | 2,059 / 306 |
| Q17 decimal expression passes | 601 | 596 | 597 | 596 |
| Q17 recorded input replay rows | 4,881,060 | unknown | 4,881,060 | 4,881,060 |

### First differences

**Q01.** The range-to-aggregate boundary explains the extra two ORC
deliveries. Each call binds two grouping keys and seven measures, makes
four decimal passes and reuses three completed expression outputs.
All inputs assign 4,812,139 ordinals, process 19,248,556 decimal expression
rows, load 28,872,834 operands, contribute 33,684,973 valid block values
and build 307,976,968 bytes through numeric builders. The four partials
merge three times and deliver four groups. Parquet performs seven more
decimal block merges than Vortex (133,322 versus 133,315). Matching
populations leave access, restoration and locality costs unresolved.

**Q03.** Carried-key preparation differs before direct reduction. The
partition split then changes the cost of sealing and merging. All four
execute 16 direct fact deliveries, 144,965 matches accumulated across
stages, 485,491 validation cells and 25,298 terminal contributions in
62 frames. All deliver ten ordered rows without assembling joined rows.
The [match owner](../../../../shardloom-vortex/src/local_primitive_relational_join_aggregate_probe.rs)
borrows each fact batch, checked parent positions and sealed dimensions
only for that frame. B–F at the array boundary are inapplicable. Turning
those positions into joined records would replace the consumer under test.
The state counts are completed starts, independent of worker count.

**Q12.** The first visible split is delivery of assembled matches to the
projection. Each delivery produces twelve expression results, one grouping
preparation and two typed bindings. All inputs evaluate 302,388 expression
rows, bind 50,398 numeric rows, start four states, merge three and return
two groups. The difference is in setup frequency. Equal rows cannot
establish equal physical access cost.

**Q17.** The batch-backed sources report one input replay each. The native
file path supplies no equivalent replay count. This cannot establish
repeated physical reads. The grouped owner sees 4,823 rows and the scalar
owner another 412. All paths start 16 states, perform 14 merges, produce
167 groups and one scalar, and ultimately publish one row. Varying initial
ranges and joined deliveries mostly cancel in the combined call count.
The request-wide 16 to 20 worker completions also include other stages.
Keep the two owners distinct in subsequent reuse work.

## Held computation

The [Rust fixture](../../../../shardloom-vortex/src/local_primitive_relational_computation_tests.rs)
and [joined and decimal shapes](../../../../shardloom-vortex/src/local_primitive_relational_computation_shape_tests.rs)
use independent data. [Held counts](held.csv) contains 30 combinations.
These controls reproduce specific consumers. They do not run a replacement
query for any installed analytical statement.

| Control | Values and boundaries | Execution |
| --- | --- | --- |
| A | Original file input, transforms and captured deliveries | One admitted lane for the original execution, full certification |
| B | Same immutable arrays by identity | One lane |
| C | Credited copies with flat primitive or native decimal storage, original boundaries | One lane |
| D | Flat copies over 1,024-row intervals with a short tail | One lane |
| E | Same flat intervals | Four admitted lanes |
| F | Native slices over those intervals, including chunk crossings | Four admitted lanes |

The 1,024-row cut is a development control. The installed runs retain all
original grants and boundaries. A leases the other three lanes to keep
capture synchronous. A and B therefore match on computation lanes.
The test hook accepts only completed inputs of the exact shared aggregate
declaration. B–F run its original program through fresh states under the
same 64 MiB session and validate the held source generation at entry and
exit. They perform no scan, projection, repeat join or public rebind. They
finish into the test comparison sink without issuing another source
certificate. Their publication counters remain zero.

| Input to the frozen consumer | Rows | A–C batches | D–F batches | B–C value preparations | D–F value preparations | E–F remaps |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Primitive grouping, nullable integer totals | 23,846 | 21 | 24 | 21 | 24 | 15 |
| Dictionary grouping, identical integers | 23,846 | 21 | 24 | 21 | 24 | 15 |
| Grouped base and discounted decimals | 23,846 | 17 | 24 | 34 | 48 | 12 |
| Scalar base and discounted decimals | 23,846 | 17 | 24 | 34 | 48 | 0 |
| Two conditional sums after the join | 29,146 | 17 | 29 | 34 | 58 | 6 |

- A to B removes 34 decimal passes and 763,072 bytes of numeric array
  construction in each decimal control. The joined control removes 85
  expression results while preserving 58,292 numeric input visits.
- B and C agree on every recorded aggregate event. The dictionary fixture
  checks that B and F keep the dictionary and that C–E contain flat values.
  Equal counts leave navigation and implementation costs open.
- C to D changes delivery counts. For each decimal control the original
  boundaries give 40,852 valid block contributions and 26 single-value
  additions. The alternate cuts give 40,878 valid block contributions and
  no single-value additions. The existing [block admission](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_decimal_blocks.rs)
  uses the current input length. Short inputs reach individual cell access.
- D to E changes one aggregate state to four, with three ordered merges
  after adoption of the first partial. E and F agree on all 54 counters
  for each shape. This demonstrates convergence with matching consumer
  boundaries while keeping native values in F.

The comparison checks exact output order and values against independent
row arithmetic and the original serialized output. It distinguishes a
single scalar result from a finalized group. The irregular case mixes
empty deliveries, one-row deliveries, a large span and a short final row.
The consumer updates an open state across 36 deliveries. Additional
controls deny conversion credit, cancel before entry and after delivery,
stop the consumer, check generation replacement and recover on the same
prepared owner where valid. The completed-execution count does not advance
on failure. Every fixture drops all retained owners and checks zero live
credit after closing the prepared owner.

## Measurement limits and reproduction

The [54 counters](../../../../shardloom-vortex/src/native_physical_observation.rs)
are available only with `native-plan-observation`. Each worker returns
its local counts with successful completion. The enclosing [scope](../../../../shardloom-vortex/src/native_physical_observation/computation.rs)
restores the calling thread on success, error and unwinding. Counters
saturate at the unsigned 64-bit limit. No recorded value reached it.
The installed [evidence checks](../../../../benchmarks/traditional_analytics/query_surface/evidence.py)
reconcile publication with result rows and batch counts and validate
subsets such as valid block values and successful remappings.

- A blank denotes missing evidence. A zero denotes zero events at the
  named observation point. A specialized path can bypass that point.
- Expression results include leaves and reused outputs. Numeric array
  construction and copied valid value bytes cover the shared numeric
  builders only. They exclude validity, metadata and other allocations.
  Raw cell and location counters cover their named accessors.
- Group and merge mapping bytes accumulate capacity per invocation.
  Partial measure bytes accumulate incoming state capacities at merge,
  excluding the adopted first partial, key table, variable payload and
  unrelated scratch. None of these are peak live bytes or bytes copied.
- The installed reservation high-water mark can include prior requests
  in the same context. Only use it within its observed scope. All four
  separate constrained controls stayed within 32 MiB.
- In held.csv A measures incremental live credit for the retained original
  capture and comparison output above the prepared baseline. B–F measure
  only additional delivery, wrapper and conversion credit above A, before
  consumption. The source segment cache is excluded on both sides.
  Wrapper reservations include the composite and simultaneous slice
  descriptors. Each comparison releases its extra credit before the next.

To reproduce, use the [installed development procedure](../physical-parity-2027-01-01/README.md#how-to-read-the-checks)
with a matching observation-enabled library. The completed table combines
the top-level certificate fields, `completed.counts` and
`completed.computation` from each checked analytical or operator entry.
Run the following command from the repository root for the held table.
The emitted rows carry a shape, A–F identifier, incremental reservation
and the completed computation counters.

```sh
cargo test --locked -p shardloom-vortex \
  --features release-user-surfaces,native-plan-observation \
  --lib -- computation_isolation --nocapture --test-threads=1
```

## Verification

The production sources of the diagnostic build remained unchanged while
the development-only controls were extended. Workspace formatting and
Clippy passed, including release surfaces, private reader and diagnostic
checks. The workspace ran 3,453 tests, the native library ran 5,957
(42 explicitly ignored) and the feature-enabled CLI ran 1,452. The
observation lane passed 40 tests including the six isolation tests.
The matching native Python and CLI passed 173 tests. All 14 output-window
checks and eight evidence tests passed. The evidence tests compare the new
tables with the prior execution record and check B against C and E against F
for each generated input.

The 34 overlapping work and result fields agree with the Series 4 record
for all 112 installed controls. Session pool peaks differ in 75 comparisons.
They include earlier work in the session. The [reservation controls](memory.md)
distinguish allocation and execution boundaries. Comparisons between runs
require equal answers and independently verified ownership. No scored
workloads ran.
