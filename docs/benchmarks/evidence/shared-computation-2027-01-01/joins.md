# Series 5E · Join restrictions and direct aggregation

The [5D builds](grouping.md#reproduction-and-checks) assembled every Q05 and Q09
match before aggregation. The new builds pass all 5,813 and 261,393
contributions directly to the shared aggregate on **each** of Parquet,
Vortex, ORC and Arrow IPC. The same caller retains exact equality,
residuals and the original error checks. No file reader, storage encoding,
writer or dependency changed.

[Earlier join work](joins/before.csv) · [Current join work](joins/after.csv) ·
[Groups and input](joins/groups.csv) · [Computation](joins/computation.csv) ·
[Reservations](joins/reservations.csv)

## What reached the aggregate

These are matched rows before grouping. The independent
[contribution check](../../../../benchmarks/traditional_analytics/query_surface/parity_join_rows.py)
counts multiplicities from the input values separately from checking
complete query answers. Q05 requires a common nation on both sides.
Q09 checks both parts of the supply key. The check rejects an incomplete
direct population, a declined source batch or a simultaneous ordinary
join consumer.

| Control | Direct rows in 5D | Direct rows in 5E | Ordinary joined rows in 5E | What the check protects |
| --- | ---: | ---: | ---: | --- |
| Q03 | 25,298 | 25,298 | 0 | Filtered order and customer multiplicities |
| Q05 | 0 | 5,813 | 0 | Regional equality and a composite key |
| Q09 | 0 | 261,393 | 0 | Supplier, part, order and calendar identity |
| Q10 | 93,253 | 93,253 | 0 | Returns in the selected order interval |
| Q18 | 336 | 336 | 0 | All lines belonging to qualifying orders |

The projected consumer continues to decline Q02, Q11, Q17 and Q21 on
measure shape, Q07 and Q08 on source shape and another Q11 binding on
projection shape. All complete through their existing native owners.
Q18 still has a separate 4,881,060-row reduction. An ordinary aggregate
counter of zero on Q05 or Q09 means the matched consumer took its place.
It does not mean that aggregation disappeared.

### Calendar keys and decimal operands

Q09 first failed the grouping-key check in
[the shared page binder](../../../../shardloom-vortex/src/local_primitive_relational_join_measure_page.rs).
The order year is a computed key. The existing typed decimal expression
can already evaluate discounted price less supply cost times quantity.
The page now lends Date32 positions to one unary calendar expression in
either of the first two key slots. It evaluates the function at its
declared projection ordinal and binds the result as a group key only
after all projection checks pass. The [Date32 kernel](../../../../shardloom-core/src/temporal_operations.rs)
uses epoch days directly. Civil-date controls cover signed endpoints,
era boundaries, leap years and 2,048 generated days.

This differs from the [discarded calendar experiment](../../overall-workload-2026-12-22/shared-matched-calendar-groups/README.md)
at `2bf386207`. That experiment supported multiple date slots and
carried dates through joins. The current key reads the validated view
directly and builds only the requested result column. The shared
[expression evaluator](../../../../shardloom-vortex/src/local_primitives/native_relational_expression.rs)
also lends earlier completed results on the same matched page. The bound
output number survives a skipped plain grouping column. The lookup can
only return a value from the completed prefix. Missing slots decline at
binding. Selections and lazy branches keep their own row domains. The earlier
trial remains rejected. General outer joins still use their established
validation and NULL-extension paths.

[Independent installed SQL controls](../../../../python/tests/test_native_carried_key_binding.py)
exercise all four readers. Duplicate orders and dimension rows produce
15 contributions, including pre-epoch, leap-day and NULL dates. Swapping
the key order keeps SUM and AVG direct. MAX uses the ordinary consumer.
A second fixture checks seven matches including duplicate rates and a
NULL bucket. A discounted price supplies two sums. The observed build
must report reuse. A conditional cast protects zero denominators and
selecting the division arm must fail. The Rust [reuse tests](../../../../shardloom-vortex/src/local_primitives/native_relational_expression_reuse_tests.rs)
check alias identity, missing positions, cancellation and credit release.

## Where work moved

| Control | Earlier work | Current work | Outstanding cost |
| --- | --- | --- | --- |
| Q05 | The Vortex ordinary stage with three remaining joins emitted 740,515 rows. The others emitted 7,801. | All four now avoid ordinary stages. Each retains 927,272 build rows and dispatches 275,972 equality probes. | 256,545 directory lookups and 19,427 sealed hash lookups remain on each input. |
| Q09 | 261,418 raw cell requests and 2,613,930 expression-result rows per input. | 25 raw cell requests and 2,091,144 expression-result rows. | All 1,306,965 equality probes and 175 groups remain. The position consumer must locate the original segments. |
| Q18 | Vortex buffered 1,220,000 potential matches before a restriction kept 5,287. | The same selection avoids 1,214,713 coordinate writes. Membership keeps 48 of 5,287 probes. | Vortex still retains 6,101,060 build rows and dispatches 88,332 equality probes. |
| Q19 | Vortex retained 166,000 build rows and dispatched 174,578 equality probes. | A checked dictionary restriction brings both to 5,880 and 6,150, matching the other inputs. | Residual evaluation still delivers exactly 101 rows. Per-delivery label checks and smaller numeric arrays replace some of the earlier work. |
| Q21 | Vortex mapped three restrictions to the probe and dispatched 3,276,016 equality probes. | After sealing, two additional restrictions reach the probe. Each input dispatches 186,453 equality probes and produces 3,409 joined rows. | Vortex retains 601,259 rows versus 593,305 on each other input. |

The [probe owner](../../../../shardloom-vortex/src/local_primitive_relational_join_probe.rs)
checks the exact field origin, including hidden fields. A checked
membership test narrows the 25-row Vortex nation build to five on Q05
and Q02. The [carried key](../../../../shardloom-vortex/src/local_primitives/native_relational_match_carry.rs)
retains the original coordinates through slices and selections. It admits
small bounded domains and charges the retained key and temporary gather.
On Q02 the Vortex build still retains 765,239 rows versus 103,703.
The remaining difference belongs in the later planning review.

On Q19 a held text build lacked the original whole-source filter proof.
[Per-delivery validation](../../../../shardloom-vortex/src/local_primitive_relational_join_build_domains.rs)
requires every relevant text field to have a mapped positive list. It checks
all referenced codes and labels even after an earlier field rejects a row.
It evaluates a label once per domain, up to 256 labels per field, and reports
5,329 label checks across deliveries. A weak selection, an invalid code,
an unknown representation or insufficient optional credit keeps the
ordinary page and its diagnostics. The original residual still checks
each surviving pair.

On Q21 the checked output selects 346 of 8,300 build rows before the
sealed join can lend two probe restrictions. On Q18
[screening positions](../../../../shardloom-vortex/src/local_primitives/native_relational_join_matches.rs)
requires proof of the full applicable build domain and the original probe
validation. A selection cannot substitute for a hidden-value check.
The [output tests](../../../../shardloom-vortex/src/local_primitives/native_relational_join_output_tests.rs)
exercise invalid text and dictionary codes, precision, discarded matches,
preserving joins, cancellation and page boundaries. The
[mixed-input tests](../../../../shardloom-vortex/src/local_primitive_relational_group_domain_tests.rs)
check all eight file and local-batch assignments. Seven build rows narrow
to three and four duplicate pairs survive in order. Distinct owners,
checked file generations and independent cursor use are mandatory. Aliases,
replay, callbacks and changed generations retain their existing obligations.
A cancellation leaves the same prepared execution usable.

### Reading the counters

A mapped filter may lose its proof before forwarding. `probe` records
the initial mapping, `sealed_probe` additional mappings and
`forwarded_probe` the final number passed on. Membership inputs and
survivors also include build-side evaluation. Logical probe rows count
dispatch. A speculative pipeline head, a directory access and a sealed
hash lookup are separate physical events and must not be added to
dispatch. Stage numbers count remaining joins, with eight including
all higher ordinals. Rows within a stage include intermediate matches.
The [observation scope](../../../../shardloom-vortex/src/native_physical_observation/computation.rs)
collects worker deltas without per-row locks. The 5D report predates
separate lookup, build-selection, early-write and search observations.
Their cells stay empty. A measured zero remains `0`.

### Construction and retained memory

The same 5D and 5E controls below each ran once per installation.
Numeric bytes count cumulative value-buffer construction. The peak
columns count bytes simultaneously reserved during that collection,
including owners already live at entry. They exclude process RSS and
untracked allocations. [Session, allocation and execution boundaries](memory.md)
remain separate. Deltas are 5E minus 5D.

| Query | Input | 5D numeric bytes | 5E numeric bytes | Arrays Δ | Row searches Δ | 5D peak bytes | 5E peak bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q05 | Parquet | 5,489,494 | 2,723,322 | -1,263 | -189,581 | 134,212,731 | 135,844,272 |
| Q05 | Vortex | 18,661,592 | 5,124,202 | -4,419 | +320,729 | 124,813,278 | 125,059,749 |
| Q05 | ORC | 4,540,960 | 2,160,544 | -1,074 | -190,852 | 120,276,559 | 121,780,869 |
| Q05 | Arrow IPC | 4,540,940 | 2,160,544 | -1,072 | -190,851 | 124,719,812 | 122,955,370 |
| Q09 | Parquet | 26,738,036 | 16,298,366 | -6,609 | -267,511 | 1,130,040,348 | 1,130,040,348 |
| Q09 | Vortex | 27,260,496 | 21,245,384 | -1,355 | -514,606 | 33,575,783 | 33,519,072 |
| Q09 | ORC | 26,734,392 | 16,280,596 | -6,575 | -267,260 | 62,201,504 | 61,825,266 |
| Q09 | Arrow IPC | 26,692,260 | 16,280,596 | -6,541 | -267,426 | 69,353,375 | 69,951,575 |

Q09 still performs the same number of decimal expression passes.
Eliminating the ordinary joined page removes 261,393 raw cell requests
and 522,786 expression-result rows per input. Q05 requires more row
location searches on Vortex. Fewer value bytes do not guarantee a
lower overlapping reservation.

These totals cover all 22 analytical controls per input. Each peak
comparison concerns a single request. Summing the peaks would obscure
which allocations were live together.

| Input | Numeric bytes Δ | Arrays Δ | Raw cells Δ | Expression rows Δ | Higher peaks | Lower peaks |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | -13,149,418 | -6,693 | -268,446 | -528,599 | 6 | 9 |
| Vortex | -31,121,970 | -23,099 | -268,486 | -4,907,727 | 9 | 12 |
| ORC | -12,777,788 | -6,471 | -268,446 | -528,599 | 14 | 4 |
| Arrow IPC | -12,735,636 | -6,438 | -268,446 | -528,599 | 8 | 8 |

The [Date32 result builder](../../../../shardloom-vortex/src/local_primitives/native_relational_expression.rs)
trades 4,784 raw cell requests for 38,272 bytes of typed values on Q07
and 2,269 for 18,152 bytes on Q08. Both add one array per joined batch
on every input. On Q19 Vortex still builds
more, smaller arrays. Q12 still handles 25,199 joined rows across
117–597 deliveries and Q17 still performs 2,364–2,365 aggregate
invocations including its 412 joined rows. These remain 5G controls.
Record changed access and allocation counts alongside direct row
coverage. None of these counts measures elapsed time.

The separate `wide_top` operator control made 219 more row searches on
IPC and 228 more on ORC, and 269 fewer on Parquet. Its IPC value buffers
grew by 2,838 cumulative bytes. Vortex was unchanged on both counts.
This control has no join. Its observed changes cannot be attributed to
the direct join consumer. Keep it in the 5G ordering review.

## Legal alternatives in the production binder

The [existing product binder](../../../../shardloom-vortex/src/local_primitive_relational_cross_bind.rs)
keeps its connected order as a candidate. The [bounded search](../../../../shardloom-vortex/src/local_primitive_relational_product_order.rs)
requires commutative demand, complete nonempty integer leaves, a tree
with a single equality key per edge and one infallible literal comparison.
It accepts an exact non-null count and integer bounds for the filtered
field, and complete counts for the remaining inputs. These facts come
from the held owners during binding. It does no additional scan.

The search treats the overlap of the predicate with the integer interval
as a uniform-density estimate rounded up. It requires a nonempty estimate
of at most one quarter of that leaf. A key domain with more non-null rows
than possible distinct values disqualifies the estimate. Other domains
can still contain duplicates. Every match gets the original equality
and residual checks.

For three through six inputs it examines the connected permutations.
For seven through twelve it completes one connected order per root by
smallest estimated build bytes, then input ordinal. Larger products and
unproved cases retain the existing decision. The relative score adds
build rows, build bytes rounded up to eight-byte words and estimated
probe inputs. The width includes the projected integer payload, nullable
fields, a hash and two coordinates. The next probe estimate uses the
smaller input population. A lower score must also fit the available
pool snapshot and use no more estimated build bytes than the existing
order. Actual reservations still govern execution. Ties preserve the
original order.

| Independent control | Original build rows | Selected estimate | Retained rows | Estimated probes | Actual probes |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Prepared Rust product](../../../../shardloom-vortex/src/local_primitive_relational_product_tests.rs), 4 of 4,096 qualifying | 640 | 132 | 132 | 516 | 8 |
| [Installed SQL product](../../../../python/tests/test_native_carried_key_binding.py), 4 of 256 qualifying | 128 | 36 | 36 | 100 | 8 |

Each selective example considered four connected orders. In Rust the
512-row input becomes the probe root and four survivors of the largest
input join the 128-row build. The probe estimate misses the reduction
from subsequent runtime restrictions. Removing the filter bounds, making
the filter broad, imposing order or proving unavoidable duplication
preserves the original strategy. [Search tests](../../../../shardloom-vortex/src/local_primitive_relational_product_order_tests.rs)
check ties, counts through twelve inputs, cancellation, pressure, overflow
and extrema. The SQL fixture tests two orientations, a broad range and
no filter on four homogeneous and three mixed assignments. The filtered
Vortex field supplies the bound in this fixture. A Parquet or ORC
dimension supplies a complete row count. The IPC dimension lacks that
fact at the binding point. These are constraints on the evidence available
to the same planner.

[Zhao et al. at SIGMOD 2025](https://doi.org/10.1145/3725283) study
two-way predicate transfer and join ordering for acyclic graphs. The
[authors' algorithms](https://people.iiis.tsinghua.edu.cn/~huanchen/publications/rpt-sigmod25.pdf)
build a transfer schedule across the graph. Here a completed selection
can travel back to earlier probes through a proven equality using an
existing sealed owner. No new general input pass is available for a
second traversal. The measured scope is narrower. There is no claim of
join-order robustness. [6A–6C](../../../architecture/engine-to-production-roadmap-2027-01-01.md#6-cost-aware-and-adaptive-planning)
own distinct counts, skew, correlated filters, fanout, downstream
ordering and grouping costs, and comparison against actual populations.

## Scope of the 8E review

The [31 earlier experiments](retrials.md) retain their recorded
dispositions. This change touches the same shared owners as the
[13 join trials](retrials.md#join-positions-filters-and-build-state).
The matched page and carried keys affect the cost of handoff, gathers,
repeated measures, extrema, group identity, sliced keys and ordered
boundaries. Build proofs and mask propagation affect two-sided
selection, validated domains, parent lookup, ordered directories and
single-region build work. Those proposals still need to identify work
left **after** these changes. Conditional measures, grouped DISTINCT
and ordered probe masks likewise need their own controls. 8E must test
a materially different mechanism against the strongest comparable
earlier implementation while protecting the leading input. This series
does not rerun the rejected binaries.

## Reproduction and checks

Both wheels used the same clean revision
`60506b4a89a274f57418954c63d6e3a20807af2f` and the
[5D installation procedure](grouping.md#reproduction-and-checks).
The diagnostic installation enables `native-plan-observation`. The ordinary
one omits it. Each CLI and extension matched the staged file, the binary
inside the wheel and the installed copy. SHA-256 digests follow.

| Artifact | Diagnostic | Ordinary |
| --- | --- | --- |
| Native extension | `af81b8624ba6be8e13970350a40bc70451af4cfa75edd935540779c67f21cb7f` | `9015818330709434991b681890884251226659608b03ebdad94c1b999f59b034` |
| CLI | `a4d22fd4a3fb4045873efb72ff3617ab98088025b79f695f90173081950821bb` | `6c2188339c49b0bc5042a6ae0f740182f3c88ebc6c523c5191eed1fd211c382e` |
| Wheel | `2c8b6564898fd76b0e3e8be41a4b08c1c780227dc93ddae9326134f4975fc5dc` | `eab6928ec65fb9d4b23eb02320c285844edf65b818727ee064c834a715be8afc` |

Use the same requests, independent answers, input generations and fixtures
for [physical parity](../../../../benchmarks/traditional_analytics/query_surface/physical_parity.py)
on both installations. Each passed 88 analytical, 28 operator, 32 arithmetic
and 72 grouping controls. The ordinary installation also passed 280
ranking controls. The diagnostic installation passed six collection
isolation controls. The installed Python suites passed 194 diagnostic
and 120 distinct ordinary tests (122 passes across five suites, including
two overlapping cases). The harness passed 99 checks.

The workspace passed 3,454 tests, the release-feature native suite
passed 6,021 with 42 ignored, the CLI passed 1,452 and the focused
observation suite passed 293. These suites overlap. Formatting, the
workspace, reader, observation and release Clippy checks with warnings
denied and 37 repository checks passed.

Run the [archive](../../../../benchmarks/traditional_analytics/query_surface/physical_archive.py)
once per revision using its own raw reports. For 5D only, add
`--prior-grouping`. That flag rejects an unrecognized historical library.
The 5D computation, grouping and memory exports reproduced the
[committed tables](grouping.md#reproduction-and-checks) byte for byte.
The files `joins/before.csv` and `joins/after.csv` are the two `joins.csv`
exports. The other three files in `joins/` come from the 5E export.
Use an absent output directory on every invocation.

```sh
python benchmarks/traditional_analytics/query_surface/physical_archive.py \
  --all "$QUERIES" --ops "$OPERATORS" --inputs "$INPUTS" --group "$GROUPS_FILE" \
  --memory "$RESERVATIONS" --ordinary "$QUERIES2" "$OPERATORS2" "$INPUTS2" "$GROUPS2" \
  --out "$NEW_DIRECTORY"
python -m unittest discover -s python/tests -p test_grouped_execution_evidence.py
python -m unittest discover -s python/tests -p test_join_execution_evidence.py
```

Two earlier diagnostic revisions stopped at Q05. The first changed
the expected stage populations and the second lost direct Vortex
contributions after filtering. The final checks require all matched
rows on each input and use the original coordinates for selected keys.
The failed checks remain separate from the successful controls.
No external engine executed a request or supplied a fallback.

[G248](../../overall-workload-2026-12-22/shared-validated-probe-positions/README.md)
records the one authorized informational pass on the ordinary build.
G223 retains performance acceptance and G246 remains the architectural
comparison. Timing and profiling require separate authorization.
