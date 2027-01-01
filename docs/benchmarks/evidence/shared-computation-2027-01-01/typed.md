# Series 5B · Grouping and decimal access across deliveries

**Decision.** Retain both changes as shared computation. The bound order,
actual validity, representation and live grant determine what the operator
can consume. No adapter, decoder, public API or benchmark policy changed.
The controls below are untimed. [5A](README.md) remains the baseline.

## Ordered integer groups

For a single integer key and a single COUNT, the
[binder](../../../../shardloom-vortex/src/local_primitive_relational_transform_bind.rs)
proves that the next sort establishes a total order on that key. This
permits the [group owner](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_partial.rs)
to add sorted weights. Without that proof, first-seen group order stays
observable. A nullable counted argument still requires its own validity
semantics. COUNT(*) does not impose that requirement on the key.

The native file planner used to absorb the aggregate even after this proof
had been established. The [file plan](../../../../shardloom-vortex/src/local_primitive_relational_provider_plan.rs)
now preserves the shared aggregate above the native scan for that binding.
The scan keeps its own projection and pruning. Standalone file operations,
including explicit spill, retain their original constraints. A potentially
nullable group key can now qualify on the resolved mask of the current
delivery. The next delivery must prove its own domain. A delivery with a NULL key
uses the existing group table without committing a weighted partial. A
later all-valid delivery can add weights to the same groups.

The installed [control](../../../../benchmarks/traditional_analytics/query_surface/parity_values.py)
binds 32,769 generated rows, 365 keys, four lanes and 256 MiB. The
[driver](../../../../benchmarks/traditional_analytics/query_surface/physical_parity.py)
checks every group against the independent range count, reconciles weighted
and ordinary inputs, and requires actual partial execution. One source row
can contribute to exactly one of these populations.

| Input | Partial input rows in 5A build | Partial input rows now | Ordinary rows now | Weighted batches | Partial groups | States |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 32,768 | 32,768 | 1 | 8 | 2,920 | 4 |
| Direct Vortex | 0 | 32,768 | 1 | 7 | 2,555 | 4 |
| ORC | 0 | 32,768 | 1 | 4 | 1,460 | 1 |
| IPC | 32,768 | 32,768 | 1 | 8 | 2,920 | 4 |

Before the change the Vortex file operation reported five numeric accessor
calls over all 32,769 rows. ORC delivered 32,769 ordinary updates through
the shared aggregate. The same installed control ran before and after using
independently generated data. All four now report 365 finalized groups,
zero partial capacity denials and a cumulative pair capacity of 524,288
bytes each. Different packet sizes and independent work units still change
how often each key is counted before merging. An ORC stripe need not split
into four independent readers to use this aggregate.

The [native and one-shot controls](../../../../shardloom-vortex/src/local_primitive_relational_computation_day_tests.rs)
exercise a native file with one and four lanes and one producer over 2,048
values delivered in one batch, eight uneven fragments or 65 fragments.
The producer completes once. There is one aggregate state and at most one
retained input batch. Unique tiles have no duplicate weights to combine.
Small inputs and unique tiles update the same state in source order. The
driver also injects a late failure, checks release and runs again.

### Dictionary ownership

The [resident dictionary](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_integer_blocks.rs)
resolves the visible interval through outer slices and sliced code children
before either signed aggregation or ordered grouping. Original integer
widths, masks, bounds, labels and owners stay together. Each dictionary is
local to its delivery. Referenced codes are checked, and equal label values
from distinct slots coalesce. Invalid neighboring codes outside a slice and
unreferenced extrema do not contribute.

[Numeric partials](../../../../shardloom-vortex/src/local_primitives/numeric_count_partial.rs)
share one leased counter vector and one leased vector of referenced pairs
with the existing [chunk workers](../../../../shardloom-vortex/src/local_primitives/aggregate_count_workers.rs).
The extra vector of weighted pairs is gone. The initial reservation bounds
one counter and one pair per label. The histogram and unassigned credit
expire before group updates. Only the referenced pair capacity survives
during the merge. The reduced key array and group state have separate
existing owners. An overlapping source buffer retains its original lease.

In the [changing dictionary test](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_dictionary_tests.rs)
a single 32,789-row delivery has 367 physical labels, 366 referenced slots
and 365 logical groups. The scratch bound is 8,808 bytes, including 2,936
counter bytes. The 366 referenced pairs retain 5,856 bytes compared with
524,624 bytes of capacity for one pair per input row. These capacities exclude the rest of
process memory. A sparse slice whose full dictionary
would require more credit than the ordinary partial uses the existing
selected preparation. A denied optional allocation leaves the group table
untouched. Invalid codes after commitment propagate without restarting
the producer.

## Decimal groups and scalars

The [decimal reducer](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_decimal_blocks.rs)
binds the existing host buffer, declared precision, scale and validity once
per measure and delivery. Its typed access spans small tails and ordered
updates for large group populations or potentially widening arithmetic.
The checked block bound, four arithmetic lanes, eight stack groups and
1,024-row cancellation boundary are unchanged. If a coefficient can widen
a total, the valid prefix commits once and the same coefficient enters
ordered arithmetic. An invalid coefficient preserves the first diagnostic.
No payload concatenation, wider copies or new long-lived buffers are needed.

[Held results](typed-held.csv) repeat the [30 original controls](held.csv).
For both the grouped and scalar generated inputs, 23,846 surviving rows
feed two measures. Controls A through C retain 17 deliveries. A tail of
15 rows previously caused 30 logical cell requests and 26 sequential
additions. The typed block coverage changed from 47,662 to 47,692 rows and
from 40,852 to 40,878 valid values. Bounded merges increased from 256 to
264 for the four groups and from 64 to 66 for the scalar. Controls D
through F already covered the complete population across 24 deliveries.
The other three input families and all per-control retained capture bytes
were unchanged. Capture bytes exclude the original source and measure
incremental reservations at the retained boundary.

## Installed execution and verification

The [installed counts](typed-installed.csv) cover the day control and eight
analytical and operator controls used in the surrounding packages. The
column `execution_resource_observed_native_peak_reserved_bytes` measures
the session pool's lifetime peak. A later query can inherit it. The
[allocation and collection controls](memory.md) preserve the original
values and separate the two scopes. The field
`count_partial_partial_capacity_bytes` sums admitted pair capacities and
excludes temporary counters and physical source owners.

The observation-enabled release wheel at `5e0bfe6c8` passed 88 analytical
checks and 28 generated operator checks. The four runs of the new day
control are additional to the 112 original comparisons. On those 112 the
output rows, direct match contributions, ordinary join rows, aggregate
value rows and finalized groups all reconcile to 5A. Q01 still processes
4,812,139 rows on each provider, covering all 33,684,973 decimal measure
rows with bounded partials. Four decimal expression passes per delivery
remain. This is the independent input to 5C. Q03 retains the established
direct match consumer, including its 25,298 ordered contributions.

Reproduce the installed checks with the [5A procedure](README.md#measurement-limits-and-reproduction)
and the updated `--operators` selector. For the held CSV, use the same
single-threaded `computation_tests::` capture. Additional Rust selectors
are `count_partial::tests::`, `numeric_count_partial::tests::`,
`aggregate_count_workers::tests::`, `count_partial_tests::`,
`aggregate::decimal_blocks::`, `provider_tests::` and `encoded_integer_`.
All 210 selected Rust tests passed with release surfaces and observation
enabled. Refusals, cancellation, denied scratch, malformed late codes,
ordered overflow and post-failure reuse are covered by the focused tests.

- Native extension SHA-256 `692c1d299c154e0d70dbaa6e16d2110776a7d22352b46bca7fabeaf8e9a5681d`
- CLI SHA-256 `f30afc7739aa45b816b5c4847efbedd334a02d87fc132068a7dbdeed80761e27`
- Installed wheel SHA-256 `a4e3c7b47e3e95b5d4b191e50569bb413df763b9345ebdbada1558b4264abca1`

Workspace formatting, workspace and release-surface Clippy passed. The
workspace suite passed 3,453 tests, the native CI profile passed 5,965
with 42 ignored, and the CLI selections passed 1,452. The macOS linker
reported its compact unwind table size warning for the debug CLI.

No timing or profiling was run. `fallback_attempted=false`,
`external_engine_invoked=false`, `claim_gate_status=not_claim_grade`.
