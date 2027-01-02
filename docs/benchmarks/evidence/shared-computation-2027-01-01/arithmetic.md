# Series 5C arithmetic and aggregate consumers

The same release source at `68f0fb9c1dfee6bc41cffe34a10fcd19f1815136`
produced two wheels. The observed build identifies completed work. The
ordinary build verifies independent answers without diagnostic counters.
The [informational timing observation](../../overall-workload-2026-12-22/shared-arithmetic-consumers/README.md)
uses only the ordinary build. Kernel eligibility depends on bound operands,
semantics, ownership and demand. No adapter, decoder, writer, storage
encoding, dependency or scheduler changed.

## Which values survive

| Consumer | Decision at the shared execution owner | End of lifetime |
| --- | --- | --- |
| Public projection or later column consumer | Keep the result in the credited array builder. [Projection binding](../../../../shardloom-vortex/src/local_primitives/native_relational_expression_reuse.rs) matches previously completed expressions in the same domain after narrowing. | Last reference to that output, including any retained alias. |
| Both sides of an arithmetic instruction | The [numeric compiler](../../../../shardloom-vortex/src/local_primitives/native_relational_expression_chunk.rs) emits an equivalent non-leaf child once. The parent reads its live register and validity twice. | Parent instruction. An unequal type, operand, operation, signed zero or demand keeps separate execution. |
| Literal or boolean selection | Preserve bound literal and existing mask or branch evaluation. A narrower demand cannot publish a complete-domain result. | Expression or selected branch. A skipped branch has no work to release. |
| Adjustment used immediately by a decimal multiplication | [Bound decimal arithmetic](../../../../shardloom-vortex/src/local_primitives/native_relational_expression_decimal.rs) restores the right child's values into a tile, then consumes it in the product builder. | The earlier of the end of the tile and failure. No child array escapes. |
| One final scalar SUM or AVG | The [terminal project](../../../../shardloom-vortex/src/local_primitive_relational_transform.rs) or [admitted scan worker](../../../../shardloom-vortex/src/local_primitive_relational_scan_parallel.rs) feeds the checked pair to [decimal block reduction](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_decimal_blocks.rs). | Merge the private total only after a complete successful delivery. |
| Other measures, including recurring SUM and AVG inputs | Keep the [5B binding and last-use rules](inputs.md#preparing-a-recurring-value). | Last compatible measure, or earlier on refusal, cancellation or failure. |

The existing expression program slot contains either a numeric program or
checked decimal metadata. It holds no live source buffers. The numeric
limits remain eight columns, eight registers, 32 operations and 256 rows.
A nullable repeated difference feeding a product took seven instructions
in the original compiler and takes four now. This counts operations in a bound
program. CPU profiling remains paused. Comparisons, masks, conditionals
and multiple outputs keep their existing owners and short-circuit rules.
The shared result of an earlier projection can still feed a later product.
There is no eager cross-branch evaluation or query-global cache.

The pinned Vortex array APIs already supply typed coefficient buffers,
scalar values, validity and the host allocator. ShardLoom owns SQL
precision, input validation, selection, cancellation and deterministic
ordering. The decimal binder computes scale alignment and proves a product
fits i128 only if the sum of the **original** precisions is at most 38.
Both operands must still pass validation. A capped output precision alone
cannot prove that multiplication is safe. Unproved arithmetic keeps
checked operations and the original wider diagnostic path. Ineligible
physical buffers retain checked logical access.

## Work removed and work retained

The [historical 116 controls](computation-v2.csv) and
[32 additional baseline controls](arithmetic-before.csv) use the same
5B diagnostic library. The [current 148 controls](computation-v3.csv)
contain 74 counters apiece. The earlier schema has 72. Its two absent
counters are unavailable. The comparison holds the independent fixtures,
answers, row order, logical types and grants fixed. It covers 22 analytical,
seven operator and eight arithmetic cases per input. The
[archive assertions](../../../../python/tests/test_query_surface_evidence.py)
check all four readers and the complete counter schema.

| Control | What the consumer actually did on each input |
| --- | --- |
| Q01 | All 4,812,139 selected rows contributed to four groups. The two literal adjustments used 9,624,278 tile positions. The discounted price remained a completed projection for its own SUM and for the charge. All 19,248,556 decimal arithmetic rows and 33,684,973 decimal block rows remain. |
| Q06 | All 92,903 qualifying products went directly into the existing scalar total. No aggregate value preparation remained. There was still one checked product per qualifying row. |
| Q12 | All 25,199 joined rows kept the conditional execution path. No decimal tiles or direct decimal contributions were recorded. |
| Q14 | 72,324 adjustments moved into tiles, preserving 144,649 decimal arithmetic rows. Selected and complete-domain work stayed separate. |
| Q17 and `volume_by_day` | No direct decimal transfer or tiled adjustment. The first still needs its short grouped deliveries and the second exercises the established non-decimal path. |
| `groups` and `conditional` | Three groups and 43,716 tiled row positions in the grouped case. The conditional case used 32,787 row positions across the full and selected demands. |
| `product` and `repeated_product` | 21,858 direct rows removed all 13 product arrays and 349,728 value bytes in the single-use case. A second consumer retained the product and reused it 13 times, with zero direct rows. |
| `entry` and `reverse_entry` | Both generated layouts tiled 3,279 positions. Empty selections constructed no decimal results. |

| Parquet control | Decimal passes before → after | Numeric arrays before → after | Numeric value bytes before → after |
| --- | ---: | ---: | ---: |
| Q01 | 9,536 → 4,768 | 9,542 → 4,774 | 307,976,968 → 153,988,520 |
| Q06 | 2,384 → 2,384 | 4,768 → 2,384 | 1,672,254 → 185,806 |
| Q12 | 0 → 0 | 2,760 → 2,760 | 3,110,694 → 3,110,694 |
| Q14 | 2,405 → 1,203 | 5,410 → 4,208 | 2,933,764 → 1,776,580 |

On Q01 Parquet, direct Vortex and IPC each delivered 2,384 batches. ORC
delivered 2,386 and went from 9,544 to 4,772 passes. Each delivery keeps
two aggregate column reuses and three expression output reuses. Decimal
operand loads fell from 28,872,834 to 19,248,556 on every input. Expression
result rows fell from 62,557,807 to 52,933,529. The two factors each lost
one physical array per delivery. The discounted price and charge each
still require one. Other numeric output accounts for the remaining 72
value bytes.

The 14 tiled controls and two direct reductions per provider avoided
one 16-byte output coefficient per displaced row. The identified changes
sum to 167,534,592 cumulative value bytes per provider. On Parquet the
separate `wide_top` control constructed 312 more value bytes and its
position search counts also changed. It executed neither specialization.
Keep that difference in the archive. No timing attribution follows from
these counts. The [154 memory records](arithmetic-reservations.csv) use
the [8A boundaries](memory.md). A construction total is independent of
the peak live grant, retained output and process RSS.

## Independent arithmetic controls

The [seven-stage source control](../../../../shardloom-vortex/src/local_primitive_relational_computation_expression_tests.rs)
begins before projection. It checks complete values and final ownership
for 23,846 selected rows and 12 groups. [Paired stage records](arithmetic-stages.csv)
show unchanged work through stage five. Stage six cuts decimal passes
from 34 to 17. Stage seven retains 95,384 arithmetic rows, 85 completed
output reuses and independent totals, with 68 → 34 passes, 86 → 52
numeric arrays and 1,716,936 → 953,864 value bytes. The
[generated installed controls](../../../../benchmarks/traditional_analytics/query_surface/computation_values.py)
independently compute expected values as scaled integers before creating
source arrays.

This differs from the [rejected same-row composition](../../overall-workload-2026-12-22/shared-composed-decimal-arithmetic/README.md).
The new path binds type decisions once and handles only
`decimal × (literal ± field)` and `decimal × (field ± literal)` with a
single-use right child. A completed right child keeps priority. Each worker
uses a 256-entry coefficient tile and a 256-bit validity mask, 4,128 bytes
of fixed stack storage, after child evaluation. On a parent error it
checks the remaining child suffix in order before reporting the parent
failure. This preserves expression-major precedence across tile boundaries.
The [malformed, nullable, wide and sliced controls](../../../../shardloom-vortex/src/local_primitives/native_relational_expression_product_tests.rs)
exercise both operand orders, late errors and completed child reuse.

Direct reduction admits one terminal binary addition, subtraction or
multiplication over decimal columns. Grouping, another consumer, a measure
filter, DISTINCT, casts, branches or an unproved source keep the ordinary
native projection. No accumulator sharing, narrower private decimal buffer
or forced full-batch conversion is introduced. The
[pressure and retry test](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_input_tests.rs)
checks a late invalid coefficient beside a NULL, cancellation, an unchanged
total after failure and success with 32 KiB of free credit when the
intermediate would not fit. Input and result grants remain live for their
original obligations.

## Build and replay


The diagnostic wheel enables `shardloom-vortex/native-plan-observation`
alongside `shardloom-cli/release-user-surfaces` and
`shardloom-python/python-native`. The ordinary release omits the observation
feature. Each installed library matched its build receipt and each run
identified the intended library. SHA-256 values are recorded below.

| Artifact | Diagnostic | Ordinary |
| --- | --- | --- |
| Native library | `25be72101f85c85899ad87f10ab14916155780043a5f2eae15e0ec7f698d56c0` | `4b45cd46d7e7ddfb6d2399e05459ba8e0e16ba64e294b34644ebd860e63bf634` |
| CLI | `90e851084061f9289df2063978fab7f5a25b3cb76fa146694875248bff83954a` | `4d796e0ee485dad6c80a7724f5840fe175cb989a5086c2e84fe9b9225c03845a` |
| Wheel | `029b712624b3a8e498c49d5a58788fe18f6377e42c38cf3558393847889919ad` | `db0a10189f15b13b31f55c6887bb8f956cb1005bc3cfc273151e7d8a84fe985a` |

Use the [existing analytical procedure](README.md#measurement-limits-and-reproduction)
for each build, then run the same
[installed driver](../../../../benchmarks/traditional_analytics/query_surface/physical_parity.py)
with `--operators` and `--computation` separately. Each invocation needs
`--library "$LIBRARY"` and a fresh `--out "$NEW_OUTPUT"`. Pass
`--observed` only on the diagnostic build. Repeat the
[reservation checks](memory.md#reproduction) there. The four generated
arithmetic controls use one four-worker context per input, and the four
shuffled controls share a separate single-worker context per input. The
recorded allocation sequences preserve that distinction.

At the measured source revision, formatting and workspace Clippy passed.
The workspace reported 3,454 passing tests. The native suite reported
5,993 passed and 42 ignored. The CLI suite reported 1,452 passed.
The diagnostic installation passed 189 Python tests. The ordinary wheel
passed 119 public surface tests, plus 280 ranked controls. Both passed
all 148 independent controls. The ordinary wheel emitted no completed
diagnostic counters. No execution used an external engine.

## Scope of acceptance

Keep the shared bindings and kernels for the documented computational
reductions and semantics. These checks establish neither an elapsed-time
improvement nor general expression fusion. Multi-consumer output arrays,
order-sensitive branches, unsupported operand shapes and multiple aggregate
measures retain their existing execution. [5D](grouping.md) follows the
same consumers across deliveries. Series 5E covers validated multi-input
arithmetic. The sole post-verification
timing observation carries no performance decision.
