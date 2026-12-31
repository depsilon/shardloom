# Intersect ordered decimal filter segments in one native mask

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 33.670 ms against G223. Engine time across the four inputs
fell by 7.037 ms. G223 remains the four-input reference.
One observation per request cannot establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 3.972711 | 4.341663 | 4.375333 |
| Direct Vortex | 6.920638 | 6.869328 | 7.437812 | 7.396643 |
| ORC | 5.356318 | 5.375859 | 5.742514 | 5.762556 |
| Arrow IPC | 3.400636 | 3.395698 | 3.787801 | 3.797174 |

Revision `5fac3ba636c6afc209fada6a20c36def123e8b16` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The original filter compiler kept a second fallible decimal owner out of
a comparison program. The expression evaluator therefore produced a
Boolean for each prepared child and combined them afterwards. This
trial reuses the existing child programs in their original order.
Each child binds its own owners, checks all required rows and intersects
its TRUE bits with one allocator-backed selection. An empty intersection
cannot suppress a later error. The same single-column interval check
also applies to a standalone filter. Projected Booleans still carry
TRUE, FALSE and NULL independently.

For a pair of exactly aligned bounds, the checked interval evaluator
borrows the typed buffer once per batch. It validates each live
coefficient once for both comparisons. Disjunctions cannot be split,
and an incompatible bound keeps the ordinary comparison. The outer
conjunction requires at least two decimal owners, a bounded list of
prepared children and compatible nullability. Floating-point checks,
reused projections and lazy arms keep their original boundaries.

### Where work changed

A separate diagnostic ran Q01, Q06, Q14 and Q19 on the independent
fixture before and after the change. Only Q06 reached this three-part
conjunction. On 2,384 batches every row was non-null. The date bounds
came first, the two discount bounds second and the quantity comparison
last. Of 4,881,060 input rows, 92,903 survived. The two decimal inputs
had signed 128-bit coefficients. All four answers matched.

| Derived from the observed non-null batches and compiled operations | Prior | Trial |
| --- | ---: | ---: |
| Coefficient visits for both decimal fields | 14,643,180 | 9,762,120 |
| Logical 64-row decimal blocks, including partial tails | 228,801 | 152,534 |
| Packed Boolean or selection result buffers | 11,920 | 2,384 |
| Logical result bytes across all batches | 3,050,665 | 610,133 |

The prior expression has three Boolean children and two AND outputs.
Each spans the same batch. Logical bytes exclude allocator overhead,
temporary validity and downstream work. These are counts derived from
the expressions. They do not measure live memory or decoder savings. The diagnostic preceded the final adjustment
to borrow each decimal column once across all words in its batch and
the required-NULL guard. Only the ordinary build entered scoring.

The scored Q06 engine clock fell by 10.803 ms on Parquet, 0.987 ms on
direct Vortex, 10.572 ms on ORC and 9.378 ms on IPC. Other Parquet
TPC-H calls rose by 6.857 ms and the 89 remaining calls rose by
33.617 ms in the engine. The 111-call workflow lost despite the
consistent direction on Q06. These whole-query differences cannot
identify a specific regression in another operator.

### Independent controls

The installed parent and child matched the integer reference and one
another on all 384 calls. Each used one or four workers with a 64 MiB
grant on ordered, shuffled, dense, sparse, empty-result or NULL-rich
data. The eight cases covered a mixed conjunction, two ordered decimal
fields, reversed terms, a paired interval, an inexact scale, a
disjunction, projected nullable truth values and a selected CASE arm.
No call attempted fallback or invoked another engine. Peak grants
fell on 97 calls, rose on 37 and tied on 250. The maximum was 8,539,844
bytes in both builds. The largest increase was 250,260 bytes on the
shuffled four-worker two-field control. These peaks include concurrent
source and consumer allocations.

The 43 focused native tests included invalid precision in an earlier
field at row 100 before an out-of-range coefficient in a second field
at row 2, hidden invalid storage, late errors after empty selections,
reversed operands, scale alignment, contradictory bounds, nullable
Boolean results, selected CASE branches, shifted slices, partial
words, cancellation, denied allocation and release of retained credit.
The feature run passed 2,057 tests with six ignored. The workspace
passed 3,453 tests and the CLI passed 66 targeted tests. All 37
repository checks, 59 installed public checks and four input preflights
passed. CPU studies and rival reruns remain outside this comparison.

### Parquet workflow by disjoint request set

| Requests | Prior engine, ms | Trial engine, ms | Prior SQL through Arrow, ms | Trial SQL through Arrow, ms |
| --- | ---: | ---: | ---: | ---: |
| Q06 | 62.982 | 52.179 | 63.874 | 53.082 |
| Other TPC-H | 1443.985 | 1450.842 | 1521.023 | 1529.511 |
| Other 89 | 2436.073 | 2469.690 | 2756.765 | 2792.739 |
| All 111 | 3943.040 | 3972.711 | 4341.663 | 4375.333 |

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Ordered filter | 4 | 300.647 | 268.906 |
| Branch controls | 8 | 751.095 | 741.558 |
| Other pricing | 36 | 4,022.502 | 4,020.760 |
| Constant and mixed filters | 40 | 632.015 | 634.295 |
| Two grouped star joins | 8 | 469.909 | 473.395 |
| Two fanout joins | 8 | 513.420 | 499.636 |
| Wide reads | 16 | 432.260 | 433.981 |
| Wide payloads | 12 | 918.025 | 921.235 |
| Joins | 96 | 3,970.637 | 3,983.993 |
| TPC-H | 88 | 7,420.179 | 7,384.508 |
| Grouping | 100 | 3,576.784 | 3,592.388 |
| Top-K | 36 | 1,995.550 | 1,994.548 |
| Lookups | 36 | 1,081.154 | 1,075.988 |
| Filters | 40 | 632.015 | 634.295 |
| Distinct | 20 | 245.647 | 245.826 |
| Sets | 8 | 184.040 | 184.538 |
| Windows | 4 | 82.367 | 83.530 |
| All queries | 444 | 19,620.632 | 19,613.596 |
