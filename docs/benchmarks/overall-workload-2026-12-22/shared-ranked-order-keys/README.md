# Share exact text and integer order ranks across runs and windows

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `163c23a62`.** All 444 answers passed. The Parquet workflow
saved 3.563 ms. Across the four inputs the engine sum fell by 4.527 ms
and the workflow took 6.996 ms longer. These small differences come
from a single pass. The four ordered DISTINCT reports improved on
every input.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.739865 | 4.734484 | 5.146554 | 5.142991 |
| Direct Vortex | 8.155713 | 8.184762 | 8.681109 | 8.712083 |
| ORC | 6.614432 | 6.610392 | 7.004904 | 7.005877 |
| Arrow IPC | 4.125995 | 4.101840 | 4.520109 | 4.498722 |

Revision `163c23a6206b913153bf03da5b1c67d33a67de4f` compared with
[Filtered payload checks](../shared-filtered-payload-checks/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The full sort and unpartitioned window order can use one integer
per validated row. Each key contributes its rank in order, including
the direction and a distinct NULL position. Text and binary labels
borrow the checked bytes. Independent dictionaries can assign the
same code to different labels or different codes to the same label.
A hash narrows the search. Exact byte equality and lexical order
decide the rank.

A bounded integer domain comes from the same proof as counting sort.
Workers and the run merge compare the completed tuple and settle ties
by original position. The existing comparator keeps ownership when a
label table fills, a domain changes, the product exceeds 64 bits or the
live grant has insufficient room. No partial rank can decide an order.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Ordered DISTINCT groups | 4 | 206.335 | 171.417 |
| High-cardinality and paired grouping | 32 | 871.238 | 852.193 |
| Mixed grouping | 16 | 1,032.759 | 1,030.334 |
| Window ranking | 4 | 83.395 | 84.162 |
| All grouped reports | 100 | 3,631.533 | 3,620.671 |
| All TPC-H queries | 88 | 9,886.250 | 9,874.479 |
| Joins | 96 | 4,973.633 | 4,998.148 |
| Top-K | 36 | 2,022.986 | 2,022.152 |

The ordered DISTINCT row is TPC-H Q16, included in the TPC-H row.
It saved 9.949 ms on Parquet, 7.235 on direct Vortex, 9.031 on ORC
and 8.703 on IPC. The grouping subsets also overlap the family row.
Window ranking rose slightly. The timings describe complete requests.
They cannot assign the changes in unrelated queries to ordering.

The [ordering tests](../../../../shardloom-vortex/src/local_primitives/native_relational_sort_rank_tests.rs)
exercise shifted dictionary slices, duplicated labels, null codes and
values, embedded NUL bytes, binary values, ties, extreme signed keys
and a late refusal of the entire tuple. Separate range and window
tests check worker counts, source ordinals, cancellation and credit
release. An independent 84,167-row fixture checked all output rows
of a full order, a grouped distinct count and a window rank against
a reference sort. All 24 public SQL requests passed across four
inputs at one and four workers.

The [CPU check](../worker-scaling-ranked-order-keys/README.md) used
the same build. Collection for the four Q16 calls consumed fewer CPU
seconds at all three settings. The complete workflow remains below
the utilization target at four and automatic ten.
