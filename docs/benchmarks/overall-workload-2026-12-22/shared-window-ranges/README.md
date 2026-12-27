# Share the work of ordering integer window keys

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `09ac587e2`.** All 444 answers passed. Parquet saved
38.847 ms across 111 SQL-to-Arrow calls. ORC saved 36.974 ms and
IPC saved 61.897 ms. Direct Vortex took 4.202 ms longer.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.024786 | 5.991949 | 6.429349 | 6.390502 |
| Direct Vortex | 10.842328 | 10.847347 | 11.354791 | 11.358993 |
| ORC | 8.906733 | 8.870127 | 9.292678 | 9.255703 |
| Arrow IPC | 5.804654 | 5.740369 | 6.189327 | 6.127430 |

Revision `09ac587e2a4ade4431065e7041f05879be1bff5b` compared with
[shared batch reductions](../shared-batch-reductions/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [window operator](../../../../shardloom-vortex/src/local_primitives/native_relational_window_integer_order.rs)
borrows integer keys after type and null checks. For disordered
partitions, workers order bounded runs by partition, order key and
original row number. The final merge preserves the input order of
peers. Frame evaluation and the row positions used for output stay
the same. The grant accounts for the extra storage before workers
start. Small inputs and tight memory budgets keep the existing
permutation.

| Partitioned window | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: |
| Parquet | 38.628 | 12.010 |
| Direct Vortex | 95.662 | 67.961 |
| ORC | 39.925 | 13.684 |
| Arrow IPC | 42.109 | 13.837 |

The [native controls](../../../../shardloom-vortex/src/local_primitive_relational_window_rank_worker_tests.rs)
include null ordering, extreme values, ties that cross worker
boundaries and a denied grant. The [installed controls](../../../../python/tests/native_optimization_breadth_cases.py)
compare five entry points on all four inputs. In the separate
[CPU measurement](../worker-scaling-windows/README.md), the four
window calls used the full operator grants at some point. Whole
workflow CPU utilization remains below target.
