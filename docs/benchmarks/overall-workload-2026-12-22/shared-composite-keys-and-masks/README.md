# Reuse composite group keys, distinct membership and conditional predicates

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop the split trial.** All 444 answers matched. Grouping improved
on all four inputs. The complete 111 Parquet workflows took an extra
118.503 ms. [Short page cutoffs](../shared-short-page-cutoffs/README.md)
remains the reference for the next change.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.507986 | 4.603417 | 4.902397 | 5.020901 |
| Direct Vortex | 7.838324 | 7.963993 | 8.358767 | 8.503787 |
| ORC | 6.394191 | 6.484981 | 6.784705 | 6.895302 |
| Arrow IPC | 3.952632 | 3.980972 | 4.347306 | 4.387709 |

Revision `69cec1adff8028f9021073bf2d7948797fb6e740` compared with
[Short page cutoffs](../shared-short-page-cutoffs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

This trial starts from the retained parent of the
[combined change](../shared-grouped-keys-and-masks/README.md).
Single integer keys kept their prior cutoff, compact positions and
winner selection. The trial removed the extra first-page split and
restricted source position reuse to composite keys. It preserved the
conditional expression, mixed-key merge and integer DISTINCT changes.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Conditional measures | 8 | 417.676 | 353.772 |
| Single integer key with a limit | 16 | 412.243 | 421.260 |
| Text and integer pairs | 16 | 1,022.014 | 856.456 |
| Two integers | 16 | 426.880 | 410.498 |
| Ranked groups | 4 | 162.114 | 168.157 |
| Distinct | 20 | 244.843 | 257.383 |
| All grouping | 100 | 3,548.391 | 3,358.196 |
| All queries | 444 | 22,693.133 | 23,033.362 |

The 16 mixed-key cases and eight conditional cases improved individually.
Twelve of the 16 integer-pair cases improved. Across the four inputs,
the 25 grouping statements saved 190.195 ms. The single-key increase
narrowed from 75.023 ms in the combined trial to 9.017 ms in this one.
These are overlapping subsets. No difference between complete requests
isolates the cost of a single optimization.

The complete engine total rose by 340.229 ms. Standalone joins took
143.2 ms longer and TPC-H took 293.8 ms longer. This pass does not
identify the cause. The decision uses every Parquet workflow, including
the single-key controls.

### Independent checks

A shuffled batch established 2,048 distinct integer groups. A second
batch contained 8,192 rows, including a hot key and the maximum unsigned
integer. Both plans kept the correct seven groups and counted every
contribution. The composite plan used 6,151 original positions from the
second batch. The single-key plan reused none. The memory reservation
returned to zero after both executions.

A second control used two different codes for the same text value in
a dictionary with a null entry. With explicit null placement the
consumer reused all four winning positions. Without placement it left
the decision to ordinary validation. A late better key still won.

All 40 grouping checks and 24 ordering checks passed across four inputs
at one and four workers. The installed package passed 71 checks and
128 independent decimal grouping results matched. The selected native
suite passed 1,862 tests with six ignored. The 102 CLI tests and workspace
suite passed. No CPU study or competitor rerun was performed.
