# Reset the comparison after shared ownership changes

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Use this build as a correctness control.** The comparison spans release,
session and resource changes. The older control predates the required
checks for deadline and cancellation during session admission, and typed
memory denials across stateful operators. The generated workflow decision
remains **drop**. This observation cannot isolate the cost of any one fix.
It records the starting state for evaluating later optimizations without
undoing correctness changes.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.161700 | 10.737499 | 10.555496 | 11.157397 |
| Direct Vortex | 18.798975 | 19.334903 | 19.313728 | 19.873012 |
| ORC | 14.508988 | 15.043819 | 14.892183 | 15.443864 |
| Arrow IPC | 9.659888 | 11.000455 | 10.044028 | 11.487483 |

Revision `d1371148e9a534297495fe7f63249067f50b01c5` compared with
[shared witness index](../shared-witness-index/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The session and state checks affect shared execution. The Parquet
workflow was 601.902 ms longer than the earlier observation. The comparison
does not grant performance credit. The [next join experiment](../validated-join-extrema/README.md)
and [compact total change](../compact-grouped-totals/README.md) both use
this build as their parent. The former lost and the latter qualified.

On the independent 4,881,060-row input the Q02 control used 273,075
build keys for Parquet, ORC and IPC and 273,095 for Vortex. The direct
join reduction consumed zero rows. Q18's peak reservation on Parquet
was 687,435,109 bytes. These controls measure the work done on the
separate input. The scored fixture has a different row count.
