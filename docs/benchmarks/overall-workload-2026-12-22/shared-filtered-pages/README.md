# Size filtered reader pages from the granted workers and bound physical fields

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `30de193e8` under the Parquet decision rule.** All 444
answers passed. The 111 Parquet workflows took 15.942 ms less and the
total across four inputs fell by 71.885 ms. The larger pages did not
recover the time lost on direct Vortex filters.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.412360 | 5.398317 | 5.817975 | 5.802033 |
| Direct Vortex | 9.670848 | 9.591262 | 10.196456 | 10.112623 |
| ORC | 7.629563 | 7.622595 | 8.020111 | 8.016354 |
| Arrow IPC | 4.979348 | 5.016236 | 5.378203 | 5.409851 |

Revision `30de193e8c31388e7d21449b121432c072098710` compared with
[shared filtered consumers](../shared-filtered-consumers/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A filtered exact reduction or ordered scan can read more input rows
than it delivers in one output page. The reader counts hidden filter
fields alongside visible columns. The shared grant covers every reader
and the ordered pages it can hold. Smaller explicit requests, missing
bounds, unsupported projections and tight budgets retain smaller pages.

A 65,537-row fixture used nine physical batches while preserving nullable
hidden predicates, counts, sums, aliases and the public output bound.
A second fixture checked ties, ordering and simultaneous page credits
under pressure. The [worker check](../worker-scaling-filtered-pages/README.md)
keeps all three settings separate. No reported grant changed. Direct
Vortex filters remained slower than before the preceding trial.

This build also includes two corrections from [the provider review](https://github.com/depsilon/shardloom/pull/2001).
Keep the record owner alive when projecting a field through a view and
check reservations for deferred null runs at the first physical write.
The comparison includes these changes and cannot isolate their effects.
