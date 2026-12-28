# Order validated row positions on the shared workers for full sorts and analytic windows

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `1a0991791`.** All 444 answers passed. The 111 Parquet
requests improved by 125.731 ms. The four-input workflow fell from
28.326 to 27.745 s. Each input improved in this pass.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.380977 | 5.265977 | 5.794531 | 5.668800 |
| Direct Vortex | 8.623373 | 8.334435 | 9.155377 | 8.857795 |
| ORC | 7.566039 | 7.467555 | 7.963882 | 7.862577 |
| Arrow IPC | 5.012385 | 4.960082 | 5.412281 | 5.355324 |

Revision `1a0991791800dbb08315d3497f38ebbb536ac231` compared with
[shared scalar demand](../shared-scalar-demand/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A full sort and an unpartitioned window can use the same worker
grant to order row positions. Workers borrow the validated keys.
The merge compares equal keys by original row position. Preserve
the compact integer, ordered and reverse cases, the bounded prefix
and the original comparison order when a common key domain is
unproven. If the additional positions and merge state do not fit,
the original in-place ordering still has its credit.

An independent control used 16,417 rows with repeated text, nullable
integers and ties. On the parent all 40 requests reported one operator
worker with two admitted. On the candidate the full order and row
numbers matched the independent reference with the admitted workers
across five interfaces and four input formats. Rust tests covered
uneven runs, cancellation and tight budgets.

Q16 improved by 43.91 ms across inputs and the window case by
26.94 ms. Together these explain only 70.85 ms of the observed
581.57 ms difference. The single pass cannot attribute the rest
to ordering. The [CPU check](../worker-scaling-order-ranges/README.md)
verified all 1,332 answers. These eight requests finished sooner
with higher process CPU at four workers and automatic.
