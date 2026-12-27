# Share a validated ordering bound before gathering payloads

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `1556a0893` by explicit decision.** The Parquet rule gave
drop. Its 111 requests rose from 6.389867954 s to 6.410200549 s.
The four comparable input totals together fell from 33.448610782 s
to 32.769966630 s. Keep the original Parquet verdict in the record.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.984129 | 6.002024 | 6.389868 | 6.410201 |
| Direct Vortex | 10.997240 | 10.536595 | 11.514175 | 11.048724 |
| ORC | 8.936523 | 8.822675 | 9.318745 | 9.213981 |
| Arrow IPC | 5.837249 | 5.700169 | 6.225823 | 6.097062 |

Revision `1556a0893bfa8f460200a3a0ce4e83753a0495cf` compared with
[shared reduction claims](../shared-reduction-claims/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Each worker can publish the worst primary rank among its K validated
rows. Other workers can skip copying a strictly worse payload after
validation. Equal ranks still require the remaining keys and stable
position. The optional bound leaves the existing memory and serial
paths intact. It applies across inputs.

The [CPU study](../worker-scaling-cutoff/README.md) checks all 1,332
answers separately. Top-K took less elapsed time at four workers and
on automatic. Total process CPU fell at both settings. Automatic
elapsed time across all families increased slightly.
