# Let workers that finish early help a live reader

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `551f4a626`.** Parquet SQL through Arrow fell from
6.410200549 s to 6.367578825 s across 111 calls. All four input
totals together fell from 32.769966630 s to 32.430572530 s.
Direct Vortex rose by 66.330 ms. One observation on each input
does not isolate the effect of the change.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.002024 | 5.964179 | 6.410201 | 6.367579 |
| Direct Vortex | 10.536595 | 10.602751 | 11.048724 | 11.115053 |
| ORC | 8.822675 | 8.510793 | 9.213981 | 8.900317 |
| Arrow IPC | 5.700169 | 5.652047 | 6.097062 | 6.047623 |

Revision `551f4a626e3567679f3a30ae412be90cdb5775ba` compared with
[shared ranking cutoff](../shared-ranking-cutoff/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A reader keeps its physical cursor and can offer a bounded group of
owned batches to an idle lane. The reader can work on the next group
while waiting for the previous result. It commits results and failures
in source order. A worker that has finished its own range can take
a later group. The last reader closes the exchange even on failure.

The grant accounts for the reader, pending summary, local summary
and accumulator. Only exact fixed-size reductions are eligible.
Recording a reusable input, floating sums and variable-sized groups
keep their previous behavior. A separate four-stripe fixture checks
the result at one, three, four and six workers, including cancellation,
read counts and release of the memory grant. Focused tests also cover
late assistance, failure order, worker panic and shutdown.

The [CPU check by family](../worker-scaling-live/README.md#cpu-use-by-family-and-input)
verified 1,332 answers separately. Four workers averaged 83.8% and
automatic ten averaged 66.4%.
