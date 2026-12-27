# Filtering completed groups on shared workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `eb3480172`.** All 444 answers passed. The 111 Parquet calls
took 37.925 ms longer from SQL to Arrow. Each of the other three inputs
improved. Keep `69bd00e99` as the reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.024786 | 6.065731 | 6.429349 | 6.467274 |
| Direct Vortex | 10.842328 | 10.797509 | 11.354791 | 11.314251 |
| ORC | 8.906733 | 8.890957 | 9.292678 | 9.274464 |
| Arrow IPC | 5.804654 | 5.789903 | 6.189327 | 6.174052 |

Revision `eb348017212e45b3eb7f63cda49e84cfc27ab6f6` compared with
[shared batch reductions](../shared-batch-reductions/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial lent disjoint slices of a completed group directory to
workers. They finalized the selected rows and evaluated the first
row-local filter before ordered delivery. No worker recomputed a group
or borrowed a published array after its consumer released it.

A separate fixture split 98,319 groups across batches, with one to four
workers. It checked source order, sparse results, NULLs, all rows
removed, a precision error in the last group, cancellation and a
semi-join over the same source. The result used one decoded input and
the exact expected membership.

The [scaling check](../worker-scaling-groups/README.md) verified all
1,332 answers. It found 82.7% CPU use at four and 65.7% on automatic.
Q18 collection on automatic fell from 635 to 608 ms over four inputs.
The four-worker result changed by less than 3 ms. Investigate the
reduction before group delivery and the downstream join. Avoid
attributing total request time to a single stage.

Workspace formatting, Clippy and all 3,453 workspace tests passed.
The native feature suite passed 1,308 tests with five ignored. The
65 CLI tests, 45 installed checks, 17 join checks, independent group
and decimal fixtures and 84 harness tests also passed. Generation,
memory, cancellation and no-fallback checks remained active.
