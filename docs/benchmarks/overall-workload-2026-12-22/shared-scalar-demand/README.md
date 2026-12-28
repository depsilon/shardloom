# Carry shared field demand through bound scalar subqueries without moving evaluation

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `d4d67dd41`.** All 444 answers passed. The 111 Parquet
requests improved by 14.527 ms. The four-input workflow fell from
28.377 to 28.326 s. Arrow IPC rose by 27.2 ms overall.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.401006 | 5.380977 | 5.809059 | 5.794531 |
| Direct Vortex | 8.640797 | 8.623373 | 9.171448 | 9.155377 |
| ORC | 7.616951 | 7.566039 | 8.011377 | 7.963882 |
| Arrow IPC | 4.984454 | 5.012385 | 5.385125 | 5.412281 |

Revision `d4d67dd41d795df4e4faf9c09302810aa00d2868` compared with
[shared join marks](../shared-join-marks/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared binder can now pass field requirements through a bound
scalar without moving predicates or changing when a scalar is needed.
Its inner result and cardinality checks stay live. Keep the guard,
row population and validation of held values, even for discarded rows.
Mixed, external, deferred and parameterized trees remain barriers.

On the original four-column control the DataFrame asked for all four
fields while the typed request, SQL, workflow and CLI needed two.
The candidate used two on all five interfaces and four inputs. Tests
also checked an unread corrupted column, alias projection, a false
guard, a multiple-row scalar, late non-finite values, cancellation,
retry and released credit.

Of 21 independent controls per format, only Q22 changed its requested
fields. Parquet, ORC and Arrow IPC each projected four of 17 available
fields instead of nine. They copied 5,852,476 replay bytes instead of
25,846,641 for the same 249,000 replayed rows. Direct Vortex dropped
one provably infallible integer and retained four additional text fields
for validation. That input did not use the decoded replay buffer.

Q22 improved on all four inputs in the scored run, down 92.9 ms from
227.8 ms in total. The [independent CPU check](../worker-scaling-scalar-demand/README.md)
verified all 1,332 answers. The same calls used less CPU and took less
time at all three worker settings. Overall CPU utilization remains below
the target.
