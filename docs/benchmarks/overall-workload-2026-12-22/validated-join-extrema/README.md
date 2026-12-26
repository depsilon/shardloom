# Reduce extrema from validated join positions

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop the candidate.** It restored the build restriction missing in
the [excluded earlier observation](../selected-decimal-reductions/README.md).
All 444 answers verified, but the 111 Parquet workflows took 131.239 ms
more. The next trial starts from the same parent.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.737499 | 10.858917 | 11.157397 | 11.288636 |
| Direct Vortex | 19.334903 | 18.926549 | 19.873012 | 19.446791 |
| ORC | 15.043819 | 14.986128 | 15.443864 | 15.396492 |
| Arrow IPC | 11.000455 | 10.231015 | 11.487483 | 10.641917 |

Revision `273cacce8ef292ab13fc0c51058aff5f691a8702` compared with
[shared ownership](../shared-ownership/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The change supplied existing matched positions to an exact reduction
without creating a joined payload. The stage still had to honor every
constraint from the later joins before observing an earlier build row.
On the independent Q02 fixture, it eliminated 6,681 extra indexed keys on
each input relative to the excluded attempt. The counts returned to
273,075 on Parquet, ORC and IPC and 273,095 on Vortex. All four inputs
reduced 131,120 rows directly with no declined batches.

On the scored Parquet input Q02 went from 447.12 to 443.64 engine ms.
The local change in one request does not offset the whole-workflow loss.
The earlier possibly disturbed pass stays excluded. The two observations
are on different revisions.
