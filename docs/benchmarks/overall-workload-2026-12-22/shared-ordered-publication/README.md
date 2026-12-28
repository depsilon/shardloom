# One ordered publication window across sources

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `a72e7e23c` as a correctness fix.** The original Parquet
decision was drop. All 111 Parquet workflows took 6.184154543 s,
up 28.425 ms. Across all four inputs the sum fell from 31.391197626 s
to 31.338719461 s. The change protects ordered failure and ownership.
The correctness decision is independent of the timing result.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.751017 | 5.782118 | 6.155729 | 6.184155 |
| Direct Vortex | 10.391274 | 10.321911 | 10.902611 | 10.837783 |
| ORC | 8.111586 | 8.098450 | 8.495441 | 8.488477 |
| Arrow IPC | 5.446593 | 5.437043 | 5.837416 | 5.828305 |

Revision `a72e7e23c80a96440b03f87efb2f87b15d1170b2` compared with
[shared reduction ownership](../shared-reduction-ownership/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A single dispatcher owns queued ranges, a live source cursor and
pre-framed units. It charges the first yielding task before later
work and holds every task credit through publication. A rejected
unit closes intake. Earlier work still completes first. An error
while publishing an earlier result cannot be overwritten by a later
reader error. The cancellation path releases the remaining senders
before waiting for workers.

The tests force an exact memory limit and a decoder that tries to
continue after refusal. They also cover blocked senders, an unread
tail, nested worker limits and non-copyable units. All 444 workflow
answers passed. Joins finished 55.20 ms sooner across inputs, while
TPC-H took 15.48 ms longer. See the separate
[CPU study](../worker-scaling-publication/README.md#cpu-use-by-family-and-input)
for 1,332 checked answers. Average CPU use was 84.6% at four and
68.0% on automatic. The 90% target remains open.
