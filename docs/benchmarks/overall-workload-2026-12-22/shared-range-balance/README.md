# Overlap physical decoding and reduction on available workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `83942f5a4`.** The 111 Parquet workflows fell by 143.289 ms
(2.15%). All 444 answers passed. Each input finished sooner in this
single pass. See the separate [CPU check](../worker-scaling-balance/README.md).

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.281238 | 6.148731 | 6.680262 | 6.536973 |
| Direct Vortex | 10.950680 | 10.707772 | 11.459821 | 11.212597 |
| ORC | 9.164938 | 9.051074 | 9.548642 | 9.430787 |
| Arrow IPC | 5.821711 | 5.805862 | 6.205719 | 6.186842 |

Revision `83942f5a4cd0b13a94ef83209795d37c7747bbd2` compared with
[shared filtered build workers](../shared-filtered-build-workers/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

One long physical range can now use a decoder and an aggregate worker.
The second worker must be active before the first batch is delivered.
Otherwise the reader performs the reduction inline. There is room for
one queued batch. Every range opens once and emits one ordered
summary, including an empty range. No peer waits for a pending task
on the pool. Replay, capture and ordered output keep their own grants.

A two-stripe ORC input used two cursors and two scalar states under
a grant of four. An IPC input with three batches used three summaries
and two workers. It returned the same thirteen groups in the same order
as the serial control. Both fixtures read the same amount of data as
their serial controls and released their reservations after each call.
Tests exercise peer refusal, a lower pool limit, empty ranges and failures
at the start, middle and end of delivery.

On the separate Parquet fixture, Q04 used nine physical range tasks
instead of eight. Q22 read six row groups after the previous five.
Both read counts occurred in earlier controls. Direct Vortex does not
use the decoder handoff. Its total also fell, so the whole difference
between these observations cannot be attributed to the handoff.
