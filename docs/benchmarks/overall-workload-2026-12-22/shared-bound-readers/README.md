# Bind once and lend credited input to shared workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `6eea710fb`.** The 111 Parquet workflows took 5.863 s,
down 56.831 ms from `630dca9aa`. All 444 answers passed. Direct
Vortex took 132.010 ms less. ORC and IPC took 25.85 and 42.86 ms
more. Across inputs, the workflow took 30.233 s, down 120.123 ms.
The CPU target remains open.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.514863 | 5.457343 | 5.919993 | 5.863162 |
| Direct Vortex | 10.199104 | 10.070695 | 10.719226 | 10.587215 |
| ORC | 7.815980 | 7.837352 | 8.205950 | 8.231805 |
| Arrow IPC | 5.118533 | 5.152220 | 5.507526 | 5.550390 |

Revision `6eea710fba5ecc19b2691f2a0c4a99e5111749db` compared with
[shared reduction input](../shared-reduction-input/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

After pruning, a scan can hold one prepared Vortex reader under the
bound file lease. Each worker executes its own range against the
same layout. Keep the generation, reader and memory credit alive until
all workers drain. A range with incompatible file offsets cannot use
that reader. No durable preparation step is required.

The shared join build can also retain whole credited batches from a
matching replay. A different projection or identity, an incomplete
batch or a probe cannot claim the same ownership. The last consumer
returns the credit. Tests check pruning, reader preparation counts,
one, two and four workers, replay after a cold read and a detached
five-row tail. They compare the results and memory ownership.

On the Parquet repeated-read case TPC-H Q18, submitted range work fell
from 12 to 8 with the same 37,432,714 bytes read and 602 batches
consumed. Across inputs, TPC-H took 188 ms less and standalone joins
took 78 ms more. The observations combine two changes. They cannot
attribute the difference to either one alone.

The [worker check](../worker-scaling-bound-readers/README.md) verified
1,332 answers across one worker, four and automatic. CPU use averaged
85.4% at four workers and 68.7% with ten available.
