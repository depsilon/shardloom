# Budget ordered output in shared worker ranges

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `828b34492`.** All 444 answers passed. The Parquet workflow
took 139.686 ms less than the retained parent. The four inputs together
fell from 31.823 s to 31.181 s. Each input finished sooner in this pass.
The 90% CPU goal remains open.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.854211 | 5.727168 | 6.272399 | 6.132712 |
| Direct Vortex | 10.653668 | 10.366930 | 11.185314 | 10.883312 |
| ORC | 8.191542 | 8.031624 | 8.587958 | 8.417858 |
| Arrow IPC | 5.394036 | 5.363086 | 5.776912 | 5.747509 |

Revision `828b34492fe97cac3de180b442a10f55697bedfe` compared with
[shared integer distinct](../shared-integer-distinct/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Workers evaluating filters on completed groups can now send a bounded
number of output pages while earlier groups finish. The shared dispatcher
uses the capillary row target and charges the live page, pending output,
private state and reader before admitting more work. With no spare
capacity it preserves immediate handoff. Unbounded state keeps that
handoff too. The caller still observes source order and the first failure.

The four Q18 workflows fell from 743.60 to 645.98 ms in aggregate.
Tests cover stalled and fast consumers. A full
channel, a late failure or a cancelled consumer must return all credits.
The other changes in whole-family totals cannot be assigned to buffering
from a single pass.

The [unscored worker check](../worker-scaling-pages/README.md) verified
1,332 answers and averaged 85.0% at four and 68.0% on automatic.
Direct Vortex still took 30.12 ms of engine time for the clustered scalar
DISTINCT and 46.10 ms for the filtered grouped count. Check how much
source work reaches a reduction before changing its membership logic.
