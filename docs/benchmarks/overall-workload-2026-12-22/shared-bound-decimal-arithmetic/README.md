# Bind decimal arithmetic once and check carried join keys

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the combined build.** All 444 answers passed. The 111
Parquet workflows improved by 35.237 ms. Across four inputs engine
time fell by 377.396 ms. The new total also beat the
[pre-integration reference](../shared-completed-total-ranking/README.md)
by 102.295 ms. This resolves the hold on the joined measure change.
The [CPU study](../worker-scaling-bound-decimal-arithmetic/README.md)
still shows unused capacity.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.656423 | 4.615198 | 5.060688 | 5.025452 |
| Direct Vortex | 8.202648 | 8.058929 | 8.727225 | 8.584940 |
| ORC | 6.551252 | 6.509005 | 6.942995 | 6.900144 |
| Arrow IPC | 4.158842 | 4.008637 | 4.548418 | 4.401705 |

Revision `dc9cd4d932b71cdb0fd61f9daddc01011edc82ab` compared with
[Joined measure pages](../shared-joined-measure-pages/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Decimal arithmetic now binds both input types, the output precision
and any alignment factors once per batch. The input readers still check
both operands in order, even when one is null. Checked arithmetic handles
the ordinary coefficients. An intermediate overflow or an out-of-domain
result uses the original scalar operation so wide cancellation and errors
keep their semantics. No external engine participates.

The shared join scheduler accepts carried grouping keys only when
their owner can lend positions across the intervening stages. It can
borrow resident temporal storage for admitted domains. Unproved owners
stay on the ordinary native path. The broader buffer-reading changes
from the [prior trial](../shared-joined-key-ownership/README.md) are absent.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| All TPC-H queries | 88 | 9,865.658 | 9,482.230 |
| Q03 | 4 | 788.119 | 591.035 |
| Q10 | 4 | 549.447 | 490.432 |
| Q05, Q09 and Q18 | 12 | 1,648.648 | 1,652.790 |
| Star joins | 8 | 1,472.581 | 1,471.565 |
| All joins | 96 | 4,977.930 | 4,968.005 |
| All queries | 444 | 23,569.165 | 23,191.769 |
| Q01 | 4 | 1,573.582 | 1,283.509 |
| Q06, Q14 and Q19 | 12 | 1,640.749 | 1,728.169 |

The rows overlap. Q03 and Q10 together fell from 1,337.566 ms to
1,081.466 ms, compared with 1,082.534 ms before the joined measure
trial. Q01 fell on all four inputs. Q06, Q14 and Q19 rose 5.3% as
a group relative to the immediate parent. A combined single pass
cannot assign the individual changes to a specific mechanism.

The separate controls confirmed that Q03 fed 25,298 matched rows to
the grouped measure consumer on each of Parquet, ORC and IPC. Q10
declined all 31 fact batches on those inputs. Direct Vortex kept the
ordinary pages for both cases. No source gained or lost delivered rows
or build keys on either query. All 48 nullable fanout controls passed
across six projections, two worker settings and four inputs.

The decimal tests check mixed widths, misaligned nullable slices,
full precision, arithmetic overflow, wide cancellation, error order,
empty input, cancellation and reservation return against scalar results.
The build does not select operators by file type or statement identity.
