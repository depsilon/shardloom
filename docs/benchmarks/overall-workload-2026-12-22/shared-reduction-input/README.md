# Read full admitted source batches for exact reductions

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `630dca9aa`.** The 111 Parquet workflows took 5.920 s,
down 212.719 ms from `828b34492`. All 444 answers passed. All four
inputs finished sooner in this pass and together took 30.353 s,
down 828.696 ms. The separate CPU target remains open.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.727168 | 5.514863 | 6.132712 | 5.919993 |
| Direct Vortex | 10.366930 | 10.199104 | 10.883312 | 10.719226 |
| ORC | 8.031624 | 7.815980 | 8.417858 | 8.205950 |
| Arrow IPC | 5.363086 | 5.118533 | 5.747509 | 5.507526 |

Revision `630dca9aa56484672176fcf5c673809db1e18c2f` compared with
[shared page credits](../shared-page-credits/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A blocking reduction must consume its input before it can return a
result. The shared scan can lend up to 8,192 rows to an exact integer
reduction while preserving 2,048-row output pages. Both the scan and
its projection must fit the grant. Smaller user pages, limited reads,
hidden predicate fields, fallible expressions and pressure keep their
previous bounds. The existing dictionary eligibility remains independent.
The source-aware dense group directory still samples the first 2,048
rows even when a reader can supply a larger batch.

Tests compare one and four workers over 65,537 rows. They check filtered
nullable values, aliases, a partial last page, the number of batches
reaching the operator, explicit smaller pages and low memory. Changing
a batch boundary must preserve the value, order and error behavior.
A reduction can receive fewer batches even when a reader touches the
same physical blocks.

Across inputs, grouping took 586.57 ms less, wide scans 259.85 ms less
and DISTINCT 44.80 ms less. Joins took 43.43 ms more and TPC-H 53.08 ms
more. On direct Vortex, engine time fell from 30.12 to 21.82 ms on
clustered scalar DISTINCT and from 46.10 to 43.79 ms on the filtered
grouped count. One observation cannot assign every difference to the
batch size. The [worker check](../worker-scaling-reductions/README.md)
verified 1,332 answers at one, four and automatic. Four workers averaged
84.7% and automatic averaged 68.2%.
