# Restrict adjacent join builds with a filtered dimension’s projected key

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `760d6c286`.** All 444 answers passed. Parquet took
899.137 ms longer from SQL through Arrow. All four totals increased.
Keep the [shared ordering build](../shared-order-ranges/README.md).

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.265977 | 6.151495 | 5.668800 | 6.567937 |
| Direct Vortex | 8.334435 | 8.805765 | 8.857795 | 9.334430 |
| ORC | 7.467555 | 8.386431 | 7.862577 | 8.783419 |
| Arrow IPC | 4.960082 | 5.816999 | 5.355324 | 6.214697 |

Revision `760d6c2861fdb0dec373a71a0a68f8e996242d57` compared with
[shared order ranges](../shared-order-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

In a chain of two inner joins, a complete filtered dimension can
rule out rows of the next input using a **different** key. The trial
built a charged bitmap from the retained dimension. Endpoints sized
the allocation. Every value was checked before publication. Nulls
never matched, and an outlier or a denied reservation left the
ordinary exact join in place. The scan still owed its normal validation.

The independent four-worker controls checked 21 requests per input.
On the following three, Parquet, ORC and IPC reported identical counts
of rows detached for join builds and distinct keys indexed.

| Control | Prior detached rows | Trial detached rows | Prior keys | Trial keys |
| --- | ---: | ---: | ---: | ---: |
| Q03 | 3,228,895 | 714,407 | 758,038 | 129,313 |
| Q05 | 5,067,817 | 927,272 | 1,293,138 | 258,220 |
| Q10 | 1,248,748 | 139,602 | 559,405 | 74,518 |

Direct Vortex indexed the same counts for Q03 and Q10 and went
from 1,299,789 to 264,871 for Q05. The source still delivered
4,881,060 rows of the largest input for Q03 and Q05. The build
counters do not establish reduced reads.

The scored Q10 engine observation on Parquet rose from 119.715 to
944.236 ms. The increase also appeared on ORC and IPC. On direct
Vortex the largest change was Q05. In two separate unscored checks
on the independent controls, both answers passed. The Parquet Q10
profile often reached stored decimal conversion under a dictionary
selection. Direct Vortex Q05 often reached chunked gathers during
join output. Neither profile times an individual routine. A new
trial needs to address these extra operations. Skip the separate
scaling check on this dropped build.
