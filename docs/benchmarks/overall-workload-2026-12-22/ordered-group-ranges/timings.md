## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015261 | 0.014586 | 0.015034 | 0.015950 |
| Context creation | 0.163446 | 0.157737 | 0.163028 | 0.171100 |
| Registration | 0.000936 | 0.000914 | 0.000922 | 0.000920 |
| Session setup | 0.179643 | 0.173236 | 0.178983 | 0.187970 |
| SQL declaration | 0.043821 | 0.049297 | 0.044547 | 0.046367 |
| Engine execution | 10.155747 | 23.068742 | 14.432233 | 10.033250 |
| Other work inside `collect()` | 0.079610 | 0.246746 | 0.071804 | 0.076694 |
| Public `collect()` | 10.235357 | 23.315487 | 14.504037 | 10.109944 |
| Arrow export | 0.278164 | 0.280949 | 0.284884 | 0.297468 |
| Execution through Arrow | 10.513521 | 23.596436 | 14.788920 | 10.407412 |
| **SQL through Arrow** | 10.557342 | 23.645733 | 14.833468 | 10.453779 |
| **With session setup** | 10.736984 | 23.818969 | 15.012451 | 10.641749 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.100526 | 0.547530 | 0.673508 | 0.333440 |
| Filters | 10 | 0.134381 | 0.242775 | 0.188694 | 0.089999 |
| Grouping | 25 | 1.195959 | 1.996465 | 1.661393 | 1.223131 |
| Distinct | 5 | 0.171268 | 0.187876 | 0.206986 | 0.166912 |
| Top-K | 9 | 0.576431 | 1.396109 | 1.830098 | 0.827751 |
| Joins | 24 | 1.339258 | 3.321650 | 1.831912 | 1.333752 |
| Sets | 2 | 0.148733 | 0.155646 | 0.143765 | 0.106552 |
| Windows | 1 | 0.042687 | 0.109849 | 0.041645 | 0.047510 |
| Wide scans | 4 | 0.628637 | 0.001049 | 0.787088 | 0.463722 |
| TPC-H | 22 | 5.817865 | 15.109794 | 7.067145 | 5.440480 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.254272 | 0.715116 | 0.831288 | 0.505165 |
| Filters | 10 | 0.141882 | 0.257788 | 0.195648 | 0.097021 |
| Grouping | 25 | 1.263849 | 2.085293 | 1.726935 | 1.291202 |
| Distinct | 5 | 0.174881 | 0.195552 | 0.210240 | 0.172533 |
| Top-K | 9 | 0.584443 | 1.419800 | 1.837103 | 0.834284 |
| Joins | 24 | 1.358462 | 3.358401 | 1.850068 | 1.352145 |
| Sets | 2 | 0.150250 | 0.158503 | 0.145173 | 0.107893 |
| Windows | 1 | 0.043443 | 0.111375 | 0.042375 | 0.048200 |
| Wide scans | 4 | 0.685127 | 0.068370 | 0.841831 | 0.519430 |
| TPC-H | 22 | 5.900732 | 15.275537 | 7.152806 | 5.525906 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015261 | 0.014586 | 0.015034 | 0.015950 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.163446 | 0.157737 | 0.163028 | 0.171100 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000936 | 0.000914 | 0.000922 | 0.000920 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.179643 | 0.173236 | 0.178983 | 0.187970 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038703 | 0.044552 | 0.039676 | 0.041191 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.541604 | 22.331801 | 13.730417 | 9.334542 | — | — | — |
| Other work inside `collect()` | 0.077353 | 0.242355 | 0.069806 | 0.074512 | — | — | — |
| Public `collect()` | 9.618957 | 22.574157 | 13.800223 | 9.409054 | 2.318495 | — | — |
| Arrow export | 0.228033 | 0.230302 | 0.231150 | 0.246088 | 0.214507 | — | — |
| Execution through Arrow | 9.846990 | 22.804458 | 14.031373 | 9.655142 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.885693 | 22.849011 | 14.071049 | 9.696334 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.065336 | 23.022247 | 14.250033 | 9.884303 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015261 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.163446 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000936 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.179643 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038703 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.541604 | — | — | — |
| Other work inside `collect()` | 0.077353 | — | — | — |
| Public `collect()` | 9.618957 | 2.318495 | — | — |
| Arrow export | 0.228033 | 0.214507 | — | — |
| Execution through Arrow | 9.846990 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.885693 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.065336 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## Where to investigate first

Each common answer contributes one Parquet workflow. The reference is the fastest
eligible local rival on that request. The 256 MiB cases compare with DuckDB and
DataFusion only. Negative gaps count toward the net total. These are whole-query
differences, so a large gap calls for investigation and does not predict the gain.

| Shared work to investigate | Calls | ShardLoom, s | Reference, s | Net gap, s | Share of gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| Selective joins and late payloads | 11 | 2.619355 | 0.332927 | 2.286428 | 30.1% |
| Repeated inputs and subqueries | 9 | 2.284092 | 0.192092 | 2.092000 | 27.6% |
| Direct joins, outer joins and fanout | 22 | 1.330901 | 0.429731 | 0.901170 | 11.9% |
| Grouping and DISTINCT | 30 | 1.488483 | 0.638792 | 0.849691 | 11.2% |
| Wide scans | 4 | 0.685127 | 0.204993 | 0.480134 | 6.3% |
| Top-K | 9 | 0.584443 | 0.263112 | 0.321332 | 4.2% |
| Decimal and conditional reductions | 2 | 0.303445 | 0.032820 | 0.270626 | 3.6% |
| Lookups and filters | 19 | 0.396153 | 0.158682 | 0.237471 | 3.1% |
| Sets | 2 | 0.150250 | 0.036130 | 0.114120 | 1.5% |
| Windows | 1 | 0.043443 | 0.004359 | 0.039084 | 0.5% |
| **All common answers** | 109 | 9.885693 | 2.293637 | 7.592056 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 54.89% | 0.004403 | 5.237332 | 0.019885 | 0.001863 | 5.263482 |
| Joins | 24 | 14.04% | 0.003368 | 1.339258 | 0.014350 | 0.001486 | 1.358462 |
| Grouping | 24 | 12.18% | 0.007784 | 1.162350 | 0.013809 | 0.045507 | 1.229451 |
| Wide scans | 4 | 6.59% | 0.005174 | 0.628637 | 0.004591 | 0.046725 | 0.685127 |
| Top-K | 9 | 6.04% | 0.001124 | 0.576431 | 0.006115 | 0.000772 | 0.584443 |
| Distinct | 5 | 1.79% | 0.000672 | 0.171268 | 0.002637 | 0.000304 | 0.174881 |
| Sets | 2 | 1.56% | 0.000274 | 0.148733 | 0.001122 | 0.000121 | 0.150250 |
| Filters | 10 | 1.41% | 0.001479 | 0.134381 | 0.005400 | 0.000622 | 0.141882 |
| Lookups | 9 | 1.05% | 0.014271 | 0.100526 | 0.008894 | 0.130581 | 0.254272 |
| Windows | 1 | 0.45% | 0.000155 | 0.042687 | 0.000549 | 0.000051 | 0.043443 |
| **All common answers** | 109 | 100.00% | 0.038703 | 9.541604 | 0.077353 | 0.228033 | 9.885693 |

## Coverage on all 111 cases

| Status | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| pass | 110 | 110 | 110 | 109 |
| semantics | 1 | 1 | 1 | 1 |
| mismatch | 0 | 0 | 0 | 1 |
| error | 0 | 0 | 0 | 0 |
| timeout | 0 | 0 | 0 | 0 |

## Workloads on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.263482 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.125567 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.496644 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.263482 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.358462 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.229451 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.685127 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.584443 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.254272 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.174881 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.150250 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.141882 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.043443 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.263482 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.326897 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.100583 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 1.004041 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.496644 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.365401 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.328646 | 0.098949 | 0.128492 | 0.108228 |

## Supplied Linux run

| Sum of SQL-through-Arrow medians in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 23.812932 | 4.838432 | 5.287766 | 5.654170 |
| Constrained (8) | 3.318697 | 1.022512 | 1.080204 | 1.236675 |
| TPC-H (1) | 1.291782 | 0.037937 | 0.045815 | 0.059169 |
| All (89) | 28.423411 | 5.898881 | 6.413785 | 6.950014 |

## ShardLoom decision on all 111 verified calls

SQL through Arrow includes the independently checked truncating cast. The cross-engine table above excludes different answers.

| Clock in seconds | Parent | Candidate | Change |
| --- | ---: | ---: | ---: |
| SQL through Arrow | 10.838481 | 10.557342 | -0.281139 |
| Including session setup | 11.017730 | 10.736984 | -0.280745 |

**Retain** on the SQL-through-Arrow total.
