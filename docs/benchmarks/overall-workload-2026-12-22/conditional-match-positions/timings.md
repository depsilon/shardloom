## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014705 | 0.014707 | 0.014509 | 0.014832 |
| Context creation | 0.157551 | 0.155294 | 0.156644 | 0.159224 |
| Registration | 0.000907 | 0.000896 | 0.000904 | 0.000917 |
| Session setup | 0.173163 | 0.170898 | 0.172057 | 0.174973 |
| SQL declaration | 0.042641 | 0.043829 | 0.042150 | 0.042515 |
| Engine execution | 10.635468 | 18.872580 | 15.122478 | 9.949580 |
| Other work inside `collect()` | 0.077570 | 0.191846 | 0.068448 | 0.062523 |
| Public `collect()` | 10.713039 | 19.064426 | 15.190926 | 10.012103 |
| Arrow export | 0.276959 | 0.269926 | 0.272019 | 0.278059 |
| Execution through Arrow | 10.989997 | 19.334352 | 15.462946 | 10.290161 |
| **SQL through Arrow** | 11.032639 | 19.378180 | 15.505096 | 10.332676 |
| **With session setup** | 11.205802 | 19.549078 | 15.677153 | 10.507649 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096813 | 0.555573 | 0.650158 | 0.251358 |
| Filters | 10 | 0.135381 | 0.241481 | 0.186140 | 0.087431 |
| Grouping | 25 | 1.172658 | 1.977219 | 1.655832 | 1.165877 |
| Distinct | 5 | 0.165320 | 0.183295 | 0.197165 | 0.147731 |
| Top-K | 9 | 0.561929 | 1.394721 | 1.797898 | 0.797408 |
| Joins | 24 | 1.349065 | 3.386156 | 1.853261 | 1.283887 |
| Sets | 2 | 0.167598 | 0.157964 | 0.154882 | 0.104599 |
| Windows | 1 | 0.039070 | 0.094647 | 0.041110 | 0.041939 |
| Wide scans | 4 | 0.605123 | 0.001066 | 0.769283 | 0.434705 |
| TPC-H | 22 | 6.342511 | 10.880459 | 7.816749 | 5.634646 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.249944 | 0.721056 | 0.799633 | 0.402930 |
| Filters | 10 | 0.142865 | 0.256375 | 0.192922 | 0.093941 |
| Grouping | 25 | 1.239826 | 2.059422 | 1.720024 | 1.230184 |
| Distinct | 5 | 0.168816 | 0.190611 | 0.200238 | 0.150724 |
| Top-K | 9 | 0.569778 | 1.417991 | 1.804498 | 0.803423 |
| Joins | 24 | 1.367968 | 3.421345 | 1.870206 | 1.300017 |
| Sets | 2 | 0.169098 | 0.160769 | 0.156253 | 0.105931 |
| Windows | 1 | 0.039786 | 0.096004 | 0.041772 | 0.042632 |
| Wide scans | 4 | 0.658825 | 0.064711 | 0.823223 | 0.489816 |
| TPC-H | 22 | 6.425733 | 10.989895 | 7.896326 | 5.713078 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014705 | 0.014707 | 0.014509 | 0.014832 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157551 | 0.155294 | 0.156644 | 0.159224 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000907 | 0.000896 | 0.000904 | 0.000917 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173163 | 0.170898 | 0.172057 | 0.174973 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037698 | 0.039204 | 0.037514 | 0.037694 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.015872 | 18.126850 | 14.406288 | 9.315059 | — | — | — |
| Other work inside `collect()` | 0.075476 | 0.187624 | 0.066522 | 0.060665 | — | — | — |
| Public `collect()` | 10.091348 | 18.314474 | 14.472809 | 9.375725 | 2.318495 | — | — |
| Arrow export | 0.224929 | 0.220394 | 0.222639 | 0.227697 | 0.214507 | — | — |
| Execution through Arrow | 10.316277 | 18.534868 | 14.695448 | 9.603422 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.353975 | 18.574072 | 14.732962 | 9.641116 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.527138 | 18.744970 | 14.905019 | 9.816089 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014705 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157551 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173163 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037698 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.015872 | — | — | — |
| Other work inside `collect()` | 0.075476 | — | — | — |
| Public `collect()` | 10.091348 | 2.318495 | — | — |
| Arrow export | 0.224929 | 0.214507 | — | — |
| Execution through Arrow | 10.316277 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.353975 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.527138 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 57.48% | 0.004077 | 5.757220 | 0.018973 | 0.001784 | 5.782054 |
| Joins | 24 | 13.47% | 0.003267 | 1.349065 | 0.014098 | 0.001538 | 1.367968 |
| Grouping | 24 | 11.37% | 0.007484 | 1.138352 | 0.013512 | 0.045494 | 1.204842 |
| Wide scans | 4 | 6.04% | 0.004986 | 0.605123 | 0.004517 | 0.044199 | 0.658825 |
| Top-K | 9 | 5.61% | 0.001107 | 0.561929 | 0.006041 | 0.000700 | 0.569778 |
| Sets | 2 | 1.67% | 0.000282 | 0.167598 | 0.001099 | 0.000118 | 0.169098 |
| Distinct | 5 | 1.65% | 0.000618 | 0.165320 | 0.002573 | 0.000305 | 0.168816 |
| Filters | 10 | 1.35% | 0.001445 | 0.135381 | 0.005407 | 0.000632 | 0.142865 |
| Lookups | 9 | 0.97% | 0.014295 | 0.096813 | 0.008730 | 0.130105 | 0.249944 |
| Windows | 1 | 0.39% | 0.000139 | 0.039070 | 0.000523 | 0.000054 | 0.039786 |
| **All common answers** | 109 | 100.00% | 0.037698 | 10.015872 | 0.075476 | 0.224929 | 10.353975 |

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
| TPC-H (21) | 5.782054 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.083290 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.488632 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.782054 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.367968 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.204842 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.658825 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.569778 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.249944 | 0.194148 | 0.226643 | 0.143170 |
| Sets (2) | 0.169098 | 0.040427 | 0.061786 | 0.039111 |
| Distinct (5) | 0.168816 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142865 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039786 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.782054 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.305431 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.110896 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.966402 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488632 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.369010 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.331551 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 11.075259 | 11.032639 | -0.042621 |
| Including session setup | 11.248601 | 11.205802 | -0.042800 |

**Retain** on the SQL-through-Arrow total.
