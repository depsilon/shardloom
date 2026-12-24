## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

**Incomplete Arrow IPC.** 3 of 111 calls lack a verified answer. This input has no full timing.
- tpch / 2048 MiB / q02 (timeout)
- tpch / 2048 MiB / q08 (timeout)
- tpch / 2048 MiB / q09 (timeout)

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC |
| --- | ---: | ---: | ---: |
| Imports | 0.014394 | 0.014508 | 0.014529 |
| Context creation | 0.154779 | 0.154976 | 0.155836 |
| Registration | 0.000891 | 0.000900 | 0.000892 |
| Session setup | 0.170064 | 0.170384 | 0.171257 |
| SQL declaration | 0.042200 | 0.043450 | 0.043706 |
| Engine execution | 18.609081 | 28.096523 | 24.807759 |
| Other work inside `collect()` | 0.076305 | 0.193467 | 0.069958 |
| Public `collect()` | 18.685386 | 28.289990 | 24.877718 |
| Arrow export | 0.265565 | 0.263627 | 0.269393 |
| Execution through Arrow | 18.950951 | 28.553617 | 25.147111 |
| **SQL through Arrow** | 18.993151 | 28.597067 | 25.190817 |
| **With session setup** | 19.163215 | 28.767451 | 25.362075 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC |
| --- | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.095917 | 0.551755 | 0.815482 |
| Filters | 10 | 0.133248 | 0.239942 | 0.249708 |
| Grouping | 25 | 2.000338 | 2.991685 | 2.905370 |
| Distinct | 5 | 0.537428 | 0.179476 | 0.689928 |
| Top-K | 9 | 1.103755 | 1.392330 | 2.633262 |
| Joins | 24 | 3.389919 | 4.911868 | 4.042296 |
| Sets | 2 | 0.347700 | 0.158118 | 0.394908 |
| Windows | 1 | 0.040949 | 0.093995 | 0.043365 |
| Wide scans | 4 | 0.592257 | 0.001063 | 0.998723 |
| TPC-H | 22 | 10.367570 | 17.576292 | 12.034718 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC |
| --- | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.242969 | 0.715742 | 0.965147 |
| Filters | 10 | 0.140711 | 0.254624 | 0.256703 |
| Grouping | 25 | 2.066842 | 3.074267 | 2.970824 |
| Distinct | 5 | 0.540952 | 0.186773 | 0.693965 |
| Top-K | 9 | 1.111598 | 1.416096 | 2.640005 |
| Joins | 24 | 3.408216 | 4.947690 | 4.059243 |
| Sets | 2 | 0.349225 | 0.160871 | 0.396314 |
| Windows | 1 | 0.041702 | 0.095398 | 0.044074 |
| Wide scans | 4 | 0.646117 | 0.064838 | 1.052928 |
| TPC-H | 22 | 10.444820 | 17.680768 | 12.111614 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014394 | 0.014508 | 0.014529 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154779 | 0.154976 | 0.155836 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000891 | 0.000900 | 0.000892 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170064 | 0.170384 | 0.171257 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037558 | 0.038834 | 0.039029 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 17.818578 | 27.176229 | 23.895221 | — | — | — |
| Other work inside `collect()` | 0.074276 | 0.189196 | 0.067986 | — | — | — |
| Public `collect()` | 17.892854 | 27.365425 | 23.963207 | 2.318495 | — | — |
| Arrow export | 0.219060 | 0.219632 | 0.222939 | 0.214507 | — | — |
| Execution through Arrow | 18.111914 | 27.585058 | 24.186146 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 18.149472 | 27.623892 | 24.225175 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 18.319536 | 27.794276 | 24.396433 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014394 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154779 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000891 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170064 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037558 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 17.818578 | — | — | — |
| Other work inside `collect()` | 0.074276 | — | — | — |
| Public `collect()` | 17.892854 | 2.318495 | — | — |
| Arrow export | 0.219060 | 0.214507 | — | — |
| Execution through Arrow | 18.111914 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 18.149472 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 18.319536 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 53.93% | 0.004326 | 9.610197 | 0.018705 | 0.001778 | 9.635007 |
| Joins | 24 | 19.02% | 0.003251 | 3.389919 | 0.013612 | 0.001434 | 3.408216 |
| Grouping | 24 | 11.04% | 0.007577 | 1.967208 | 0.013398 | 0.044792 | 2.032976 |
| Top-K | 9 | 6.19% | 0.001116 | 1.103755 | 0.006022 | 0.000705 | 1.111598 |
| Wide scans | 4 | 3.32% | 0.004995 | 0.592257 | 0.004419 | 0.044446 | 0.646117 |
| Distinct | 5 | 3.02% | 0.000628 | 0.537428 | 0.002570 | 0.000325 | 0.540952 |
| Sets | 2 | 1.95% | 0.000286 | 0.347700 | 0.001107 | 0.000132 | 0.349225 |
| Filters | 10 | 0.75% | 0.001499 | 0.133248 | 0.005346 | 0.000617 | 0.140711 |
| Lookups | 9 | 0.54% | 0.013728 | 0.095917 | 0.008548 | 0.124777 | 0.242969 |
| Windows | 1 | 0.23% | 0.000152 | 0.040949 | 0.000549 | 0.000053 | 0.041702 |
| **All common answers** | 109 | 100.00% | 0.037558 | 17.818578 | 0.074276 | 0.219060 | 18.149472 |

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
| TPC-H (21) | 9.635007 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.579161 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.935304 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 9.635007 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.408216 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.032976 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.111598 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.646117 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.540952 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.349225 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.242969 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.140711 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041702 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 9.635007 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 2.905140 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.304244 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.496536 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.935304 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.440551 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.432689 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 19.392202 | 18.993151 | -0.399051 |
| Including session setup | 19.566599 | 19.163215 | -0.403384 |

**Retain** on the SQL-through-Arrow total.
