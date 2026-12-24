## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014890 | 0.014430 | 0.014681 | 0.014604 |
| Context creation | 0.158677 | 0.158309 | 0.155739 | 0.157529 |
| Registration | 0.000919 | 0.000912 | 0.000890 | 0.000907 |
| Session setup | 0.174485 | 0.173651 | 0.171309 | 0.173040 |
| SQL declaration | 0.042621 | 0.043744 | 0.041906 | 0.042354 |
| Engine execution | 11.152020 | 19.357425 | 15.682913 | 10.468477 |
| Other work inside `collect()` | 0.077343 | 0.193563 | 0.067413 | 0.062226 |
| Public `collect()` | 11.229362 | 19.550988 | 15.750326 | 10.530703 |
| Arrow export | 0.276564 | 0.272697 | 0.271047 | 0.275305 |
| Execution through Arrow | 11.505926 | 19.823685 | 16.021373 | 10.806007 |
| **SQL through Arrow** | 11.548547 | 19.867429 | 16.063279 | 10.848362 |
| **With session setup** | 11.723033 | 20.041080 | 16.234589 | 11.021402 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097427 | 0.554653 | 0.652996 | 0.253854 |
| Filters | 10 | 0.134923 | 0.238034 | 0.185498 | 0.086204 |
| Grouping | 25 | 1.176324 | 2.007263 | 1.657471 | 1.156663 |
| Distinct | 5 | 0.163435 | 0.184041 | 0.198910 | 0.147303 |
| Top-K | 9 | 0.562665 | 1.401387 | 1.800318 | 0.794122 |
| Joins | 24 | 1.338149 | 3.355036 | 1.845536 | 1.273876 |
| Sets | 2 | 0.353337 | 0.157299 | 0.337266 | 0.286809 |
| Windows | 1 | 0.038709 | 0.096384 | 0.040513 | 0.041537 |
| Wide scans | 4 | 0.598470 | 0.001097 | 0.774292 | 0.429058 |
| TPC-H | 22 | 6.688579 | 11.362231 | 8.190113 | 5.999049 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251336 | 0.719844 | 0.802134 | 0.404887 |
| Filters | 10 | 0.142459 | 0.252971 | 0.192140 | 0.092811 |
| Grouping | 25 | 1.243023 | 2.092849 | 1.721685 | 1.220548 |
| Distinct | 5 | 0.166860 | 0.191309 | 0.201954 | 0.150348 |
| Top-K | 9 | 0.570545 | 1.424815 | 1.806904 | 0.800047 |
| Joins | 24 | 1.357059 | 3.390913 | 1.862372 | 1.290269 |
| Sets | 2 | 0.354829 | 0.160106 | 0.338619 | 0.288152 |
| Windows | 1 | 0.039439 | 0.097815 | 0.041172 | 0.042179 |
| Wide scans | 4 | 0.653521 | 0.065829 | 0.827408 | 0.482575 |
| TPC-H | 22 | 6.769475 | 11.470978 | 8.268890 | 6.076546 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014890 | 0.014430 | 0.014681 | 0.014604 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158677 | 0.158309 | 0.155739 | 0.157529 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000919 | 0.000912 | 0.000890 | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174485 | 0.173651 | 0.171309 | 0.173040 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037733 | 0.039106 | 0.037317 | 0.037406 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.526690 | 18.592521 | 14.960834 | 9.833588 | — | — | — |
| Other work inside `collect()` | 0.075188 | 0.189346 | 0.065555 | 0.060414 | — | — | — |
| Public `collect()` | 10.601878 | 18.781867 | 15.026388 | 9.894002 | 2.318495 | — | — |
| Arrow export | 0.226773 | 0.223805 | 0.222022 | 0.225930 | 0.214507 | — | — |
| Execution through Arrow | 10.828651 | 19.005672 | 15.248410 | 10.119932 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.866384 | 19.044779 | 15.285727 | 10.157338 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.040869 | 19.218429 | 15.457036 | 10.330378 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014890 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158677 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000919 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174485 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037733 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.526690 | — | — | — |
| Other work inside `collect()` | 0.075188 | — | — | — |
| Public `collect()` | 10.601878 | 2.318495 | — | — |
| Arrow export | 0.226773 | 0.214507 | — | — |
| Execution through Arrow | 10.828651 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.866384 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.040869 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 57.92% | 0.004084 | 6.096988 | 0.018899 | 0.001816 | 6.121787 |
| Joins | 24 | 12.71% | 0.003253 | 1.338149 | 0.014115 | 0.001542 | 1.357059 |
| Grouping | 24 | 10.85% | 0.007674 | 1.142585 | 0.013486 | 0.044804 | 1.208549 |
| Wide scans | 4 | 5.69% | 0.005121 | 0.598470 | 0.004429 | 0.045502 | 0.653521 |
| Top-K | 9 | 5.35% | 0.001094 | 0.562665 | 0.006035 | 0.000751 | 0.570545 |
| Sets | 2 | 3.36% | 0.000253 | 0.353337 | 0.001102 | 0.000137 | 0.354829 |
| Distinct | 5 | 1.55% | 0.000607 | 0.163435 | 0.002516 | 0.000302 | 0.166860 |
| Filters | 10 | 1.28% | 0.001462 | 0.134923 | 0.005460 | 0.000613 | 0.142459 |
| Lookups | 9 | 0.93% | 0.014046 | 0.097427 | 0.008611 | 0.131252 | 0.251336 |
| Windows | 1 | 0.37% | 0.000139 | 0.038709 | 0.000535 | 0.000056 | 0.039439 |
| **All common answers** | 109 | 100.00% | 0.037733 | 10.526690 | 0.075188 | 0.226773 | 10.866384 |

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
| TPC-H (21) | 6.121787 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.257362 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.487235 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 6.121787 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.357059 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.208549 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.653521 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.570545 | 0.259313 | 0.410632 | 0.390498 |
| Sets (2) | 0.354829 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.251336 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.166860 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142459 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039439 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 6.121787 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.310801 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.099317 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.961208 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.487235 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.444543 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.441494 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 11.695604 | 11.548547 | -0.147057 |
| Including session setup | 11.869214 | 11.723033 | -0.146181 |

**Retain** on the SQL-through-Arrow total.
