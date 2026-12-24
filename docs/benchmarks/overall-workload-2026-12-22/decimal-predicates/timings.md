## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014633 | 0.014471 | 0.014462 | 0.014805 |
| Context creation | 0.157656 | 0.155595 | 0.155982 | 0.157714 |
| Registration | 0.000907 | 0.000883 | 0.000902 | 0.000911 |
| Session setup | 0.173196 | 0.170949 | 0.171346 | 0.173430 |
| SQL declaration | 0.042657 | 0.043709 | 0.042090 | 0.041786 |
| Engine execution | 11.712064 | 18.963508 | 16.280955 | 11.135920 |
| Other work inside `collect()` | 0.077854 | 0.192843 | 0.067553 | 0.061952 |
| Public `collect()` | 11.789918 | 19.156351 | 16.348508 | 11.197872 |
| Arrow export | 0.276808 | 0.269938 | 0.269617 | 0.270623 |
| Execution through Arrow | 12.066726 | 19.426289 | 16.618125 | 11.468495 |
| **SQL through Arrow** | 12.109383 | 19.469998 | 16.660215 | 11.510282 |
| **With session setup** | 12.282579 | 19.640948 | 16.831561 | 11.683711 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.099319 | 0.554931 | 0.655992 | 0.248613 |
| Filters | 10 | 0.133901 | 0.239054 | 0.185747 | 0.085076 |
| Grouping | 25 | 1.163183 | 1.980110 | 1.648331 | 1.147047 |
| Distinct | 5 | 0.162206 | 0.184448 | 0.199537 | 0.148070 |
| Top-K | 9 | 0.558682 | 1.391871 | 1.807103 | 0.801159 |
| Joins | 24 | 1.335389 | 3.347288 | 1.862457 | 1.258093 |
| Sets | 2 | 0.355790 | 0.156907 | 0.336685 | 0.281601 |
| Windows | 1 | 0.040182 | 0.095213 | 0.040738 | 0.044120 |
| Wide scans | 4 | 0.592903 | 0.001036 | 0.801869 | 0.430642 |
| TPC-H | 22 | 7.270509 | 11.012650 | 8.742496 | 6.691497 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.254687 | 0.719891 | 0.805121 | 0.395948 |
| Filters | 10 | 0.141317 | 0.253844 | 0.192372 | 0.091499 |
| Grouping | 25 | 1.229651 | 2.062052 | 1.712366 | 1.209989 |
| Distinct | 5 | 0.165675 | 0.191813 | 0.202620 | 0.151030 |
| Top-K | 9 | 0.566571 | 1.415389 | 1.813817 | 0.806952 |
| Joins | 24 | 1.354507 | 3.382982 | 1.879247 | 1.274644 |
| Sets | 2 | 0.357528 | 0.159651 | 0.337988 | 0.282863 |
| Windows | 1 | 0.040926 | 0.096602 | 0.041404 | 0.044767 |
| Wide scans | 4 | 0.648219 | 0.064847 | 0.853572 | 0.483820 |
| TPC-H | 22 | 7.350304 | 11.122925 | 8.821709 | 6.768768 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014633 | 0.014471 | 0.014462 | 0.014805 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157656 | 0.155595 | 0.155982 | 0.157714 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000907 | 0.000883 | 0.000902 | 0.000911 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173196 | 0.170949 | 0.171346 | 0.173430 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037824 | 0.039015 | 0.037442 | 0.036807 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 11.108421 | 18.237477 | 15.569645 | 10.512485 | — | — | — |
| Other work inside `collect()` | 0.075723 | 0.188629 | 0.065621 | 0.060072 | — | — | — |
| Public `collect()` | 11.184144 | 18.426106 | 15.635265 | 10.572557 | 2.318495 | — | — |
| Arrow export | 0.228162 | 0.219759 | 0.220294 | 0.221516 | 0.214507 | — | — |
| Execution through Arrow | 11.412306 | 18.645865 | 15.855560 | 10.794073 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.450130 | 18.684880 | 15.893002 | 10.830880 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.623326 | 18.855829 | 16.064348 | 11.004310 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014633 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157656 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173196 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037824 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 11.108421 | — | — | — |
| Other work inside `collect()` | 0.075723 | — | — | — |
| Public `collect()` | 11.184144 | 2.318495 | — | — |
| Arrow export | 0.228162 | 0.214507 | — | — |
| Execution through Arrow | 11.412306 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.450130 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.623326 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 60.32% | 0.004142 | 6.700424 | 0.018944 | 0.001813 | 6.725323 |
| Joins | 24 | 12.02% | 0.003319 | 1.335389 | 0.014296 | 0.001503 | 1.354507 |
| Grouping | 24 | 10.17% | 0.007558 | 1.129625 | 0.013482 | 0.044714 | 1.195379 |
| Wide scans | 4 | 5.34% | 0.005012 | 0.592903 | 0.004441 | 0.045862 | 0.648219 |
| Top-K | 9 | 5.03% | 0.001123 | 0.558682 | 0.006058 | 0.000708 | 0.566571 |
| Sets | 2 | 3.20% | 0.000359 | 0.355790 | 0.001250 | 0.000129 | 0.357528 |
| Distinct | 5 | 1.46% | 0.000616 | 0.162206 | 0.002561 | 0.000291 | 0.165675 |
| Filters | 10 | 1.21% | 0.001462 | 0.133901 | 0.005357 | 0.000597 | 0.141317 |
| Lookups | 9 | 0.89% | 0.014091 | 0.099319 | 0.008784 | 0.132493 | 0.254687 |
| Windows | 1 | 0.36% | 0.000142 | 0.040182 | 0.000550 | 0.000052 | 0.040926 |
| **All common answers** | 109 | 100.00% | 0.037824 | 11.108421 | 0.075723 | 0.228162 | 11.450130 |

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
| TPC-H (21) | 6.725323 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.242306 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.482501 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 6.725323 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.354507 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.195379 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.648219 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566571 | 0.259313 | 0.410632 | 0.390498 |
| Sets (2) | 0.357528 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.254687 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.165675 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.141317 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040926 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 6.725323 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.296578 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.096784 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.955283 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.482501 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.449185 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.444476 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 12.456216 | 12.109383 | -0.346833 |
| Including session setup | 12.630569 | 12.282579 | -0.347990 |

**Retain** on the SQL-through-Arrow total.
