## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014780 | 0.014438 | 0.014713 | 0.014658 |
| Context creation | 0.159403 | 0.156119 | 0.155469 | 0.157985 |
| Registration | 0.000915 | 0.000893 | 0.000888 | 0.000919 |
| Session setup | 0.175098 | 0.171451 | 0.171069 | 0.173562 |
| SQL declaration | 0.043283 | 0.043926 | 0.042481 | 0.042603 |
| Engine execution | 11.449511 | 19.082285 | 15.777544 | 10.640433 |
| Other work inside `collect()` | 0.078493 | 0.195099 | 0.067847 | 0.062323 |
| Public `collect()` | 11.528004 | 19.277384 | 15.845390 | 10.702756 |
| Arrow export | 0.284504 | 0.271243 | 0.270405 | 0.277054 |
| Execution through Arrow | 11.812509 | 19.548627 | 16.115796 | 10.979810 |
| **SQL through Arrow** | 11.855792 | 19.592553 | 16.158276 | 11.022413 |
| **With session setup** | 12.030890 | 19.764004 | 16.329346 | 11.195975 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096792 | 0.551024 | 0.656304 | 0.258683 |
| Filters | 10 | 0.135139 | 0.243100 | 0.184639 | 0.088310 |
| Grouping | 25 | 1.194886 | 1.978585 | 1.652912 | 1.159582 |
| Distinct | 5 | 0.166663 | 0.185172 | 0.197593 | 0.149462 |
| Top-K | 9 | 0.569085 | 1.389560 | 1.837804 | 0.793910 |
| Joins | 24 | 1.355479 | 3.285159 | 1.843740 | 1.276633 |
| Sets | 2 | 0.350219 | 0.157613 | 0.339869 | 0.287506 |
| Windows | 1 | 0.039787 | 0.095166 | 0.041638 | 0.041556 |
| Wide scans | 4 | 0.593090 | 0.001065 | 0.780066 | 0.432209 |
| TPC-H | 22 | 6.948370 | 11.195841 | 8.242978 | 6.152582 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251243 | 0.717741 | 0.805461 | 0.412105 |
| Filters | 10 | 0.142729 | 0.257977 | 0.191391 | 0.094848 |
| Grouping | 25 | 1.265839 | 2.061235 | 1.717516 | 1.223390 |
| Distinct | 5 | 0.170158 | 0.192728 | 0.200671 | 0.152481 |
| Top-K | 9 | 0.576990 | 1.413355 | 1.844571 | 0.799737 |
| Joins | 24 | 1.374640 | 3.321088 | 1.860649 | 1.293089 |
| Sets | 2 | 0.351754 | 0.160457 | 0.341279 | 0.288820 |
| Windows | 1 | 0.040512 | 0.096568 | 0.042283 | 0.042199 |
| Wide scans | 4 | 0.648876 | 0.065382 | 0.832791 | 0.485637 |
| TPC-H | 22 | 7.033051 | 11.306021 | 8.321664 | 6.230107 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014780 | 0.014438 | 0.014713 | 0.014658 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159403 | 0.156119 | 0.155469 | 0.157985 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000915 | 0.000893 | 0.000888 | 0.000919 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175098 | 0.171451 | 0.171069 | 0.173562 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037774 | 0.039094 | 0.037862 | 0.037603 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.731521 | 18.342945 | 15.063115 | 10.001753 | — | — | — |
| Other work inside `collect()` | 0.076185 | 0.190797 | 0.065940 | 0.060462 | — | — | — |
| Public `collect()` | 10.807706 | 18.533742 | 15.129055 | 10.062215 | 2.318495 | — | — |
| Arrow export | 0.232050 | 0.222367 | 0.221496 | 0.227920 | 0.214507 | — | — |
| Execution through Arrow | 11.039756 | 18.756109 | 15.350551 | 10.290134 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.077530 | 18.795203 | 15.388413 | 10.327737 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.252628 | 18.966654 | 15.559482 | 10.501299 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014780 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159403 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000915 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175098 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037774 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.731521 | — | — | — |
| Other work inside `collect()` | 0.076185 | — | — | — |
| Public `collect()` | 10.807706 | 2.318495 | — | — |
| Arrow export | 0.232050 | 0.214507 | — | — |
| Execution through Arrow | 11.039756 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.077530 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.252628 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 58.37% | 0.004227 | 6.264333 | 0.019124 | 0.001793 | 6.289477 |
| Joins | 24 | 12.63% | 0.003273 | 1.355479 | 0.014329 | 0.001559 | 1.374640 |
| Grouping | 24 | 10.82% | 0.007673 | 1.160933 | 0.013672 | 0.048875 | 1.231152 |
| Wide scans | 4 | 5.53% | 0.004916 | 0.593090 | 0.004469 | 0.046401 | 0.648876 |
| Top-K | 9 | 5.30% | 0.001097 | 0.569085 | 0.006075 | 0.000733 | 0.576990 |
| Sets | 2 | 3.26% | 0.000284 | 0.350219 | 0.001120 | 0.000132 | 0.351754 |
| Distinct | 5 | 1.55% | 0.000599 | 0.166663 | 0.002591 | 0.000304 | 0.170158 |
| Filters | 10 | 1.26% | 0.001490 | 0.135139 | 0.005473 | 0.000627 | 0.142729 |
| Lookups | 9 | 0.90% | 0.014076 | 0.096792 | 0.008804 | 0.131571 | 0.251243 |
| Windows | 1 | 0.37% | 0.000141 | 0.039787 | 0.000530 | 0.000054 | 0.040512 |
| **All common answers** | 109 | 100.00% | 0.037774 | 10.731521 | 0.076185 | 0.232050 | 11.077530 |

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
| TPC-H (21) | 6.289477 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.247990 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.540063 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 6.289477 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.374640 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.231152 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.648876 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.576990 | 0.259313 | 0.410632 | 0.390498 |
| Sets (2) | 0.351754 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.251243 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.170158 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142729 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040512 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 6.289477 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.307245 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.101179 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.957225 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.540063 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.443952 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.438389 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 11.695604 | 11.855792 | 0.160188 |
| Including session setup | 11.869214 | 12.030890 | 0.161676 |

**Drop** on the SQL-through-Arrow total.
