## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014616 | 0.014691 | 0.014347 | 0.014635 |
| Context creation | 0.157797 | 0.155400 | 0.155435 | 0.156640 |
| Registration | 0.000908 | 0.000902 | 0.000895 | 0.000907 |
| Session setup | 0.173321 | 0.170992 | 0.170677 | 0.172183 |
| SQL declaration | 0.042399 | 0.043227 | 0.042072 | 0.042419 |
| Engine execution | 13.009787 | 19.507577 | 16.962165 | 11.763382 |
| Other work inside `collect()` | 0.077813 | 0.193190 | 0.068996 | 0.061765 |
| Public `collect()` | 13.087599 | 19.700767 | 17.031161 | 11.825147 |
| Arrow export | 0.281856 | 0.272898 | 0.269869 | 0.275084 |
| Execution through Arrow | 13.369456 | 19.973666 | 17.301030 | 12.100231 |
| **SQL through Arrow** | 13.411855 | 20.016892 | 17.343103 | 12.142650 |
| **With session setup** | 13.585175 | 20.187885 | 17.513780 | 12.314833 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098898 | 0.537189 | 0.655864 | 0.247330 |
| Filters | 10 | 0.135656 | 0.244350 | 0.186717 | 0.086347 |
| Grouping | 25 | 1.170941 | 1.965668 | 1.667466 | 1.150439 |
| Distinct | 5 | 0.163844 | 0.189404 | 0.201464 | 0.147647 |
| Top-K | 9 | 1.105083 | 1.380663 | 1.820504 | 0.789069 |
| Joins | 24 | 1.337074 | 3.294113 | 1.883030 | 1.276394 |
| Sets | 2 | 0.351334 | 0.153719 | 0.341123 | 0.278650 |
| Windows | 1 | 0.040541 | 0.099114 | 0.041751 | 0.043077 |
| Wide scans | 4 | 0.600455 | 0.001088 | 0.785160 | 0.443655 |
| TPC-H | 22 | 8.005961 | 11.642269 | 9.379086 | 7.300773 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.252001 | 0.701029 | 0.804007 | 0.397153 |
| Filters | 10 | 0.143061 | 0.258994 | 0.193329 | 0.092724 |
| Grouping | 25 | 1.239548 | 2.050591 | 1.731440 | 1.213982 |
| Distinct | 5 | 0.167339 | 0.196946 | 0.205560 | 0.150604 |
| Top-K | 9 | 1.112801 | 1.404178 | 1.827128 | 0.794920 |
| Joins | 24 | 1.355904 | 3.329590 | 1.900055 | 1.292418 |
| Sets | 2 | 0.352831 | 0.156471 | 0.342513 | 0.279928 |
| Windows | 1 | 0.041306 | 0.100485 | 0.042407 | 0.043715 |
| Wide scans | 4 | 0.655866 | 0.064817 | 0.838808 | 0.496924 |
| TPC-H | 22 | 8.091198 | 11.753790 | 9.457854 | 7.380281 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014616 | 0.014691 | 0.014347 | 0.014635 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157797 | 0.155400 | 0.155435 | 0.156640 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000908 | 0.000902 | 0.000895 | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173321 | 0.170992 | 0.170677 | 0.172183 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037426 | 0.038590 | 0.037423 | 0.037432 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.387882 | 18.765931 | 16.242273 | 11.128426 | — | — | — |
| Other work inside `collect()` | 0.075637 | 0.188885 | 0.067070 | 0.059881 | — | — | — |
| Public `collect()` | 12.463519 | 18.954816 | 16.309343 | 11.188306 | 2.318495 | — | — |
| Arrow export | 0.227954 | 0.221614 | 0.221031 | 0.223707 | 0.214507 | — | — |
| Execution through Arrow | 12.691473 | 19.176430 | 16.530375 | 11.412013 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 12.728898 | 19.215020 | 16.567798 | 11.449445 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 12.902219 | 19.386012 | 16.738475 | 11.621628 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014616 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157797 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173321 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037426 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.387882 | — | — | — |
| Other work inside `collect()` | 0.075637 | — | — | — |
| Public `collect()` | 12.463519 | 2.318495 | — | — |
| Arrow export | 0.227954 | 0.214507 | — | — |
| Execution through Arrow | 12.691473 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 12.728898 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 12.902219 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 59.88% | 0.004114 | 7.418202 | 0.019043 | 0.001743 | 7.443101 |
| Joins | 24 | 10.79% | 0.003252 | 1.337074 | 0.014123 | 0.001454 | 1.355904 |
| Grouping | 24 | 9.18% | 0.007645 | 1.136796 | 0.013698 | 0.046550 | 1.204689 |
| Top-K | 9 | 8.92% | 0.001085 | 1.105083 | 0.005942 | 0.000692 | 1.112801 |
| Wide scans | 4 | 4.85% | 0.004844 | 0.600455 | 0.004473 | 0.046094 | 0.655866 |
| Sets | 2 | 2.84% | 0.000271 | 0.351334 | 0.001102 | 0.000125 | 0.352831 |
| Distinct | 5 | 1.32% | 0.000619 | 0.163844 | 0.002570 | 0.000305 | 0.167339 |
| Filters | 10 | 1.10% | 0.001442 | 0.135656 | 0.005360 | 0.000603 | 0.143061 |
| Lookups | 9 | 0.80% | 0.014004 | 0.098898 | 0.008768 | 0.130330 | 0.252001 |
| Windows | 1 | 0.33% | 0.000150 | 0.040541 | 0.000558 | 0.000058 | 0.041306 |
| **All common answers** | 109 | 100.00% | 0.037426 | 12.387882 | 0.075637 | 0.227954 | 12.728898 |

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
| TPC-H (21) | 7.443101 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.798346 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.487451 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.443101 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.355904 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.204689 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.112801 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.655866 | 0.245560 | 0.386887 | 0.254965 |
| Sets (2) | 0.352831 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.252001 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.167339 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.143061 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041306 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.443101 | 0.552114 | 0.697298 | 0.739641 |
| Projection & width (12) | 1.507553 | 0.436603 | 0.714045 | 0.591200 |
| Distribution sensitivity (33) | 1.305310 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.099832 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.487451 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.446448 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.439203 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 13.520782 | 13.411855 | -0.108927 |
| Including session setup | 13.694800 | 13.585175 | -0.109624 |

**Retain** on the SQL-through-Arrow total.
