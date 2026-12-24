## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014409 | 0.014471 | 0.014531 | 0.014539 |
| Context creation | 0.137520 | 0.136908 | 0.138641 | 0.137815 |
| Registration | 0.000325 | 0.000318 | 0.000325 | 0.000327 |
| Session setup | 0.152253 | 0.151698 | 0.153496 | 0.152682 |
| SQL declaration | 0.042910 | 0.044427 | 0.042652 | 0.043093 |
| Engine execution | 13.597754 | 19.792910 | 17.541612 | 12.433896 |
| Other work inside `collect()` | 0.077816 | 0.193709 | 0.068746 | 0.062480 |
| Public `collect()` | 13.675569 | 19.986618 | 17.610358 | 12.496376 |
| Arrow export | 0.280811 | 0.274616 | 0.276344 | 0.283658 |
| Execution through Arrow | 13.956381 | 20.261234 | 17.886702 | 12.780034 |
| **SQL through Arrow** | 13.999291 | 20.305661 | 17.929354 | 12.823127 |
| **With session setup** | 14.151544 | 20.457359 | 18.082850 | 12.975808 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096873 | 0.537644 | 0.664074 | 0.260088 |
| Filters | 10 | 0.135089 | 0.243293 | 0.187531 | 0.088268 |
| Grouping | 25 | 1.328186 | 2.111637 | 1.803218 | 1.333299 |
| Distinct | 5 | 0.550939 | 0.179561 | 0.684265 | 0.548482 |
| Top-K | 9 | 1.122932 | 1.386251 | 1.815749 | 0.825544 |
| Joins | 24 | 1.349375 | 3.352263 | 1.862237 | 1.278200 |
| Sets | 2 | 0.353843 | 0.154812 | 0.341571 | 0.287104 |
| Windows | 1 | 0.038229 | 0.094411 | 0.040478 | 0.040511 |
| Wide scans | 4 | 0.607212 | 0.001052 | 0.809815 | 0.459367 |
| TPC-H | 22 | 8.015075 | 11.731984 | 9.332673 | 7.313033 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.253824 | 0.705252 | 0.813987 | 0.416523 |
| Filters | 10 | 0.142532 | 0.257990 | 0.194302 | 0.094797 |
| Grouping | 25 | 1.395611 | 2.197542 | 1.868081 | 1.397491 |
| Distinct | 5 | 0.554504 | 0.187141 | 0.687456 | 0.551546 |
| Top-K | 9 | 1.130936 | 1.409607 | 1.822530 | 0.831642 |
| Joins | 24 | 1.368315 | 3.388382 | 1.879330 | 1.294624 |
| Sets | 2 | 0.355406 | 0.157632 | 0.342935 | 0.288456 |
| Windows | 1 | 0.038988 | 0.095796 | 0.041145 | 0.041149 |
| Wide scans | 4 | 0.661919 | 0.065181 | 0.864292 | 0.513331 |
| TPC-H | 22 | 8.097255 | 11.841138 | 9.415295 | 7.393567 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014409 | 0.014471 | 0.014531 | 0.014539 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.137520 | 0.136908 | 0.138641 | 0.137815 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000325 | 0.000318 | 0.000325 | 0.000327 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.152253 | 0.151698 | 0.153496 | 0.152682 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038162 | 0.039657 | 0.037923 | 0.038369 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.976484 | 19.023822 | 16.820910 | 11.802270 | — | — | — |
| Other work inside `collect()` | 0.075695 | 0.189396 | 0.066840 | 0.060668 | — | — | — |
| Public `collect()` | 13.052179 | 19.213218 | 16.887750 | 11.862938 | 2.318495 | — | — |
| Arrow export | 0.229554 | 0.225907 | 0.223856 | 0.230915 | 0.214507 | — | — |
| Execution through Arrow | 13.281733 | 19.439125 | 17.111607 | 12.093853 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.319895 | 19.478782 | 17.149530 | 12.132222 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.472149 | 19.630480 | 17.303026 | 12.284904 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014409 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.137520 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000325 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.152253 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038162 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.976484 | — | — | — |
| Other work inside `collect()` | 0.075695 | — | — | — |
| Public `collect()` | 13.052179 | 2.318495 | — | — |
| Arrow export | 0.229554 | 0.214507 | — | — |
| Execution through Arrow | 13.281733 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.319895 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.472149 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 57.24% | 0.004078 | 7.427782 | 0.018919 | 0.001755 | 7.452533 |
| Joins | 24 | 10.40% | 0.003278 | 1.349375 | 0.014154 | 0.001509 | 1.368315 |
| Grouping | 24 | 9.97% | 0.007702 | 1.294209 | 0.013503 | 0.045524 | 1.360938 |
| Top-K | 9 | 8.65% | 0.001142 | 1.122932 | 0.006134 | 0.000728 | 1.130936 |
| Wide scans | 4 | 4.68% | 0.004967 | 0.607212 | 0.004477 | 0.045263 | 0.661919 |
| Distinct | 5 | 4.25% | 0.000630 | 0.550939 | 0.002618 | 0.000316 | 0.554504 |
| Sets | 2 | 2.73% | 0.000277 | 0.353843 | 0.001155 | 0.000131 | 0.355406 |
| Filters | 10 | 1.04% | 0.001450 | 0.135089 | 0.005395 | 0.000598 | 0.142532 |
| Lookups | 9 | 0.75% | 0.014490 | 0.096873 | 0.008789 | 0.133672 | 0.253824 |
| Windows | 1 | 0.29% | 0.000148 | 0.038229 | 0.000552 | 0.000059 | 0.038988 |
| **All common answers** | 109 | 100.00% | 0.038162 | 12.976484 | 0.075695 | 0.229554 | 13.319895 |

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
| TPC-H (21) | 7.452533 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.230461 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.636902 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.452533 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.368315 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.360938 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.130936 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.661919 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.554504 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.355406 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.253824 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.142532 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.038988 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.452533 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.702137 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.528961 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.111704 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.636902 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.445122 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.442537 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 13.865002 | 13.999291 | 0.134289 |
| Including session setup | 14.037781 | 14.151544 | 0.113763 |

**Drop** on the SQL-through-Arrow total.
