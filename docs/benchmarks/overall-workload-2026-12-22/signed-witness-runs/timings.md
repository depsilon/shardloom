## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014695 | 0.014527 | 0.014480 | 0.014739 |
| Context creation | 0.158134 | 0.155185 | 0.156359 | 0.158260 |
| Registration | 0.000911 | 0.000887 | 0.000902 | 0.000909 |
| Session setup | 0.173741 | 0.170598 | 0.171741 | 0.173908 |
| SQL declaration | 0.042643 | 0.043664 | 0.042171 | 0.042827 |
| Engine execution | 11.726116 | 19.122647 | 16.337098 | 11.113437 |
| Other work inside `collect()` | 0.077830 | 0.194101 | 0.067996 | 0.062725 |
| Public `collect()` | 11.803945 | 19.316748 | 16.405094 | 11.176162 |
| Arrow export | 0.274626 | 0.272448 | 0.269884 | 0.275885 |
| Execution through Arrow | 12.078572 | 19.589196 | 16.674978 | 11.452047 |
| **SQL through Arrow** | 12.121214 | 19.632860 | 16.717149 | 11.494874 |
| **With session setup** | 12.294955 | 19.803459 | 16.888890 | 11.668782 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098189 | 0.553650 | 0.654075 | 0.251836 |
| Filters | 10 | 0.134021 | 0.240478 | 0.185774 | 0.086248 |
| Grouping | 25 | 1.161917 | 1.986613 | 1.660201 | 1.154505 |
| Distinct | 5 | 0.162659 | 0.187148 | 0.202780 | 0.149352 |
| Top-K | 9 | 0.559206 | 1.399151 | 1.806389 | 0.795230 |
| Joins | 24 | 1.335270 | 3.405927 | 1.888311 | 1.275176 |
| Sets | 2 | 0.354070 | 0.157269 | 0.337552 | 0.286318 |
| Windows | 1 | 0.041628 | 0.101355 | 0.041757 | 0.044557 |
| Wide scans | 4 | 0.593263 | 0.001033 | 0.781230 | 0.441244 |
| TPC-H | 22 | 7.285892 | 11.090023 | 8.779027 | 6.628971 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.249090 | 0.719055 | 0.802495 | 0.404310 |
| Filters | 10 | 0.141550 | 0.255348 | 0.192499 | 0.092806 |
| Grouping | 25 | 1.229448 | 2.072571 | 1.724735 | 1.218951 |
| Distinct | 5 | 0.166067 | 0.194630 | 0.205923 | 0.152365 |
| Top-K | 9 | 0.566999 | 1.422720 | 1.813038 | 0.801119 |
| Joins | 24 | 1.354308 | 3.441877 | 1.905031 | 1.291961 |
| Sets | 2 | 0.355605 | 0.160045 | 0.338978 | 0.287655 |
| Windows | 1 | 0.042360 | 0.102779 | 0.042441 | 0.045211 |
| Wide scans | 4 | 0.648249 | 0.064722 | 0.834138 | 0.494469 |
| TPC-H | 22 | 7.367537 | 11.199113 | 8.857870 | 6.706026 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014695 | 0.014527 | 0.014480 | 0.014739 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158134 | 0.155185 | 0.156359 | 0.158260 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000911 | 0.000887 | 0.000902 | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173741 | 0.170598 | 0.171741 | 0.173908 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037608 | 0.039030 | 0.037561 | 0.037815 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 11.110951 | 18.353146 | 15.616759 | 10.479891 | — | — | — |
| Other work inside `collect()` | 0.075648 | 0.189817 | 0.066041 | 0.060837 | — | — | — |
| Public `collect()` | 11.186599 | 18.542964 | 15.682800 | 10.540728 | 2.318495 | — | — |
| Arrow export | 0.224349 | 0.223251 | 0.220920 | 0.226992 | 0.214507 | — | — |
| Execution through Arrow | 11.410948 | 18.766215 | 15.903720 | 10.767720 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.448555 | 18.805245 | 15.941281 | 10.805535 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.622296 | 18.975844 | 16.113022 | 10.979443 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014695 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158134 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000911 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173741 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037608 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 11.110951 | — | — | — |
| Other work inside `collect()` | 0.075648 | — | — | — |
| Public `collect()` | 11.186599 | 2.318495 | — | — |
| Arrow export | 0.224349 | 0.214507 | — | — |
| Execution through Arrow | 11.410948 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.448555 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.622296 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 60.34% | 0.004109 | 6.703988 | 0.018992 | 0.001780 | 6.728869 |
| Joins | 24 | 12.02% | 0.003299 | 1.335270 | 0.014224 | 0.001515 | 1.354308 |
| Grouping | 24 | 10.16% | 0.007659 | 1.128657 | 0.013572 | 0.045569 | 1.195457 |
| Wide scans | 4 | 5.34% | 0.004845 | 0.593263 | 0.004448 | 0.045694 | 0.648249 |
| Top-K | 9 | 5.03% | 0.001095 | 0.559206 | 0.005999 | 0.000700 | 0.566999 |
| Sets | 2 | 3.19% | 0.000280 | 0.354070 | 0.001125 | 0.000131 | 0.355605 |
| Distinct | 5 | 1.46% | 0.000599 | 0.162659 | 0.002512 | 0.000298 | 0.166067 |
| Filters | 10 | 1.21% | 0.001478 | 0.134021 | 0.005412 | 0.000638 | 0.141550 |
| Lookups | 9 | 0.88% | 0.014102 | 0.098189 | 0.008827 | 0.127973 | 0.249090 |
| Windows | 1 | 0.37% | 0.000143 | 0.041628 | 0.000538 | 0.000050 | 0.042360 |
| **All common answers** | 109 | 100.00% | 0.037608 | 11.110951 | 0.075648 | 0.224349 | 11.448555 |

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
| TPC-H (21) | 6.728869 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.232883 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.486803 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 6.728869 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.354308 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.195457 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.648249 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566999 | 0.259313 | 0.410632 | 0.390498 |
| Sets (2) | 0.355605 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.249090 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.166067 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.141550 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042360 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 6.728869 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.294172 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.097857 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.955994 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.486803 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.443015 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.441846 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 12.109383 | 12.121214 | 0.011831 |
| Including session setup | 12.282579 | 12.294955 | 0.012376 |

**Drop** on the SQL-through-Arrow total.
