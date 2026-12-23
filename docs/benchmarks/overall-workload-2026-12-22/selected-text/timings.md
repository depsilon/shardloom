## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

**Incomplete Direct Vortex.** 1 of 111 calls lack a verified answer. This input has no full timing.
- tpch / 2048 MiB / q21 (timeout)

| Clock in seconds, 111 calls | Parquet | ORC | Arrow IPC |
| --- | ---: | ---: | ---: |
| Imports | 0.014674 | 0.014648 | 0.014748 |
| Context creation | 0.159918 | 0.158432 | 0.159617 |
| Registration | 0.000913 | 0.000908 | 0.000940 |
| Session setup | 0.175505 | 0.173988 | 0.175306 |
| SQL declaration | 0.044966 | 0.044429 | 0.044224 |
| Engine execution | 19.764908 | 26.144925 | 18.537870 |
| Other work inside `collect()` | 0.082227 | 0.072617 | 0.066187 |
| Public `collect()` | 19.847135 | 26.217542 | 18.604057 |
| Arrow export | 0.283688 | 0.275630 | 0.284966 |
| Execution through Arrow | 20.130822 | 26.493172 | 18.889023 |
| **SQL through Arrow** | 20.175788 | 26.537601 | 18.933247 |
| **With session setup** | 20.351293 | 26.711589 | 19.108553 |

### Engine execution by family, seconds

| Family | Cases | Parquet | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096766 | 0.826861 | 0.256645 |
| Filters | 10 | 0.140336 | 0.252252 | 0.087872 |
| Grouping | 25 | 2.230558 | 3.248926 | 2.236861 |
| Distinct | 5 | 0.574521 | 0.735391 | 0.553566 |
| Top-K | 9 | 1.127755 | 2.701193 | 0.831652 |
| Joins | 24 | 3.501568 | 4.231214 | 3.308733 |
| Sets | 2 | 0.367159 | 0.398223 | 0.289492 |
| Windows | 1 | 0.042985 | 0.042920 | 0.043639 |
| Wide scans | 4 | 0.619602 | 1.011155 | 0.435620 |
| TPC-H | 22 | 11.063659 | 12.696790 | 10.493790 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.254701 | 0.978871 | 0.413119 |
| Filters | 10 | 0.148344 | 0.259360 | 0.094605 |
| Grouping | 25 | 2.300391 | 3.317253 | 2.302930 |
| Distinct | 5 | 0.578611 | 0.738922 | 0.556940 |
| Top-K | 9 | 1.136098 | 2.708476 | 0.838356 |
| Joins | 24 | 3.522080 | 4.249963 | 3.326656 |
| Sets | 2 | 0.368926 | 0.399741 | 0.290907 |
| Windows | 1 | 0.043826 | 0.043623 | 0.044380 |
| Wide scans | 4 | 0.676545 | 1.066153 | 0.493150 |
| TPC-H | 22 | 11.146267 | 12.775241 | 10.572204 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014674 | 0.014648 | 0.014748 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159918 | 0.158432 | 0.159617 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000913 | 0.000908 | 0.000940 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175505 | 0.173988 | 0.175306 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040121 | 0.039649 | 0.039255 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.943586 | 25.167246 | 17.688913 | — | — | — |
| Other work inside `collect()` | 0.080012 | 0.070672 | 0.064327 | — | — | — |
| Public `collect()` | 19.023598 | 25.237918 | 17.753240 | 2.318495 | — | — |
| Arrow export | 0.233795 | 0.228515 | 0.235616 | 0.214507 | — | — |
| Execution through Arrow | 19.257393 | 25.466433 | 17.988856 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 19.297514 | 25.506082 | 18.028111 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 19.473019 | 25.680070 | 18.203417 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014674 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159918 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000913 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175505 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040121 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.943586 | — | — | — |
| Other work inside `collect()` | 0.080012 | — | — | — |
| Public `collect()` | 19.023598 | 2.318495 | — | — |
| Arrow export | 0.233795 | 0.214507 | — | — |
| Execution through Arrow | 19.257393 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 19.297514 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 19.473019 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 54.25% | 0.004383 | 10.276228 | 0.020172 | 0.001963 | 10.302744 |
| Joins | 24 | 18.48% | 0.003776 | 3.501568 | 0.015045 | 0.001692 | 3.522080 |
| Grouping | 24 | 11.60% | 0.008125 | 2.196667 | 0.014318 | 0.046529 | 2.265639 |
| Top-K | 9 | 5.95% | 0.001223 | 1.127755 | 0.006340 | 0.000780 | 1.136098 |
| Wide scans | 4 | 3.27% | 0.005051 | 0.619602 | 0.004588 | 0.047304 | 0.676545 |
| Distinct | 5 | 3.03% | 0.000872 | 0.574521 | 0.002851 | 0.000367 | 0.578611 |
| Sets | 2 | 1.94% | 0.000315 | 0.367159 | 0.001294 | 0.000159 | 0.368926 |
| Filters | 10 | 0.74% | 0.001616 | 0.140336 | 0.005748 | 0.000644 | 0.148344 |
| Lookups | 9 | 0.51% | 0.014593 | 0.096766 | 0.009052 | 0.134290 | 0.254701 |
| Windows | 1 | 0.23% | 0.000168 | 0.042985 | 0.000606 | 0.000067 | 0.043826 |
| **All common answers** | 109 | 100.00% | 0.040121 | 18.943586 | 0.080012 | 0.233795 | 19.297514 |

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
| TPC-H (21) | 10.302744 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 8.004918 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.989851 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 10.302744 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.522080 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.265639 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.136098 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.676545 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.578611 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.368926 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.254701 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148344 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.043826 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 10.302744 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 3.002505 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.552031 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.543578 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.989851 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.460145 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.446659 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 18.993151 | 20.175788 | 1.182637 |
| Including session setup | 19.163215 | 20.351293 | 1.188078 |

**Drop** on the SQL-through-Arrow total.
