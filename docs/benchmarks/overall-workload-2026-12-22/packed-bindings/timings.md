## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014696 | 0.014710 | 0.014771 | 0.014812 |
| Context creation | 0.160226 | 0.158702 | 0.160969 | 0.160878 |
| Registration | 0.000951 | 0.000912 | 0.001102 | 0.000935 |
| Session setup | 0.175872 | 0.174324 | 0.176841 | 0.176625 |
| SQL declaration | 0.044833 | 0.045700 | 0.047371 | 0.045202 |
| Engine execution | 19.504209 | 27.906910 | 26.342837 | 18.788872 |
| Other work inside `collect()` | 0.083016 | 0.198865 | 0.074455 | 0.067626 |
| Public `collect()` | 19.587225 | 28.105775 | 26.417292 | 18.856499 |
| Arrow export | 0.277894 | 0.274145 | 0.282304 | 0.286016 |
| Execution through Arrow | 19.865119 | 28.379919 | 26.699596 | 19.142515 |
| **SQL through Arrow** | 19.909952 | 28.425620 | 26.746967 | 19.187717 |
| **With session setup** | 20.085824 | 28.599944 | 26.923808 | 19.364342 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097195 | 0.558646 | 0.826658 | 0.275826 |
| Filters | 10 | 0.138352 | 0.243159 | 0.252576 | 0.088799 |
| Grouping | 25 | 2.149376 | 3.312693 | 3.232909 | 2.288421 |
| Distinct | 5 | 0.573797 | 0.185175 | 0.755501 | 0.602953 |
| Top-K | 9 | 1.129037 | 1.419899 | 2.675537 | 0.838288 |
| Joins | 24 | 3.469070 | 5.039979 | 4.222277 | 3.319438 |
| Sets | 2 | 0.357234 | 0.160214 | 0.395980 | 0.286360 |
| Windows | 1 | 0.040494 | 0.096509 | 0.043432 | 0.045063 |
| Wide scans | 4 | 0.616619 | 0.001072 | 1.027814 | 0.454663 |
| TPC-H | 22 | 10.933033 | 16.889564 | 12.910151 | 10.589061 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.252171 | 0.727889 | 0.982230 | 0.432246 |
| Filters | 10 | 0.146320 | 0.258477 | 0.259671 | 0.095738 |
| Grouping | 25 | 2.220139 | 3.397605 | 3.301691 | 2.358986 |
| Distinct | 5 | 0.577585 | 0.192860 | 0.758981 | 0.606378 |
| Top-K | 9 | 1.137501 | 1.444134 | 2.683027 | 0.844951 |
| Joins | 24 | 3.489030 | 5.077619 | 4.241843 | 3.337625 |
| Sets | 2 | 0.358866 | 0.163108 | 0.397487 | 0.287815 |
| Windows | 1 | 0.041345 | 0.097966 | 0.044171 | 0.045814 |
| Wide scans | 4 | 0.672404 | 0.065923 | 1.085399 | 0.509783 |
| TPC-H | 22 | 11.014591 | 17.000039 | 12.992468 | 10.668381 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014696 | 0.014710 | 0.014771 | 0.014812 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160226 | 0.158702 | 0.160969 | 0.160878 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000951 | 0.000912 | 0.001102 | 0.000935 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175872 | 0.174324 | 0.176841 | 0.176625 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040031 | 0.040941 | 0.042458 | 0.040353 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.659519 | 26.933501 | 25.363410 | 17.921363 | — | — | — |
| Other work inside `collect()` | 0.080897 | 0.194566 | 0.072322 | 0.065746 | — | — | — |
| Public `collect()` | 18.740416 | 27.128067 | 25.435732 | 17.987109 | 2.318495 | — | — |
| Arrow export | 0.228722 | 0.225436 | 0.232162 | 0.236468 | 0.214507 | — | — |
| Execution through Arrow | 18.969138 | 27.353503 | 25.667894 | 18.223578 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 19.009169 | 27.394444 | 25.710352 | 18.263931 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 19.185041 | 27.568768 | 25.887193 | 18.440556 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014696 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160226 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000951 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175872 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040031 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.659519 | — | — | — |
| Other work inside `collect()` | 0.080897 | — | — | — |
| Public `collect()` | 18.740416 | 2.318495 | — | — |
| Arrow export | 0.228722 | 0.214507 | — | — |
| Execution through Arrow | 18.969138 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 19.009169 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 19.185041 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 54.25% | 0.004450 | 10.121920 | 0.019882 | 0.001914 | 10.148167 |
| Joins | 24 | 18.59% | 0.003582 | 3.469070 | 0.014700 | 0.001678 | 3.489030 |
| Grouping | 24 | 11.34% | 0.008062 | 2.115799 | 0.015968 | 0.045950 | 2.185780 |
| Top-K | 9 | 6.05% | 0.001308 | 1.129037 | 0.006351 | 0.000805 | 1.137501 |
| Wide scans | 4 | 3.30% | 0.005340 | 0.616619 | 0.004685 | 0.045760 | 0.672404 |
| Distinct | 5 | 3.08% | 0.000681 | 0.573797 | 0.002743 | 0.000364 | 0.577585 |
| Sets | 2 | 1.91% | 0.000298 | 0.357234 | 0.001190 | 0.000144 | 0.358866 |
| Filters | 10 | 0.74% | 0.001566 | 0.138352 | 0.005747 | 0.000654 | 0.146320 |
| Lookups | 9 | 0.52% | 0.014584 | 0.097195 | 0.009025 | 0.131366 | 0.252171 |
| Windows | 1 | 0.22% | 0.000159 | 0.040494 | 0.000606 | 0.000086 | 0.041345 |
| **All common answers** | 109 | 100.00% | 0.040031 | 18.659519 | 0.080897 | 0.228722 | 19.009169 |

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
| TPC-H (21) | 10.148167 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.881147 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.979855 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 10.148167 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.489030 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.185780 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.137501 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.672404 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.577585 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.358866 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.252171 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.146320 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041345 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 10.148167 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 2.971585 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.473845 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.541782 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.979855 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.448410 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.445526 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 18.993151 | 19.909952 | 0.916801 |
| Including session setup | 19.163215 | 20.085824 | 0.922609 |

**Drop** on the SQL-through-Arrow total.
