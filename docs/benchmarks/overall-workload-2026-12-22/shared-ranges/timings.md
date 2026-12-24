## ShardLoom by input on the same build

Direct Vortex uses persisted native files. Preparation is separate.
Only the full Parquet workflow determines whether to retain a change.

**Incomplete direct Vortex control.** 5 of 111 calls lack a verified result. No full timing is reported.
- tpch / 2048 MiB / q01 (timeout)
- tpch / 2048 MiB / q05 (timeout)
- tpch / 2048 MiB / q13 (timeout)
- tpch / 2048 MiB / q18 (timeout)
- tpch / 2048 MiB / q21 (timeout)

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014931 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160017 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000924 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175872 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038637 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.557698 | — | — | — |
| Other work inside `collect()` | 0.077196 | — | — | — |
| Public `collect()` | 18.634894 | 2.318495 | — | — |
| Arrow export | 0.222744 | 0.214507 | — | — |
| Execution through Arrow | 18.857638 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 18.896275 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 19.072146 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 54.84% | 0.004237 | 10.176955 | 0.019810 | 0.001771 | 10.202773 |
| Joins | 24 | 18.43% | 0.003406 | 3.420726 | 0.014481 | 0.001437 | 3.440050 |
| Grouping | 24 | 10.89% | 0.007675 | 2.020603 | 0.013592 | 0.044740 | 2.086609 |
| Top-K | 9 | 6.17% | 0.001191 | 1.144360 | 0.006332 | 0.000725 | 1.152608 |
| Wide scans | 4 | 3.23% | 0.005126 | 0.599215 | 0.004455 | 0.045423 | 0.654219 |
| Distinct | 5 | 3.07% | 0.000638 | 0.569768 | 0.002617 | 0.000335 | 0.573358 |
| Sets | 2 | 1.90% | 0.000278 | 0.353034 | 0.001091 | 0.000122 | 0.354524 |
| Filters | 10 | 0.72% | 0.001507 | 0.133229 | 0.005436 | 0.000595 | 0.140768 |
| Lookups | 9 | 0.52% | 0.014436 | 0.097047 | 0.008839 | 0.127537 | 0.247859 |
| Windows | 1 | 0.23% | 0.000142 | 0.042762 | 0.000543 | 0.000059 | 0.043506 |
| **All common answers** | 109 | 100.00% | 0.038637 | 18.557698 | 0.077196 | 0.222744 | 18.896275 |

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
| TPC-H (21) | 10.202773 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.715643 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.977859 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 10.202773 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.440050 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.086609 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.152608 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.654219 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.573358 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.354524 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.247859 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.140768 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.043506 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 10.202773 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 2.923652 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.375364 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.530205 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.977859 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.450343 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.436079 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 19.501098 | 19.796647 | 0.295549 |
| Including session setup | 19.678484 | 19.972518 | 0.294034 |

**Drop** on the SQL-through-Arrow total.
