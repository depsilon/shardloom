## ShardLoom by input on the same build

Direct Vortex uses persisted native files. Preparation is separate.
Only the full Parquet workflow determines whether to retain a change.

**Incomplete direct Vortex control.** 12 of 111 calls lack a verified result. No full timing is reported.
- skew / 2048 MiB / filtered_top (timeout)
- wide / 2048 MiB / top_1 (timeout)
- wide / 2048 MiB / top_4 (timeout)
- wide / 2048 MiB / top_16 (timeout)
- wide / 2048 MiB / top_32 (timeout)
- uniform / 256 MiB / pair_group (error)
- tpch / 2048 MiB / q01 (timeout)
- tpch / 2048 MiB / q05 (timeout)
- tpch / 2048 MiB / q06 (timeout)
- tpch / 2048 MiB / q13 (timeout)
- tpch / 2048 MiB / q18 (timeout)
- tpch / 2048 MiB / q21 (timeout)

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014913 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161534 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000939 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177386 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038130 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.324175 | — | — | — |
| Other work inside `collect()` | 0.075886 | — | — | — |
| Public `collect()` | 18.400061 | 2.318495 | — | — |
| Arrow export | 0.221479 | 0.214507 | — | — |
| Execution through Arrow | 18.621540 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 18.659669 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 18.837056 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 55.00% | 0.004109 | 10.078177 | 0.019579 | 0.001805 | 10.103669 |
| Joins | 24 | 18.74% | 0.003175 | 3.433767 | 0.013917 | 0.001450 | 3.452309 |
| Grouping | 24 | 10.62% | 0.007639 | 1.945843 | 0.013409 | 0.044952 | 2.011843 |
| Top-K | 9 | 6.06% | 0.001093 | 1.110150 | 0.006175 | 0.000712 | 1.118129 |
| Wide scans | 4 | 3.22% | 0.005288 | 0.590516 | 0.004582 | 0.043665 | 0.644052 |
| Distinct | 5 | 2.95% | 0.000642 | 0.540981 | 0.002582 | 0.000321 | 0.544527 |
| Sets | 2 | 1.94% | 0.000289 | 0.355194 | 0.001147 | 0.000137 | 0.356767 |
| Filters | 10 | 0.71% | 0.001399 | 0.130172 | 0.005237 | 0.000606 | 0.137413 |
| Lookups | 9 | 0.53% | 0.014355 | 0.097287 | 0.008725 | 0.127778 | 0.248145 |
| Windows | 1 | 0.23% | 0.000141 | 0.042089 | 0.000534 | 0.000052 | 0.042815 |
| **All common answers** | 109 | 100.00% | 0.038130 | 18.324175 | 0.075886 | 0.221479 | 18.659669 |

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
| TPC-H (21) | 10.103669 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.607364 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.948636 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 10.103669 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.452309 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.011843 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.118129 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.644052 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.544527 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.356767 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.248145 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137413 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042815 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 10.103669 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 2.936323 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.294545 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.497354 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.948636 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.446567 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.432576 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 28.382157 | 19.501098 | -8.881060 |
| Including session setup | 28.588340 | 19.678484 | -8.909856 |

**Retain** on the SQL-through-Arrow total.
