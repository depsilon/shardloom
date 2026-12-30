## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014749 | 0.014525 | 0.014523 | 0.014513 |
| Context creation | 0.158935 | 0.156325 | 0.157541 | 0.158104 |
| Registration | 0.000899 | 0.000898 | 0.000902 | 0.000902 |
| Session setup | 0.174583 | 0.171748 | 0.172966 | 0.173519 |
| SQL declaration | 0.043422 | 0.045545 | 0.042772 | 0.042759 |
| Engine execution | 4.267236 | 6.983826 | 5.681357 | 3.661109 |
| Other work inside `collect()` | 0.084385 | 0.207191 | 0.073979 | 0.068714 |
| Public `collect()` | 4.351621 | 7.191017 | 5.755337 | 3.729823 |
| Arrow export | 0.274086 | 0.268905 | 0.267012 | 0.276769 |
| Execution through Arrow | 4.625707 | 7.459922 | 6.022349 | 4.006592 |
| **SQL through Arrow** | 4.669129 | 7.505467 | 6.065121 | 4.049351 |
| **With session setup** | 4.843713 | 7.677216 | 6.238087 | 4.222870 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077821 | 0.492186 | 0.321001 | 0.209563 |
| Filters | 10 | 0.129973 | 0.267267 | 0.159742 | 0.083444 |
| Grouping | 25 | 0.731632 | 1.157429 | 1.032261 | 0.684699 |
| Distinct | 5 | 0.058427 | 0.087987 | 0.060992 | 0.038306 |
| Top-K | 9 | 0.316324 | 0.576470 | 0.811519 | 0.306481 |
| Joins | 24 | 0.930235 | 1.608711 | 1.118301 | 0.820975 |
| Sets | 2 | 0.051018 | 0.056538 | 0.048911 | 0.029135 |
| Windows | 1 | 0.011852 | 0.043597 | 0.013599 | 0.014489 |
| Wide scans | 4 | 0.299704 | 0.000711 | 0.000425 | 0.137235 |
| TPC-H | 22 | 1.660250 | 2.692929 | 2.114605 | 1.336781 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234439 | 0.663319 | 0.472545 | 0.370745 |
| Filters | 10 | 0.137683 | 0.282205 | 0.166474 | 0.089995 |
| Grouping | 25 | 0.802229 | 1.244797 | 1.098665 | 0.749734 |
| Distinct | 5 | 0.061910 | 0.095275 | 0.064052 | 0.041246 |
| Top-K | 9 | 0.324324 | 0.601649 | 0.818253 | 0.312459 |
| Joins | 24 | 0.949441 | 1.644828 | 1.135243 | 0.837327 |
| Sets | 2 | 0.052537 | 0.059547 | 0.050249 | 0.030991 |
| Windows | 1 | 0.012594 | 0.045036 | 0.014244 | 0.015109 |
| Wide scans | 4 | 0.353023 | 0.067476 | 0.052247 | 0.189167 |
| TPC-H | 22 | 1.740948 | 2.801336 | 2.193149 | 1.412580 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014749 | 0.014525 | 0.014523 | 0.014513 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158935 | 0.156325 | 0.157541 | 0.158104 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000899 | 0.000898 | 0.000902 | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174583 | 0.171748 | 0.172966 | 0.173519 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038361 | 0.040562 | 0.038040 | 0.037949 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.059408 | 6.677952 | 5.404918 | 3.467701 | — | — | — |
| Other work inside `collect()` | 0.081293 | 0.201734 | 0.071051 | 0.065905 | — | — | — |
| Public `collect()` | 4.140702 | 6.879686 | 5.475969 | 3.533606 | 2.318495 | — | — |
| Arrow export | 0.225799 | 0.222793 | 0.219487 | 0.229965 | 0.214507 | — | — |
| Execution through Arrow | 4.366501 | 7.102479 | 5.695457 | 3.763571 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.404862 | 7.143041 | 5.733496 | 3.801520 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.579445 | 7.314790 | 5.906463 | 3.975039 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014749 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158935 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174583 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038361 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.059408 | — | — | — |
| Other work inside `collect()` | 0.081293 | — | — | — |
| Public `collect()` | 4.140702 | 2.318495 | — | — |
| Arrow export | 0.225799 | 0.214507 | — | — |
| Execution through Arrow | 4.366501 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.404862 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.579445 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## Where to investigate first

Each common answer contributes one Parquet workflow. The reference is the fastest
eligible local rival on that request. The 256 MiB cases compare with DuckDB and
DataFusion only. Negative gaps count toward the net total. These are whole-query
differences, so a large gap calls for investigation and does not predict the gain.

| Shared work to investigate | Calls | ShardLoom, s | Reference, s | Net gap, s | Share of gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| Selective joins and late payloads | 11 | 1.036673 | 0.332927 | 0.703746 | 33.3% |
| Direct joins, outer joins and fanout | 22 | 0.749982 | 0.429731 | 0.320251 | 15.2% |
| Repeated inputs and subqueries | 9 | 0.465420 | 0.192092 | 0.273328 | 12.9% |
| Grouping and DISTINCT | 30 | 0.877968 | 0.638792 | 0.239176 | 11.3% |
| Lookups and filters | 19 | 0.372122 | 0.158682 | 0.213440 | 10.1% |
| Wide scans | 4 | 0.353023 | 0.204993 | 0.148030 | 7.0% |
| Decimal and conditional reductions | 2 | 0.160218 | 0.032820 | 0.127399 | 6.0% |
| Top-K | 9 | 0.324324 | 0.263112 | 0.061213 | 2.9% |
| Sets | 2 | 0.052537 | 0.036130 | 0.016407 | 0.8% |
| Windows | 1 | 0.012594 | 0.004359 | 0.008235 | 0.4% |
| **All common answers** | 109 | 4.404862 | 2.293637 | 2.111225 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.62% | 0.003978 | 1.486421 | 0.019158 | 0.001826 | 1.511384 |
| Joins | 24 | 22.92% | 0.003296 | 0.930235 | 0.014416 | 0.001494 | 0.949441 |
| Grouping | 24 | 17.19% | 0.007756 | 0.697632 | 0.014660 | 0.047478 | 0.767526 |
| Top-K | 9 | 7.79% | 0.001099 | 0.316324 | 0.006174 | 0.000727 | 0.324324 |
| Wide scans | 4 | 7.38% | 0.005074 | 0.299704 | 0.005435 | 0.042810 | 0.353023 |
| Filters | 10 | 3.20% | 0.001516 | 0.129973 | 0.005574 | 0.000620 | 0.137683 |
| Lookups | 9 | 1.92% | 0.014617 | 0.077821 | 0.011636 | 0.130365 | 0.234439 |
| Distinct | 5 | 1.44% | 0.000608 | 0.058427 | 0.002571 | 0.000304 | 0.061910 |
| Sets | 2 | 1.26% | 0.000269 | 0.051018 | 0.001130 | 0.000120 | 0.052537 |
| Windows | 1 | 0.29% | 0.000148 | 0.011852 | 0.000541 | 0.000054 | 0.012594 |
| **All common answers** | 109 | 100.00% | 0.038361 | 4.059408 | 0.081293 | 0.225799 | 4.404862 |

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
| Standard (80) | 2.572507 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.511384 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.320972 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.511384 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.949441 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.767526 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353023 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.324324 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234439 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137683 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061910 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052537 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012594 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.511384 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.850686 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.721777 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.520081 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.320972 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.265802 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214161 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.589339 | 4.669129 | 0.079791 |
| Including session setup | 4.757814 | 4.843713 | 0.085899 |

**Drop** on the SQL-through-Arrow total.
