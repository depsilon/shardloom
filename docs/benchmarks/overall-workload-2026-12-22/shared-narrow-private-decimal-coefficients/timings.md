## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014785 | 0.014451 | 0.014686 | 0.014497 |
| Context creation | 0.159058 | 0.155511 | 0.156654 | 0.156928 |
| Registration | 0.000898 | 0.000893 | 0.000893 | 0.000906 |
| Session setup | 0.174741 | 0.170855 | 0.172233 | 0.172331 |
| SQL declaration | 0.043111 | 0.045182 | 0.043349 | 0.042809 |
| Engine execution | 4.025699 | 6.849336 | 5.416986 | 3.399510 |
| Other work inside `collect()` | 0.085396 | 0.208319 | 0.076326 | 0.069739 |
| Public `collect()` | 4.111095 | 7.057655 | 5.493312 | 3.469249 |
| Arrow export | 0.277231 | 0.267401 | 0.268437 | 0.284934 |
| Execution through Arrow | 4.388326 | 7.325056 | 5.761749 | 3.754183 |
| **SQL through Arrow** | 4.431437 | 7.370238 | 5.805098 | 3.796993 |
| **With session setup** | 4.606178 | 7.541093 | 5.977331 | 3.969324 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078946 | 0.484602 | 0.327313 | 0.194180 |
| Filters | 10 | 0.131576 | 0.262119 | 0.160353 | 0.081256 |
| Grouping | 25 | 0.730009 | 1.161127 | 1.034779 | 0.677060 |
| Distinct | 5 | 0.059176 | 0.087502 | 0.061100 | 0.038150 |
| Top-K | 9 | 0.317454 | 0.571169 | 0.812658 | 0.297449 |
| Joins | 24 | 0.790456 | 1.508848 | 0.944251 | 0.713668 |
| Sets | 2 | 0.049902 | 0.056950 | 0.048127 | 0.028041 |
| Windows | 1 | 0.011848 | 0.043357 | 0.013629 | 0.013860 |
| Wide scans | 4 | 0.300328 | 0.000715 | 0.000428 | 0.131796 |
| TPC-H | 22 | 1.556004 | 2.672948 | 2.014347 | 1.224051 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.240081 | 0.655404 | 0.480195 | 0.358126 |
| Filters | 10 | 0.139262 | 0.277274 | 0.167355 | 0.087934 |
| Grouping | 25 | 0.799843 | 1.247998 | 1.101554 | 0.747151 |
| Distinct | 5 | 0.062655 | 0.094800 | 0.064196 | 0.041124 |
| Top-K | 9 | 0.325584 | 0.596384 | 0.819543 | 0.303553 |
| Joins | 24 | 0.809929 | 1.545461 | 0.961960 | 0.730242 |
| Sets | 2 | 0.051483 | 0.060029 | 0.049523 | 0.029878 |
| Windows | 1 | 0.012588 | 0.044811 | 0.014314 | 0.014494 |
| Wide scans | 4 | 0.353662 | 0.067076 | 0.052671 | 0.183841 |
| TPC-H | 22 | 1.636350 | 2.781002 | 2.093786 | 1.300650 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014785 | 0.014451 | 0.014686 | 0.014497 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159058 | 0.155511 | 0.156654 | 0.156928 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000898 | 0.000893 | 0.000893 | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174741 | 0.170855 | 0.172233 | 0.172331 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038339 | 0.040495 | 0.038581 | 0.038079 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.813716 | 6.543006 | 5.139018 | 3.202586 | — | — | — |
| Other work inside `collect()` | 0.082325 | 0.202876 | 0.073178 | 0.066923 | — | — | — |
| Public `collect()` | 3.896041 | 6.745882 | 5.212196 | 3.269509 | 2.318495 | — | — |
| Arrow export | 0.229494 | 0.221484 | 0.220522 | 0.237744 | 0.214507 | — | — |
| Execution through Arrow | 4.125535 | 6.967366 | 5.432718 | 3.507253 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.163874 | 7.007861 | 5.471299 | 3.545332 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.338615 | 7.178715 | 5.643532 | 3.717664 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014785 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159058 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000898 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174741 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038339 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.813716 | — | — | — |
| Other work inside `collect()` | 0.082325 | — | — | — |
| Public `collect()` | 3.896041 | 2.318495 | — | — |
| Arrow export | 0.229494 | 0.214507 | — | — |
| Execution through Arrow | 4.125535 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.163874 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.338615 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.836524 | 0.332927 | 0.503598 | 26.9% |
| Direct joins, outer joins and fanout | 22 | 0.739153 | 0.429731 | 0.309422 | 16.5% |
| Repeated inputs and subqueries | 9 | 0.464128 | 0.192092 | 0.272035 | 14.5% |
| Grouping and DISTINCT | 30 | 0.875887 | 0.638792 | 0.237095 | 12.7% |
| Lookups and filters | 19 | 0.379343 | 0.158682 | 0.220661 | 11.8% |
| Wide scans | 4 | 0.353662 | 0.204993 | 0.148669 | 7.9% |
| Decimal and conditional reductions | 2 | 0.125522 | 0.032820 | 0.092702 | 5.0% |
| Top-K | 9 | 0.325584 | 0.263112 | 0.062473 | 3.3% |
| Sets | 2 | 0.051483 | 0.036130 | 0.015352 | 0.8% |
| Windows | 1 | 0.012588 | 0.004359 | 0.008228 | 0.4% |
| **All common answers** | 109 | 4.163874 | 2.293637 | 1.870237 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.14% | 0.004018 | 1.378361 | 0.019633 | 0.001835 | 1.403848 |
| Joins | 24 | 20.73% | 0.003426 | 0.790456 | 0.014511 | 0.001536 | 0.809929 |
| Grouping | 24 | 18.24% | 0.007785 | 0.695669 | 0.014833 | 0.046495 | 0.764782 |
| Top-K | 9 | 8.32% | 0.001138 | 0.317454 | 0.006255 | 0.000736 | 0.325584 |
| Wide scans | 4 | 7.87% | 0.005057 | 0.300328 | 0.005519 | 0.042758 | 0.353662 |
| Filters | 10 | 3.45% | 0.001494 | 0.131576 | 0.005565 | 0.000626 | 0.139262 |
| Lookups | 9 | 2.07% | 0.014371 | 0.078946 | 0.011740 | 0.135024 | 0.240081 |
| Distinct | 5 | 1.55% | 0.000622 | 0.059176 | 0.002565 | 0.000293 | 0.062655 |
| Sets | 2 | 1.31% | 0.000280 | 0.049902 | 0.001169 | 0.000132 | 0.051483 |
| Windows | 1 | 0.31% | 0.000148 | 0.011848 | 0.000534 | 0.000058 | 0.012588 |
| **All common answers** | 109 | 100.00% | 0.038339 | 3.813716 | 0.082325 | 0.229494 | 4.163874 |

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
| Standard (80) | 2.437663 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.403848 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.322363 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.403848 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.809929 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.764782 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353662 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.325584 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.240081 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139262 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062655 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051483 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012588 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.403848 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.860892 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.579594 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.521985 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.322363 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.261466 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213727 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.431437 | 0.089774 |
| Including session setup | 4.511398 | 4.606178 | 0.094780 |

**Drop** on the SQL-through-Arrow total.
