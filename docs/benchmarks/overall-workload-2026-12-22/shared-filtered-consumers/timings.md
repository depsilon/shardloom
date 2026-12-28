## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014709 | 0.014523 | 0.014670 | 0.014741 |
| Context creation | 0.158350 | 0.156964 | 0.156395 | 0.158696 |
| Registration | 0.000903 | 0.000885 | 0.000889 | 0.000914 |
| Session setup | 0.173962 | 0.172373 | 0.171955 | 0.174351 |
| SQL declaration | 0.043223 | 0.044663 | 0.042532 | 0.043030 |
| Engine execution | 5.412360 | 9.670848 | 7.629563 | 4.979348 |
| Other work inside `collect()` | 0.084147 | 0.204809 | 0.073956 | 0.068564 |
| Public `collect()` | 5.496506 | 9.875657 | 7.703519 | 5.047912 |
| Arrow export | 0.278245 | 0.276135 | 0.274059 | 0.287262 |
| Execution through Arrow | 5.774752 | 10.151792 | 7.977579 | 5.335174 |
| **SQL through Arrow** | 5.817975 | 10.196456 | 8.020111 | 5.378203 |
| **With session setup** | 5.991937 | 10.368828 | 8.192066 | 5.552554 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076540 | 0.479221 | 0.318597 | 0.206819 |
| Filters | 10 | 0.139679 | 0.357057 | 0.171339 | 0.091716 |
| Grouping | 25 | 0.753809 | 1.470967 | 1.154709 | 0.770089 |
| Distinct | 5 | 0.056683 | 0.123803 | 0.060637 | 0.037854 |
| Top-K | 9 | 0.326587 | 1.046120 | 0.963235 | 0.441315 |
| Joins | 24 | 1.274000 | 2.458392 | 1.514927 | 1.184963 |
| Sets | 2 | 0.050526 | 0.079869 | 0.048297 | 0.029075 |
| Windows | 1 | 0.012608 | 0.068168 | 0.013733 | 0.014949 |
| Wide scans | 4 | 0.520119 | 0.000744 | 0.690657 | 0.344764 |
| TPC-H | 22 | 2.201809 | 3.586507 | 2.693432 | 1.857804 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235393 | 0.652535 | 0.473457 | 0.368731 |
| Filters | 10 | 0.147211 | 0.371915 | 0.178139 | 0.098210 |
| Grouping | 25 | 0.824204 | 1.556560 | 1.219998 | 0.839796 |
| Distinct | 5 | 0.060138 | 0.130968 | 0.063672 | 0.040769 |
| Top-K | 9 | 0.334611 | 1.070856 | 0.969976 | 0.447278 |
| Joins | 24 | 1.293115 | 2.494236 | 1.532145 | 1.201313 |
| Sets | 2 | 0.052047 | 0.082846 | 0.049603 | 0.030905 |
| Windows | 1 | 0.013356 | 0.069625 | 0.014383 | 0.015607 |
| Wide scans | 4 | 0.576524 | 0.070010 | 0.745512 | 0.399280 |
| TPC-H | 22 | 2.281377 | 3.696904 | 2.773226 | 1.936314 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014709 | 0.014523 | 0.014670 | 0.014741 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158350 | 0.156964 | 0.156395 | 0.158696 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000903 | 0.000885 | 0.000889 | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173962 | 0.172373 | 0.171955 | 0.174351 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038291 | 0.039931 | 0.037798 | 0.038059 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.033219 | 9.136049 | 7.169577 | 4.613458 | — | — | — |
| Other work inside `collect()` | 0.081015 | 0.199429 | 0.071075 | 0.065732 | — | — | — |
| Public `collect()` | 5.114234 | 9.335478 | 7.240651 | 4.679190 | 2.318495 | — | — |
| Arrow export | 0.230865 | 0.227351 | 0.225321 | 0.237969 | 0.214507 | — | — |
| Execution through Arrow | 5.345099 | 9.562829 | 7.465972 | 4.917159 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.383390 | 9.602760 | 7.503771 | 4.955218 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.557353 | 9.775133 | 7.675726 | 5.129569 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014709 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158350 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173962 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038291 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.033219 | — | — | — |
| Other work inside `collect()` | 0.081015 | — | — | — |
| Public `collect()` | 5.114234 | 2.318495 | — | — |
| Arrow export | 0.230865 | 0.214507 | — | — |
| Execution through Arrow | 5.345099 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.383390 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.557353 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.341054 | 0.332927 | 1.008127 | 32.6% |
| Direct joins, outer joins and fanout | 22 | 0.985442 | 0.429731 | 0.555711 | 18.0% |
| Repeated inputs and subqueries | 9 | 0.572374 | 0.192092 | 0.380282 | 12.3% |
| Wide scans | 4 | 0.576524 | 0.204993 | 0.371531 | 12.0% |
| Grouping and DISTINCT | 30 | 0.919824 | 0.638792 | 0.281032 | 9.1% |
| Lookups and filters | 19 | 0.382604 | 0.158682 | 0.223921 | 7.2% |
| Decimal and conditional reductions | 2 | 0.205556 | 0.032820 | 0.172737 | 5.6% |
| Top-K | 9 | 0.334611 | 0.263112 | 0.071499 | 2.3% |
| Sets | 2 | 0.052047 | 0.036130 | 0.015916 | 0.5% |
| Windows | 1 | 0.013356 | 0.004359 | 0.008997 | 0.3% |
| **All common answers** | 109 | 5.383390 | 2.293637 | 3.089753 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.88% | 0.003924 | 1.856091 | 0.019103 | 0.001819 | 1.880937 |
| Joins | 24 | 25.31% | 0.003323 | 1.274000 | 0.014267 | 0.001525 | 1.293115 |
| Grouping | 24 | 14.31% | 0.007766 | 0.720386 | 0.014655 | 0.047252 | 0.790060 |
| Wide scans | 4 | 10.33% | 0.005123 | 0.520119 | 0.005497 | 0.045785 | 0.576524 |
| Top-K | 9 | 6.49% | 0.001131 | 0.326587 | 0.006154 | 0.000738 | 0.334611 |
| Filters | 10 | 2.78% | 0.001457 | 0.139679 | 0.005460 | 0.000615 | 0.147211 |
| Lookups | 9 | 1.52% | 0.014533 | 0.076540 | 0.011646 | 0.132673 | 0.235393 |
| Distinct | 5 | 1.13% | 0.000613 | 0.056683 | 0.002555 | 0.000287 | 0.060138 |
| Sets | 2 | 1.00% | 0.000274 | 0.050526 | 0.001126 | 0.000120 | 0.052047 |
| Windows | 1 | 0.25% | 0.000146 | 0.012608 | 0.000550 | 0.000052 | 0.013356 |
| **All common answers** | 109 | 100.00% | 0.038291 | 5.033219 | 0.081015 | 0.230865 | 5.383390 |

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
| Standard (80) | 3.160054 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.880937 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.342399 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.880937 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.293115 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.790060 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.576524 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.334611 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235393 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.147211 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060138 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052047 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013356 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.880937 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.039346 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.891509 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.751074 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.342399 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.260635 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217490 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.838526 | 5.817975 | -0.020551 |
| Including session setup | 6.012846 | 5.991937 | -0.020908 |

**Retain** on the SQL-through-Arrow total.
