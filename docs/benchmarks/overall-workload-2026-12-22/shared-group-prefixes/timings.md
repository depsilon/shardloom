## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014722 | 0.014617 | 0.014589 | 0.014747 |
| Context creation | 0.160271 | 0.156860 | 0.157499 | 0.158870 |
| Registration | 0.000921 | 0.000888 | 0.000903 | 0.000912 |
| Session setup | 0.175914 | 0.172365 | 0.172992 | 0.174528 |
| SQL declaration | 0.043113 | 0.043845 | 0.042309 | 0.042681 |
| Engine execution | 6.791489 | 11.249887 | 9.961702 | 6.320317 |
| Other work inside `collect()` | 0.078454 | 0.192789 | 0.067667 | 0.061934 |
| Public `collect()` | 6.869943 | 11.442676 | 10.029368 | 6.382251 |
| Arrow export | 0.286045 | 0.273143 | 0.280563 | 0.283294 |
| Execution through Arrow | 7.155988 | 11.715819 | 10.309931 | 6.665545 |
| **SQL through Arrow** | 7.199101 | 11.759664 | 10.352240 | 6.708225 |
| **With session setup** | 7.375015 | 11.932029 | 10.525232 | 6.882753 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098126 | 0.539979 | 0.653022 | 0.264521 |
| Filters | 10 | 0.135856 | 0.248050 | 0.187886 | 0.088179 |
| Grouping | 25 | 0.926546 | 1.665995 | 1.478033 | 0.936654 |
| Distinct | 5 | 0.173069 | 0.180279 | 0.206524 | 0.154633 |
| Top-K | 9 | 0.440105 | 1.289169 | 1.302191 | 0.685728 |
| Joins | 24 | 1.342284 | 3.178639 | 1.831801 | 1.252574 |
| Sets | 2 | 0.144764 | 0.152294 | 0.138191 | 0.090718 |
| Windows | 1 | 0.038868 | 0.095138 | 0.040305 | 0.040947 |
| Wide scans | 4 | 0.610658 | 0.000721 | 0.772527 | 0.443201 |
| TPC-H | 22 | 2.881212 | 3.899622 | 3.351224 | 2.363162 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.253237 | 0.706769 | 0.806244 | 0.418034 |
| Filters | 10 | 0.143198 | 0.262716 | 0.194612 | 0.094614 |
| Grouping | 25 | 0.995333 | 1.748493 | 1.542242 | 1.001194 |
| Distinct | 5 | 0.176680 | 0.187423 | 0.209591 | 0.157559 |
| Top-K | 9 | 0.448082 | 1.312737 | 1.308871 | 0.691712 |
| Joins | 24 | 1.361604 | 3.214062 | 1.848670 | 1.269016 |
| Sets | 2 | 0.146246 | 0.155126 | 0.139495 | 0.091987 |
| Windows | 1 | 0.039581 | 0.096528 | 0.040933 | 0.041583 |
| Wide scans | 4 | 0.665913 | 0.064767 | 0.827146 | 0.496822 |
| TPC-H | 22 | 2.969227 | 4.011041 | 3.434435 | 2.445704 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014722 | 0.014617 | 0.014589 | 0.014747 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160271 | 0.156860 | 0.157499 | 0.158870 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000921 | 0.000888 | 0.000903 | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175914 | 0.172365 | 0.172992 | 0.174528 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037909 | 0.039174 | 0.037620 | 0.037652 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.323409 | 10.724201 | 9.474443 | 5.895160 | — | — | — |
| Other work inside `collect()` | 0.076220 | 0.188500 | 0.065765 | 0.060060 | — | — | — |
| Public `collect()` | 6.399629 | 10.912700 | 9.540208 | 5.955220 | 2.318495 | — | — |
| Arrow export | 0.229370 | 0.221672 | 0.226983 | 0.228707 | 0.214507 | — | — |
| Execution through Arrow | 6.628999 | 11.134372 | 9.767191 | 6.183928 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.666908 | 11.173546 | 9.804811 | 6.221580 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.842822 | 11.345911 | 9.977804 | 6.396108 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014722 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160271 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000921 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175914 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037909 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.323409 | — | — | — |
| Other work inside `collect()` | 0.076220 | — | — | — |
| Public `collect()` | 6.399629 | 2.318495 | — | — |
| Arrow export | 0.229370 | 0.214507 | — | — |
| Execution through Arrow | 6.628999 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.666908 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.842822 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.623758 | 0.332927 | 1.290832 | 29.5% |
| Repeated inputs and subqueries | 9 | 0.856917 | 0.192092 | 0.664825 | 15.2% |
| Direct joins, outer joins and fanout | 22 | 1.058959 | 0.429731 | 0.629228 | 14.4% |
| Grouping and DISTINCT | 30 | 1.220998 | 0.638792 | 0.582206 | 13.3% |
| Wide scans | 4 | 0.665913 | 0.204993 | 0.460920 | 10.5% |
| Lookups and filters | 19 | 0.396435 | 0.158682 | 0.237753 | 5.4% |
| Top-K | 9 | 0.448082 | 0.263112 | 0.184970 | 4.2% |
| Decimal and conditional reductions | 2 | 0.210019 | 0.032820 | 0.177200 | 4.1% |
| Sets | 2 | 0.146246 | 0.036130 | 0.110115 | 2.5% |
| Windows | 1 | 0.039581 | 0.004359 | 0.035222 | 0.8% |
| **All common answers** | 109 | 6.666908 | 2.293637 | 4.373271 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 38.69% | 0.003898 | 2.446762 | 0.018979 | 0.001749 | 2.471389 |
| Joins | 24 | 21.23% | 0.003434 | 1.342284 | 0.014374 | 0.001511 | 1.361604 |
| Grouping | 24 | 14.12% | 0.007682 | 0.892916 | 0.013813 | 0.046567 | 0.960978 |
| Wide scans | 4 | 9.66% | 0.004967 | 0.610658 | 0.004569 | 0.045718 | 0.665913 |
| Top-K | 9 | 6.96% | 0.001101 | 0.440105 | 0.006136 | 0.000740 | 0.448082 |
| Distinct | 5 | 2.74% | 0.000650 | 0.173069 | 0.002657 | 0.000304 | 0.176680 |
| Sets | 2 | 2.29% | 0.000266 | 0.144764 | 0.001098 | 0.000117 | 0.146246 |
| Filters | 10 | 2.15% | 0.001434 | 0.135856 | 0.005299 | 0.000610 | 0.143198 |
| Lookups | 9 | 1.55% | 0.014338 | 0.098126 | 0.008771 | 0.132002 | 0.253237 |
| Windows | 1 | 0.61% | 0.000139 | 0.038868 | 0.000523 | 0.000051 | 0.039581 |
| **All common answers** | 109 | 100.00% | 0.037909 | 6.323409 | 0.076220 | 0.229370 | 6.666908 |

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
| Standard (80) | 3.738553 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.471389 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.456966 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.471389 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.361604 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.960978 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.665913 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.448082 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.253237 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.176680 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.146246 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.143198 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039581 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.471389 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.122766 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.093191 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.850755 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.456966 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.352632 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.319209 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 7.358045 | 7.199101 | -0.158944 |
| Including session setup | 7.530079 | 7.375015 | -0.155064 |

**Retain** on the SQL-through-Arrow total.
