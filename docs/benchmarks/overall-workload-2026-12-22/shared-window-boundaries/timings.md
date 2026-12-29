## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014586 | 0.014698 | 0.014543 | 0.014580 |
| Context creation | 0.156865 | 0.157410 | 0.156930 | 0.157224 |
| Registration | 0.000892 | 0.000893 | 0.000888 | 0.000888 |
| Session setup | 0.172342 | 0.173001 | 0.172361 | 0.172692 |
| SQL declaration | 0.043264 | 0.044984 | 0.042825 | 0.042627 |
| Engine execution | 4.603146 | 7.919628 | 6.456246 | 4.006034 |
| Other work inside `collect()` | 0.085006 | 0.207268 | 0.074646 | 0.068968 |
| Public `collect()` | 4.688152 | 8.126896 | 6.530892 | 4.075002 |
| Arrow export | 0.277759 | 0.279736 | 0.275025 | 0.288323 |
| Execution through Arrow | 4.965912 | 8.406632 | 6.805917 | 4.363325 |
| **SQL through Arrow** | 5.009176 | 8.451616 | 6.848742 | 4.405952 |
| **With session setup** | 5.181518 | 8.624617 | 7.021102 | 4.578645 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078782 | 0.492150 | 0.321314 | 0.214922 |
| Filters | 10 | 0.129124 | 0.270451 | 0.159559 | 0.080993 |
| Grouping | 25 | 0.732988 | 1.164169 | 1.037623 | 0.682550 |
| Distinct | 5 | 0.058966 | 0.088233 | 0.062074 | 0.038925 |
| Top-K | 9 | 0.315848 | 0.584278 | 0.810779 | 0.306330 |
| Joins | 24 | 0.934417 | 2.121367 | 1.131804 | 0.826991 |
| Sets | 2 | 0.050148 | 0.057248 | 0.048647 | 0.028747 |
| Windows | 1 | 0.010766 | 0.041875 | 0.012638 | 0.012877 |
| Wide scans | 4 | 0.299234 | 0.000731 | 0.449549 | 0.136357 |
| TPC-H | 22 | 1.992872 | 3.099125 | 2.422259 | 1.677342 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235910 | 0.666660 | 0.477064 | 0.381538 |
| Filters | 10 | 0.136702 | 0.285483 | 0.166348 | 0.087578 |
| Grouping | 25 | 0.806402 | 1.253092 | 1.106754 | 0.750362 |
| Distinct | 5 | 0.062518 | 0.095479 | 0.065166 | 0.041869 |
| Top-K | 9 | 0.324061 | 0.609355 | 0.817604 | 0.312325 |
| Joins | 24 | 0.953828 | 2.157739 | 1.149019 | 0.843447 |
| Sets | 2 | 0.051684 | 0.060360 | 0.049984 | 0.030621 |
| Windows | 1 | 0.011487 | 0.043363 | 0.013297 | 0.013521 |
| Wide scans | 4 | 0.353083 | 0.070356 | 0.502216 | 0.190433 |
| TPC-H | 22 | 2.073500 | 3.209728 | 2.501289 | 1.754258 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014586 | 0.014698 | 0.014543 | 0.014580 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156865 | 0.157410 | 0.156930 | 0.157224 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000892 | 0.000893 | 0.000888 | 0.000888 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172342 | 0.173001 | 0.172361 | 0.172692 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038476 | 0.040167 | 0.037908 | 0.037828 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.287556 | 7.467809 | 6.073973 | 3.710331 | — | — | — |
| Other work inside `collect()` | 0.081967 | 0.201809 | 0.071734 | 0.066211 | — | — | — |
| Public `collect()` | 4.369523 | 7.669618 | 6.145707 | 3.776543 | 2.318495 | — | — |
| Arrow export | 0.229400 | 0.231250 | 0.227385 | 0.240279 | 0.214507 | — | — |
| Execution through Arrow | 4.598923 | 7.900868 | 6.373092 | 4.016822 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.637399 | 7.941035 | 6.410999 | 4.054649 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.809741 | 8.114036 | 6.583360 | 4.227342 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014586 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156865 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000892 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172342 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038476 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.287556 | — | — | — |
| Other work inside `collect()` | 0.081967 | — | — | — |
| Public `collect()` | 4.369523 | 2.318495 | — | — |
| Arrow export | 0.229400 | 0.214507 | — | — |
| Execution through Arrow | 4.598923 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.637399 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.809741 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.205446 | 0.332927 | 0.872519 | 37.2% |
| Repeated inputs and subqueries | 9 | 0.525610 | 0.192092 | 0.333518 | 14.2% |
| Direct joins, outer joins and fanout | 22 | 0.753012 | 0.429731 | 0.323281 | 13.8% |
| Grouping and DISTINCT | 30 | 0.881774 | 0.638792 | 0.242982 | 10.4% |
| Lookups and filters | 19 | 0.372612 | 0.158682 | 0.213930 | 9.1% |
| Wide scans | 4 | 0.353083 | 0.204993 | 0.148090 | 6.3% |
| Decimal and conditional reductions | 2 | 0.158631 | 0.032820 | 0.125811 | 5.4% |
| Top-K | 9 | 0.324061 | 0.263112 | 0.060949 | 2.6% |
| Sets | 2 | 0.051684 | 0.036130 | 0.015554 | 0.7% |
| Windows | 1 | 0.011487 | 0.004359 | 0.007128 | 0.3% |
| **All common answers** | 109 | 4.637399 | 2.293637 | 2.343762 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.92% | 0.003957 | 1.711728 | 0.019364 | 0.001833 | 1.736882 |
| Joins | 24 | 21.79% | 0.003366 | 0.934417 | 0.014515 | 0.001529 | 0.953828 |
| Grouping | 24 | 16.29% | 0.007811 | 0.698541 | 0.014878 | 0.050013 | 0.771243 |
| Top-K | 9 | 7.37% | 0.001153 | 0.315848 | 0.006296 | 0.000764 | 0.324061 |
| Wide scans | 4 | 6.98% | 0.005075 | 0.299234 | 0.005434 | 0.043339 | 0.353083 |
| Filters | 10 | 3.01% | 0.001487 | 0.129124 | 0.005484 | 0.000608 | 0.136702 |
| Lookups | 9 | 1.84% | 0.014572 | 0.078782 | 0.011717 | 0.130839 | 0.235910 |
| Distinct | 5 | 1.38% | 0.000631 | 0.058966 | 0.002621 | 0.000299 | 0.062518 |
| Sets | 2 | 1.17% | 0.000286 | 0.050148 | 0.001130 | 0.000120 | 0.051684 |
| Windows | 1 | 0.25% | 0.000138 | 0.010766 | 0.000527 | 0.000056 | 0.011487 |
| **All common answers** | 109 | 100.00% | 0.038476 | 4.287556 | 0.081967 | 0.229400 | 4.637399 |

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
| Standard (80) | 2.575692 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.736882 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.324825 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.736882 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.953828 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.771243 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353083 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.324061 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235910 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.136702 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062518 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051684 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.011487 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.736882 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.850101 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.726279 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.521200 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.324825 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263322 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214789 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.902397 | 5.009176 | 0.106778 |
| Including session setup | 5.072651 | 5.181518 | 0.108867 |

**Drop** on the SQL-through-Arrow total.
