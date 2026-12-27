## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014645 | 0.014611 | 0.014647 | 0.014836 |
| Context creation | 0.156717 | 0.156337 | 0.156189 | 0.159881 |
| Registration | 0.000892 | 0.000897 | 0.000890 | 0.000919 |
| Session setup | 0.172255 | 0.171844 | 0.171727 | 0.175637 |
| SQL declaration | 0.042546 | 0.044069 | 0.042555 | 0.042873 |
| Engine execution | 6.017929 | 10.996203 | 9.119193 | 5.975059 |
| Other work inside `collect()` | 0.078114 | 0.193916 | 0.068406 | 0.063054 |
| Public `collect()` | 6.096043 | 11.190119 | 9.187599 | 6.038113 |
| Arrow export | 0.282825 | 0.271767 | 0.273351 | 0.283525 |
| Execution through Arrow | 6.378867 | 11.461886 | 9.460950 | 6.321638 |
| **SQL through Arrow** | 6.421414 | 11.505955 | 9.503505 | 6.364511 |
| **With session setup** | 6.593668 | 11.677798 | 9.675232 | 6.540148 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077301 | 0.453416 | 0.322254 | 0.213425 |
| Filters | 10 | 0.139162 | 0.242171 | 0.188664 | 0.086266 |
| Grouping | 25 | 0.904304 | 1.687574 | 1.479317 | 0.945834 |
| Distinct | 5 | 0.167919 | 0.181060 | 0.204637 | 0.154949 |
| Top-K | 9 | 0.371843 | 1.439091 | 1.310586 | 0.797757 |
| Joins | 24 | 1.321553 | 3.208742 | 1.841811 | 1.247443 |
| Sets | 2 | 0.050184 | 0.075812 | 0.051394 | 0.029628 |
| Windows | 1 | 0.012289 | 0.067880 | 0.013859 | 0.014740 |
| Wide scans | 4 | 0.616223 | 0.000723 | 0.775033 | 0.457568 |
| TPC-H | 22 | 2.357151 | 3.639735 | 2.931639 | 2.027449 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235334 | 0.622095 | 0.473387 | 0.370817 |
| Filters | 10 | 0.146597 | 0.257140 | 0.195260 | 0.092733 |
| Grouping | 25 | 0.975245 | 1.770335 | 1.544006 | 1.012516 |
| Distinct | 5 | 0.171376 | 0.188070 | 0.207683 | 0.157939 |
| Top-K | 9 | 0.379827 | 1.463123 | 1.317273 | 0.803762 |
| Joins | 24 | 1.340712 | 3.244617 | 1.859027 | 1.263983 |
| Sets | 2 | 0.051701 | 0.078679 | 0.052754 | 0.031513 |
| Windows | 1 | 0.013018 | 0.069303 | 0.014494 | 0.015392 |
| Wide scans | 4 | 0.671518 | 0.064671 | 0.828377 | 0.510744 |
| TPC-H | 22 | 2.436086 | 3.747923 | 3.011244 | 2.105114 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014645 | 0.014611 | 0.014647 | 0.014836 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156717 | 0.156337 | 0.156189 | 0.159881 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000892 | 0.000897 | 0.000890 | 0.000919 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172255 | 0.171844 | 0.171727 | 0.175637 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037669 | 0.039373 | 0.037838 | 0.037808 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.610265 | 10.468700 | 8.630492 | 5.568795 | — | — | — |
| Other work inside `collect()` | 0.076020 | 0.189625 | 0.066466 | 0.061164 | — | — | — |
| Public `collect()` | 5.686285 | 10.658324 | 8.696958 | 5.629959 | 2.318495 | — | — |
| Arrow export | 0.235114 | 0.223826 | 0.223812 | 0.233965 | 0.214507 | — | — |
| Execution through Arrow | 5.921399 | 10.882150 | 8.920771 | 5.863924 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.959068 | 10.921523 | 8.958608 | 5.901732 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.131323 | 11.093367 | 9.130335 | 6.077369 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014645 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156717 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000892 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172255 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037669 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.610265 | — | — | — |
| Other work inside `collect()` | 0.076020 | — | — | — |
| Public `collect()` | 5.686285 | 2.318495 | — | — |
| Arrow export | 0.235114 | 0.214507 | — | — |
| Execution through Arrow | 5.921399 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.959068 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.131323 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.384739 | 0.332927 | 1.051813 | 28.7% |
| Direct joins, outer joins and fanout | 22 | 0.999505 | 0.429731 | 0.569774 | 15.5% |
| Grouping and DISTINCT | 30 | 1.187988 | 0.638792 | 0.549196 | 15.0% |
| Repeated inputs and subqueries | 9 | 0.677968 | 0.192092 | 0.485876 | 13.3% |
| Wide scans | 4 | 0.671518 | 0.204993 | 0.466525 | 12.7% |
| Lookups and filters | 19 | 0.381931 | 0.158682 | 0.223249 | 6.1% |
| Decimal and conditional reductions | 2 | 0.210873 | 0.032820 | 0.178053 | 4.9% |
| Top-K | 9 | 0.379827 | 0.263112 | 0.116715 | 3.2% |
| Sets | 2 | 0.051701 | 0.036130 | 0.015570 | 0.4% |
| Windows | 1 | 0.013018 | 0.004359 | 0.008659 | 0.2% |
| **All common answers** | 109 | 5.959068 | 2.293637 | 3.665431 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.34% | 0.003959 | 1.982393 | 0.019201 | 0.001809 | 2.007363 |
| Joins | 24 | 23.56% | 0.003355 | 1.321553 | 0.014256 | 0.001547 | 1.340712 |
| Grouping | 24 | 15.53% | 0.007647 | 0.871398 | 0.013573 | 0.049005 | 0.941623 |
| Wide scans | 4 | 10.98% | 0.004994 | 0.616223 | 0.004520 | 0.045782 | 0.671518 |
| Top-K | 9 | 6.63% | 0.001110 | 0.371843 | 0.006129 | 0.000744 | 0.379827 |
| Distinct | 5 | 2.99% | 0.000607 | 0.167919 | 0.002530 | 0.000320 | 0.171376 |
| Filters | 10 | 2.48% | 0.001469 | 0.139162 | 0.005371 | 0.000596 | 0.146597 |
| Lookups | 9 | 1.38% | 0.014115 | 0.077301 | 0.008784 | 0.135134 | 0.235334 |
| Sets | 2 | 0.89% | 0.000272 | 0.050184 | 0.001125 | 0.000119 | 0.051701 |
| Windows | 1 | 0.22% | 0.000140 | 0.012289 | 0.000531 | 0.000058 | 0.013018 |
| **All common answers** | 109 | 100.00% | 0.037669 | 5.610265 | 0.076020 | 0.235114 | 5.959068 |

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
| Standard (80) | 3.554378 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.007363 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.397327 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.007363 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.340712 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.941623 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.671518 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.379827 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235334 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.171376 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.146597 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.051701 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013018 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.007363 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.092669 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.061248 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.870265 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.397327 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.291105 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.239091 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.351414 | 6.421414 | 0.069999 |
| Including session setup | 6.523453 | 6.593668 | 0.070215 |

**Drop** on the SQL-through-Arrow total.
