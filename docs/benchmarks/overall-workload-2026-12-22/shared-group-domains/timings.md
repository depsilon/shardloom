## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014731 | 0.014344 | 0.014469 | 0.014747 |
| Context creation | 0.158686 | 0.155435 | 0.156769 | 0.156425 |
| Registration | 0.000912 | 0.000888 | 0.000892 | 0.000893 |
| Session setup | 0.174329 | 0.170667 | 0.172130 | 0.172064 |
| SQL declaration | 0.042725 | 0.044068 | 0.042215 | 0.042487 |
| Engine execution | 8.612176 | 14.509971 | 12.963737 | 8.049915 |
| Other work inside `collect()` | 0.077995 | 0.192851 | 0.067318 | 0.061678 |
| Public `collect()` | 8.690171 | 14.702822 | 13.031055 | 8.111593 |
| Arrow export | 0.275423 | 0.271486 | 0.268367 | 0.268432 |
| Execution through Arrow | 8.965593 | 14.974308 | 13.299422 | 8.380025 |
| **SQL through Arrow** | 9.008318 | 15.018376 | 13.341637 | 8.422512 |
| **With session setup** | 9.182647 | 15.189042 | 13.513767 | 8.594576 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097715 | 0.550918 | 0.655116 | 0.252668 |
| Filters | 10 | 0.133432 | 0.245567 | 0.185578 | 0.088144 |
| Grouping | 25 | 1.168973 | 1.954630 | 1.619057 | 1.141239 |
| Distinct | 5 | 0.168819 | 0.182339 | 0.204002 | 0.156094 |
| Top-K | 9 | 0.558684 | 1.394725 | 1.798588 | 0.792406 |
| Joins | 24 | 1.328717 | 3.294054 | 1.843645 | 1.253858 |
| Sets | 2 | 0.147609 | 0.154547 | 0.137038 | 0.089972 |
| Windows | 1 | 0.039641 | 0.095114 | 0.041761 | 0.045256 |
| Wide scans | 4 | 0.599960 | 0.001045 | 0.787653 | 0.445790 |
| TPC-H | 22 | 4.368626 | 6.637031 | 5.691300 | 3.784488 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250923 | 0.716199 | 0.803261 | 0.401060 |
| Filters | 10 | 0.140943 | 0.260325 | 0.192163 | 0.094526 |
| Grouping | 25 | 1.236071 | 2.037263 | 1.682978 | 1.204491 |
| Distinct | 5 | 0.172283 | 0.189418 | 0.207032 | 0.159100 |
| Top-K | 9 | 0.566546 | 1.418310 | 1.805300 | 0.798261 |
| Joins | 24 | 1.348584 | 3.329609 | 1.860535 | 1.270406 |
| Sets | 2 | 0.149070 | 0.157382 | 0.138366 | 0.091250 |
| Windows | 1 | 0.040355 | 0.096513 | 0.042408 | 0.045913 |
| Wide scans | 4 | 0.656109 | 0.064820 | 0.840460 | 0.497811 |
| TPC-H | 22 | 4.447436 | 6.748535 | 5.769133 | 3.859695 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014731 | 0.014344 | 0.014469 | 0.014747 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158686 | 0.155435 | 0.156769 | 0.156425 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000912 | 0.000888 | 0.000892 | 0.000893 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174329 | 0.170667 | 0.172130 | 0.172064 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037682 | 0.039405 | 0.037511 | 0.037628 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.205679 | 13.979755 | 12.481828 | 7.648419 | — | — | — |
| Other work inside `collect()` | 0.075848 | 0.188617 | 0.065422 | 0.059863 | — | — | — |
| Public `collect()` | 8.281527 | 14.168372 | 12.547251 | 7.708282 | 2.318495 | — | — |
| Arrow export | 0.227627 | 0.219990 | 0.220237 | 0.220932 | 0.214507 | — | — |
| Execution through Arrow | 8.509154 | 14.388362 | 12.767488 | 7.929214 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.546836 | 14.427767 | 12.804999 | 7.966843 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.721164 | 14.598434 | 12.977129 | 8.138907 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014731 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158686 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174329 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037682 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.205679 | — | — | — |
| Other work inside `collect()` | 0.075848 | — | — | — |
| Public `collect()` | 8.281527 | 2.318495 | — | — |
| Arrow export | 0.227627 | 0.214507 | — | — |
| Execution through Arrow | 8.509154 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.546836 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.721164 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.298147 | 0.332927 | 1.965220 | 31.4% |
| Repeated inputs and subqueries | 9 | 1.589823 | 0.192092 | 1.397731 | 22.4% |
| Grouping and DISTINCT | 30 | 1.457789 | 0.638792 | 0.818997 | 13.1% |
| Direct joins, outer joins and fanout | 22 | 1.095972 | 0.429731 | 0.666241 | 10.7% |
| Wide scans | 4 | 0.656109 | 0.204993 | 0.451116 | 7.2% |
| Top-K | 9 | 0.566546 | 0.263112 | 0.303434 | 4.9% |
| Decimal and conditional reductions | 2 | 0.301160 | 0.032820 | 0.268340 | 4.3% |
| Lookups and filters | 19 | 0.391866 | 0.158682 | 0.233183 | 3.7% |
| Sets | 2 | 0.149070 | 0.036130 | 0.112940 | 1.8% |
| Windows | 1 | 0.040355 | 0.004359 | 0.035995 | 0.6% |
| **All common answers** | 109 | 8.546836 | 2.293637 | 6.253198 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 48.69% | 0.003945 | 3.995727 | 0.018863 | 0.001756 | 4.020290 |
| Joins | 24 | 16.19% | 0.003320 | 1.328717 | 0.015063 | 0.001484 | 1.348584 |
| Grouping | 24 | 13.84% | 0.007566 | 1.135376 | 0.013345 | 0.045448 | 1.201733 |
| Wide scans | 4 | 7.31% | 0.004972 | 0.599960 | 0.004433 | 0.046744 | 0.656109 |
| Top-K | 9 | 6.81% | 0.001106 | 0.558684 | 0.006033 | 0.000723 | 0.566546 |
| Distinct | 5 | 2.06% | 0.000622 | 0.168819 | 0.002540 | 0.000303 | 0.172283 |
| Sets | 2 | 1.80% | 0.000269 | 0.147609 | 0.001068 | 0.000124 | 0.149070 |
| Filters | 10 | 1.63% | 0.001470 | 0.133432 | 0.005412 | 0.000630 | 0.140943 |
| Lookups | 9 | 1.19% | 0.014276 | 0.097715 | 0.008571 | 0.130361 | 0.250923 |
| Windows | 1 | 0.48% | 0.000138 | 0.039641 | 0.000521 | 0.000055 | 0.040355 |
| **All common answers** | 109 | 100.00% | 0.037682 | 8.205679 | 0.075848 | 0.227627 | 8.546836 |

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
| Standard (80) | 4.038281 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 4.020290 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.488264 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 4.020290 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.348584 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.201733 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.656109 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566546 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.250923 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172283 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149070 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.140943 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040355 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 4.020290 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.304959 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.092458 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.963397 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488264 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.354868 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.322598 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 9.172740 | 9.008318 | -0.164421 |
| Including session setup | 9.346684 | 9.182647 | -0.164037 |

**Retain** on the SQL-through-Arrow total.
