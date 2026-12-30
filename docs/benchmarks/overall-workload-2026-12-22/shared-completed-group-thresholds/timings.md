## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014682 | 0.014563 | 0.014636 | 0.014526 |
| Context creation | 0.156107 | 0.156890 | 0.156748 | 0.156716 |
| Registration | 0.000894 | 0.000901 | 0.000902 | 0.000898 |
| Session setup | 0.171684 | 0.172354 | 0.172286 | 0.172140 |
| SQL declaration | 0.043505 | 0.044856 | 0.043073 | 0.043002 |
| Engine execution | 3.990242 | 6.841663 | 5.394503 | 3.492453 |
| Other work inside `collect()` | 0.084495 | 0.205679 | 0.074969 | 0.069365 |
| Public `collect()` | 4.074736 | 7.047341 | 5.469472 | 3.561819 |
| Arrow export | 0.270825 | 0.274828 | 0.273438 | 0.281596 |
| Execution through Arrow | 4.345562 | 7.322169 | 5.742911 | 3.843415 |
| **SQL through Arrow** | 4.389067 | 7.367025 | 5.785984 | 3.886417 |
| **With session setup** | 4.560750 | 7.539379 | 5.958270 | 4.058557 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079268 | 0.492128 | 0.320413 | 0.224117 |
| Filters | 10 | 0.131600 | 0.263031 | 0.159803 | 0.084155 |
| Grouping | 25 | 0.734722 | 1.156163 | 1.028007 | 0.690114 |
| Distinct | 5 | 0.059181 | 0.087771 | 0.061066 | 0.038968 |
| Top-K | 9 | 0.317227 | 0.575711 | 0.803184 | 0.312562 |
| Joins | 24 | 0.790139 | 1.518297 | 0.949346 | 0.722496 |
| Sets | 2 | 0.050582 | 0.056656 | 0.048391 | 0.028909 |
| Windows | 1 | 0.011957 | 0.043408 | 0.013549 | 0.014816 |
| Wide scans | 4 | 0.299661 | 0.000712 | 0.000423 | 0.149630 |
| TPC-H | 22 | 1.515904 | 2.647785 | 2.010320 | 1.226686 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234266 | 0.668252 | 0.477585 | 0.385085 |
| Filters | 10 | 0.139032 | 0.278021 | 0.166661 | 0.090631 |
| Grouping | 25 | 0.804969 | 1.242741 | 1.096154 | 0.760208 |
| Distinct | 5 | 0.062627 | 0.094987 | 0.064119 | 0.041862 |
| Top-K | 9 | 0.325328 | 0.600727 | 0.809964 | 0.318678 |
| Joins | 24 | 0.809418 | 1.554487 | 0.966701 | 0.739144 |
| Sets | 2 | 0.052165 | 0.059737 | 0.049796 | 0.030772 |
| Windows | 1 | 0.012717 | 0.044859 | 0.014189 | 0.015429 |
| Wide scans | 4 | 0.353141 | 0.066576 | 0.052886 | 0.201214 |
| TPC-H | 22 | 1.595403 | 2.756637 | 2.087928 | 1.303394 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014682 | 0.014563 | 0.014636 | 0.014526 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156107 | 0.156890 | 0.156748 | 0.156716 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000894 | 0.000901 | 0.000902 | 0.000898 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171684 | 0.172354 | 0.172286 | 0.172140 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038619 | 0.039914 | 0.038336 | 0.038081 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.784061 | 6.540514 | 5.121969 | 3.300370 | — | — | — |
| Other work inside `collect()` | 0.081422 | 0.200399 | 0.072068 | 0.066547 | — | — | — |
| Public `collect()` | 3.865483 | 6.740913 | 5.194037 | 3.366917 | 2.318495 | — | — |
| Arrow export | 0.223620 | 0.227844 | 0.227039 | 0.234380 | 0.214507 | — | — |
| Execution through Arrow | 4.089103 | 6.968756 | 5.421076 | 3.601297 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.127722 | 7.008671 | 5.459412 | 3.639378 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.299405 | 7.181025 | 5.631697 | 3.811518 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014682 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156107 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171684 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038619 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.784061 | — | — | — |
| Other work inside `collect()` | 0.081422 | — | — | — |
| Public `collect()` | 3.865483 | 2.318495 | — | — |
| Arrow export | 0.223620 | 0.214507 | — | — |
| Execution through Arrow | 4.089103 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.127722 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.299405 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.816052 | 0.332927 | 0.483125 | 26.3% |
| Direct joins, outer joins and fanout | 22 | 0.738605 | 0.429731 | 0.308874 | 16.8% |
| Repeated inputs and subqueries | 9 | 0.451545 | 0.192092 | 0.259453 | 14.1% |
| Grouping and DISTINCT | 30 | 0.880369 | 0.638792 | 0.241577 | 13.2% |
| Lookups and filters | 19 | 0.373298 | 0.158682 | 0.214616 | 11.7% |
| Wide scans | 4 | 0.353141 | 0.204993 | 0.148148 | 8.1% |
| Decimal and conditional reductions | 2 | 0.124503 | 0.032820 | 0.091684 | 5.0% |
| Top-K | 9 | 0.325328 | 0.263112 | 0.062217 | 3.4% |
| Sets | 2 | 0.052165 | 0.036130 | 0.016034 | 0.9% |
| Windows | 1 | 0.012717 | 0.004359 | 0.008357 | 0.5% |
| **All common answers** | 109 | 4.127722 | 2.293637 | 1.834085 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.52% | 0.003969 | 1.344217 | 0.019276 | 0.001813 | 1.369275 |
| Joins | 24 | 20.88% | 0.003369 | 0.790139 | 0.014371 | 0.001539 | 0.809418 |
| Grouping | 24 | 18.50% | 0.007715 | 0.700229 | 0.014595 | 0.047214 | 0.769753 |
| Top-K | 9 | 8.38% | 0.001144 | 0.317227 | 0.006211 | 0.000745 | 0.325328 |
| Wide scans | 4 | 7.92% | 0.005276 | 0.299661 | 0.005481 | 0.042723 | 0.353141 |
| Filters | 10 | 3.48% | 0.001444 | 0.131600 | 0.005395 | 0.000593 | 0.139032 |
| Lookups | 9 | 2.09% | 0.014634 | 0.079268 | 0.011854 | 0.128511 | 0.234266 |
| Distinct | 5 | 1.56% | 0.000611 | 0.059181 | 0.002529 | 0.000306 | 0.062627 |
| Sets | 2 | 1.34% | 0.000301 | 0.050582 | 0.001165 | 0.000117 | 0.052165 |
| Windows | 1 | 0.32% | 0.000155 | 0.011957 | 0.000545 | 0.000059 | 0.012717 |
| **All common answers** | 109 | 100.00% | 0.038619 | 3.784061 | 0.081422 | 0.223620 | 4.127722 |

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
| Standard (80) | 2.435601 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.369275 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.322846 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.369275 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.809418 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.769753 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353141 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.325328 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234266 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139032 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062627 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052165 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012717 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.369275 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.854320 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.579649 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.520702 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.322846 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.267202 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213728 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.389067 | 0.047404 |
| Including session setup | 4.511398 | 4.560750 | 0.049352 |

**Drop** on the SQL-through-Arrow total.
