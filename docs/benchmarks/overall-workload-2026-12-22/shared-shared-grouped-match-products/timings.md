## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014816 | 0.015081 | 0.014817 | 0.015133 |
| Context creation | 0.160157 | 0.160483 | 0.159633 | 0.162595 |
| Registration | 0.000976 | 0.000927 | 0.000966 | 0.000952 |
| Session setup | 0.175949 | 0.176491 | 0.175416 | 0.178680 |
| SQL declaration | 0.045413 | 0.047140 | 0.044878 | 0.046398 |
| Engine execution | 4.086706 | 6.951132 | 5.530934 | 3.761030 |
| Other work inside `collect()` | 0.089276 | 0.212356 | 0.078151 | 0.077146 |
| Public `collect()` | 4.175982 | 7.163488 | 5.609085 | 3.838177 |
| Arrow export | 0.282336 | 0.277648 | 0.280638 | 0.302221 |
| Execution through Arrow | 4.458318 | 7.441136 | 5.889723 | 4.140398 |
| **SQL through Arrow** | 4.503731 | 7.488275 | 5.934601 | 4.186796 |
| **With session setup** | 4.679680 | 7.664766 | 6.110017 | 4.365475 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078702 | 0.489847 | 0.327272 | 0.235156 |
| Filters | 10 | 0.132100 | 0.271150 | 0.161627 | 0.087654 |
| Grouping | 25 | 0.740304 | 1.172637 | 1.038933 | 0.721322 |
| Distinct | 5 | 0.059889 | 0.090593 | 0.061592 | 0.040110 |
| Top-K | 9 | 0.319118 | 0.579947 | 0.827879 | 0.330748 |
| Joins | 24 | 0.820135 | 1.522482 | 1.024773 | 0.770956 |
| Sets | 2 | 0.051494 | 0.057133 | 0.049522 | 0.029219 |
| Windows | 1 | 0.012054 | 0.044324 | 0.013748 | 0.015205 |
| Wide scans | 4 | 0.305128 | 0.000732 | 0.000440 | 0.156392 |
| TPC-H | 22 | 1.567782 | 2.722286 | 2.025148 | 1.374267 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.239213 | 0.669337 | 0.485491 | 0.401674 |
| Filters | 10 | 0.140114 | 0.286904 | 0.168806 | 0.094724 |
| Grouping | 25 | 0.813150 | 1.261445 | 1.111873 | 0.796704 |
| Distinct | 5 | 0.063575 | 0.098019 | 0.064823 | 0.043300 |
| Top-K | 9 | 0.327598 | 0.605804 | 0.835018 | 0.337461 |
| Joins | 24 | 0.840672 | 1.560121 | 1.043208 | 0.789397 |
| Sets | 2 | 0.053153 | 0.060265 | 0.051119 | 0.031196 |
| Windows | 1 | 0.012840 | 0.045856 | 0.014444 | 0.015993 |
| Wide scans | 4 | 0.359479 | 0.068069 | 0.053683 | 0.220743 |
| TPC-H | 22 | 1.653938 | 2.832457 | 2.106137 | 1.455605 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014816 | 0.015081 | 0.014817 | 0.015133 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160157 | 0.160483 | 0.159633 | 0.162595 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000976 | 0.000927 | 0.000966 | 0.000952 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175949 | 0.176491 | 0.175416 | 0.178680 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040238 | 0.042224 | 0.039878 | 0.041479 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.876559 | 6.643552 | 5.254707 | 3.550932 | — | — | — |
| Other work inside `collect()` | 0.085982 | 0.206827 | 0.075086 | 0.074149 | — | — | — |
| Public `collect()` | 3.962541 | 6.850379 | 5.329792 | 3.625081 | 2.318495 | — | — |
| Arrow export | 0.231051 | 0.230467 | 0.232124 | 0.253952 | 0.214507 | — | — |
| Execution through Arrow | 4.193592 | 7.080845 | 5.561916 | 3.879033 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.233831 | 7.123069 | 5.601794 | 3.920512 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.409779 | 7.299560 | 5.777211 | 4.099192 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014816 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160157 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000976 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175949 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040238 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.876559 | — | — | — |
| Other work inside `collect()` | 0.085982 | — | — | — |
| Public `collect()` | 3.962541 | 2.318495 | — | — |
| Arrow export | 0.231051 | 0.214507 | — | — |
| Execution through Arrow | 4.193592 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.233831 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.409779 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.867123 | 0.332927 | 0.534197 | 27.5% |
| Direct joins, outer joins and fanout | 22 | 0.747739 | 0.429731 | 0.318008 | 16.4% |
| Repeated inputs and subqueries | 9 | 0.467935 | 0.192092 | 0.275843 | 14.2% |
| Grouping and DISTINCT | 30 | 0.890285 | 0.638792 | 0.251493 | 13.0% |
| Lookups and filters | 19 | 0.379326 | 0.158682 | 0.220644 | 11.4% |
| Wide scans | 4 | 0.359479 | 0.204993 | 0.154486 | 8.0% |
| Decimal and conditional reductions | 2 | 0.128353 | 0.032820 | 0.095533 | 4.9% |
| Top-K | 9 | 0.327598 | 0.263112 | 0.064486 | 3.3% |
| Sets | 2 | 0.053153 | 0.036130 | 0.017023 | 0.9% |
| Windows | 1 | 0.012840 | 0.004359 | 0.008481 | 0.4% |
| **All common answers** | 109 | 4.233831 | 2.293637 | 1.940193 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.93% | 0.004302 | 1.392716 | 0.020858 | 0.002031 | 1.419907 |
| Joins | 24 | 21.16% | 0.003612 | 0.820135 | 0.015248 | 0.001676 | 0.840672 |
| Grouping | 24 | 18.19% | 0.008182 | 0.705224 | 0.015599 | 0.048276 | 0.777281 |
| Top-K | 9 | 8.23% | 0.001196 | 0.319118 | 0.006478 | 0.000807 | 0.327598 |
| Wide scans | 4 | 7.87% | 0.005350 | 0.305128 | 0.005588 | 0.043413 | 0.359479 |
| Filters | 10 | 3.41% | 0.001559 | 0.132100 | 0.005800 | 0.000655 | 0.140114 |
| Lookups | 9 | 2.03% | 0.014902 | 0.078702 | 0.011926 | 0.133683 | 0.239213 |
| Distinct | 5 | 1.54% | 0.000663 | 0.059889 | 0.002703 | 0.000320 | 0.063575 |
| Sets | 2 | 1.33% | 0.000312 | 0.051494 | 0.001216 | 0.000131 | 0.053153 |
| Windows | 1 | 0.31% | 0.000161 | 0.012054 | 0.000567 | 0.000058 | 0.012840 |
| **All common answers** | 109 | 100.00% | 0.040238 | 3.876559 | 0.085982 | 0.231051 | 4.233831 |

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
| Standard (80) | 2.481880 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.419907 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.332043 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.419907 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.840672 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.777281 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.359479 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.327598 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.239213 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.140114 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063575 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.053153 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012840 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.419907 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.864756 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.605006 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.529117 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.332043 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.268311 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214691 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.406987 | 4.503731 | 0.096744 |
| Including session setup | 4.579422 | 4.679680 | 0.100258 |

**Drop** on the SQL-through-Arrow total.
