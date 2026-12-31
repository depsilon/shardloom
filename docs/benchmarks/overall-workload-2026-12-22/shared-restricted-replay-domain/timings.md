## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017321 | 0.017095 | 0.017077 | 0.017161 |
| Context creation | 0.182119 | 0.180518 | 0.180668 | 0.181113 |
| Registration | 0.000909 | 0.000905 | 0.000906 | 0.000906 |
| Session setup | 0.200349 | 0.198518 | 0.198650 | 0.199180 |
| SQL declaration | 0.046815 | 0.048470 | 0.046971 | 0.046495 |
| Engine execution | 4.118229 | 7.263545 | 5.453706 | 3.890759 |
| Other work inside `collect()` | 0.147486 | 0.265472 | 0.138963 | 0.120371 |
| Public `collect()` | 4.265715 | 7.529017 | 5.592669 | 4.011129 |
| Arrow export | 0.333594 | 0.332229 | 0.332620 | 0.335024 |
| Execution through Arrow | 4.599310 | 7.861246 | 5.925289 | 4.346153 |
| **SQL through Arrow** | 4.646124 | 7.909716 | 5.972260 | 4.392648 |
| **With session setup** | 4.846474 | 8.108234 | 6.170910 | 4.591828 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.092022 | 0.543660 | 0.339760 | 0.306510 |
| Filters | 10 | 0.134530 | 0.291576 | 0.159517 | 0.082472 |
| Grouping | 25 | 0.757255 | 1.217289 | 1.029948 | 0.727964 |
| Distinct | 5 | 0.059944 | 0.088436 | 0.060799 | 0.038513 |
| Top-K | 9 | 0.323276 | 0.617105 | 0.843912 | 0.323238 |
| Joins | 24 | 0.800382 | 1.573779 | 0.943882 | 0.758072 |
| Sets | 2 | 0.050535 | 0.057417 | 0.048337 | 0.028614 |
| Windows | 1 | 0.011897 | 0.042690 | 0.013652 | 0.014262 |
| Wide scans | 4 | 0.335195 | 0.000714 | 0.000424 | 0.299273 |
| TPC-H | 22 | 1.553195 | 2.830880 | 2.013475 | 1.311842 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.274870 | 0.744092 | 0.521285 | 0.488189 |
| Filters | 10 | 0.142675 | 0.306995 | 0.166578 | 0.089033 |
| Grouping | 25 | 0.839011 | 1.319613 | 1.110247 | 0.809457 |
| Distinct | 5 | 0.063535 | 0.095660 | 0.064107 | 0.041524 |
| Top-K | 9 | 0.331550 | 0.642732 | 0.850956 | 0.329439 |
| Joins | 24 | 0.856456 | 1.637921 | 0.996702 | 0.799076 |
| Sets | 2 | 0.052081 | 0.060416 | 0.049719 | 0.030437 |
| Windows | 1 | 0.012653 | 0.044172 | 0.014333 | 0.014915 |
| Wide scans | 4 | 0.402766 | 0.082204 | 0.065732 | 0.364747 |
| TPC-H | 22 | 1.670529 | 2.975912 | 2.132600 | 1.425832 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.017321 | 0.017095 | 0.017077 | 0.017161 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.182119 | 0.180518 | 0.180668 | 0.181113 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000909 | 0.000905 | 0.000906 | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.200349 | 0.198518 | 0.198650 | 0.199180 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041390 | 0.043048 | 0.041475 | 0.041050 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.907908 | 6.914685 | 5.171103 | 3.667037 | — | — | — |
| Other work inside `collect()` | 0.143994 | 0.259274 | 0.135689 | 0.117189 | — | — | — |
| Public `collect()` | 4.051902 | 7.173959 | 5.306792 | 3.784226 | 2.318495 | — | — |
| Arrow export | 0.272826 | 0.275565 | 0.271814 | 0.276150 | 0.214507 | — | — |
| Execution through Arrow | 4.324728 | 7.449524 | 5.578606 | 4.060376 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.366117 | 7.492573 | 5.620081 | 4.101426 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.566467 | 7.691090 | 5.818731 | 4.300606 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017321 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.182119 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.200349 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041390 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.907908 | — | — | — |
| Other work inside `collect()` | 0.143994 | — | — | — |
| Public `collect()` | 4.051902 | 2.318495 | — | — |
| Arrow export | 0.272826 | 0.214507 | — | — |
| Execution through Arrow | 4.324728 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.366117 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.566467 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.849821 | 0.332927 | 0.516894 | 24.9% |
| Direct joins, outer joins and fanout | 22 | 0.781831 | 0.429731 | 0.352100 | 17.0% |
| Grouping and DISTINCT | 30 | 0.919412 | 0.638792 | 0.280620 | 13.5% |
| Repeated inputs and subqueries | 9 | 0.472681 | 0.192092 | 0.280589 | 13.5% |
| Lookups and filters | 19 | 0.417545 | 0.158682 | 0.258862 | 12.5% |
| Wide scans | 4 | 0.402766 | 0.204993 | 0.197772 | 9.5% |
| Decimal and conditional reductions | 2 | 0.125780 | 0.032820 | 0.092961 | 4.5% |
| Top-K | 9 | 0.331550 | 0.263112 | 0.068439 | 3.3% |
| Sets | 2 | 0.052081 | 0.036130 | 0.015950 | 0.8% |
| Windows | 1 | 0.012653 | 0.004359 | 0.008293 | 0.4% |
| **All common answers** | 109 | 4.366117 | 2.293637 | 2.072480 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.23% | 0.003999 | 1.376667 | 0.042512 | 0.001874 | 1.425051 |
| Joins | 24 | 20.48% | 0.003364 | 0.800382 | 0.051167 | 0.001543 | 0.856456 |
| Grouping | 24 | 18.51% | 0.008563 | 0.723460 | 0.015245 | 0.057213 | 0.804482 |
| Wide scans | 4 | 8.58% | 0.005737 | 0.335195 | 0.006151 | 0.055682 | 0.402766 |
| Top-K | 9 | 8.27% | 0.001162 | 0.323276 | 0.006350 | 0.000763 | 0.331550 |
| Filters | 10 | 3.44% | 0.001705 | 0.134530 | 0.005756 | 0.000684 | 0.142675 |
| Lookups | 9 | 2.35% | 0.015775 | 0.092022 | 0.012514 | 0.154559 | 0.274870 |
| Distinct | 5 | 1.53% | 0.000657 | 0.059944 | 0.002608 | 0.000325 | 0.063535 |
| Sets | 2 | 1.29% | 0.000285 | 0.050535 | 0.001142 | 0.000119 | 0.052081 |
| Windows | 1 | 0.30% | 0.000144 | 0.011897 | 0.000548 | 0.000063 | 0.012653 |
| **All common answers** | 109 | 100.00% | 0.041390 | 3.907908 | 0.143994 | 0.272826 | 4.366117 |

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
| Standard (80) | 2.584096 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.425051 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.356970 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.425051 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.856456 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.804482 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.402766 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.331550 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.274870 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.142675 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063535 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052081 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012653 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.425051 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.904530 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.607793 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.578500 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.356970 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.274329 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.218944 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.646124 | 0.304461 |
| Including session setup | 4.511398 | 4.846474 | 0.335075 |

**Drop** on the SQL-through-Arrow total.
