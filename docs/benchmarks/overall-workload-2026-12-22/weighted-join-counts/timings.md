## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014708 | 0.014728 | 0.014613 | 0.014698 |
| Context creation | 0.158263 | 0.155570 | 0.156755 | 0.158475 |
| Registration | 0.000910 | 0.000897 | 0.000894 | 0.000908 |
| Session setup | 0.173880 | 0.171195 | 0.172263 | 0.174080 |
| SQL declaration | 0.042718 | 0.044079 | 0.042398 | 0.042443 |
| Engine execution | 9.577241 | 18.025062 | 13.790360 | 9.030191 |
| Other work inside `collect()` | 0.077961 | 0.191451 | 0.067115 | 0.061812 |
| Public `collect()` | 9.655202 | 18.216513 | 13.857475 | 9.092004 |
| Arrow export | 0.271544 | 0.268351 | 0.268182 | 0.269331 |
| Execution through Arrow | 9.926746 | 18.484864 | 14.125657 | 9.361335 |
| **SQL through Arrow** | 9.969464 | 18.528943 | 14.168055 | 9.403778 |
| **With session setup** | 10.143344 | 18.700139 | 14.340318 | 9.577858 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098347 | 0.552076 | 0.654498 | 0.253273 |
| Filters | 10 | 0.133437 | 0.237752 | 0.185136 | 0.086618 |
| Grouping | 25 | 1.175202 | 1.961662 | 1.635794 | 1.136061 |
| Distinct | 5 | 0.169133 | 0.184536 | 0.206427 | 0.155514 |
| Top-K | 9 | 0.559972 | 1.407324 | 1.797238 | 0.797698 |
| Joins | 24 | 1.330952 | 3.315933 | 1.837881 | 1.255522 |
| Sets | 2 | 0.143499 | 0.154310 | 0.137607 | 0.090212 |
| Windows | 1 | 0.042022 | 0.095129 | 0.041348 | 0.044256 |
| Wide scans | 4 | 0.605213 | 0.001038 | 0.772123 | 0.446179 |
| TPC-H | 22 | 5.319464 | 10.115300 | 6.522307 | 4.764858 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.247999 | 0.715943 | 0.803421 | 0.401375 |
| Filters | 10 | 0.140925 | 0.252434 | 0.191637 | 0.093126 |
| Grouping | 25 | 1.242287 | 2.043782 | 1.699234 | 1.199114 |
| Distinct | 5 | 0.172619 | 0.191834 | 0.209441 | 0.158559 |
| Top-K | 9 | 0.567791 | 1.430532 | 1.803759 | 0.803676 |
| Joins | 24 | 1.350133 | 3.351283 | 1.854542 | 1.271949 |
| Sets | 2 | 0.144965 | 0.157146 | 0.138912 | 0.091540 |
| Windows | 1 | 0.042775 | 0.096524 | 0.041978 | 0.044877 |
| Wide scans | 4 | 0.660549 | 0.064836 | 0.825833 | 0.499653 |
| TPC-H | 22 | 5.399421 | 10.224629 | 6.599300 | 4.839909 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014708 | 0.014728 | 0.014613 | 0.014698 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158263 | 0.155570 | 0.156755 | 0.158475 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000910 | 0.000897 | 0.000894 | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173880 | 0.171195 | 0.172263 | 0.174080 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037729 | 0.039158 | 0.037721 | 0.037428 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.054946 | 17.404314 | 13.185074 | 8.505674 | — | — | — |
| Other work inside `collect()` | 0.075817 | 0.187190 | 0.065234 | 0.059977 | — | — | — |
| Public `collect()` | 9.130763 | 17.591504 | 13.250308 | 8.565652 | 2.318495 | — | — |
| Arrow export | 0.222719 | 0.219179 | 0.221066 | 0.222262 | 0.214507 | — | — |
| Execution through Arrow | 9.353482 | 17.810683 | 13.471374 | 8.787914 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.391211 | 17.849841 | 13.509095 | 8.825342 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.565091 | 18.021036 | 13.681357 | 8.999422 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014708 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158263 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173880 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037729 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.054946 | — | — | — |
| Other work inside `collect()` | 0.075817 | — | — | — |
| Public `collect()` | 9.130763 | 2.318495 | — | — |
| Arrow export | 0.222719 | 0.214507 | — | — |
| Execution through Arrow | 9.353482 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.391211 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.565091 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.543501 | 0.332927 | 2.210574 | 31.1% |
| Repeated inputs and subqueries | 9 | 2.188509 | 0.192092 | 1.996417 | 28.1% |
| Grouping and DISTINCT | 30 | 1.462815 | 0.638792 | 0.824023 | 11.6% |
| Direct joins, outer joins and fanout | 22 | 1.092961 | 0.429731 | 0.663230 | 9.3% |
| Wide scans | 4 | 0.660549 | 0.204993 | 0.455556 | 6.4% |
| Top-K | 9 | 0.567791 | 0.263112 | 0.304679 | 4.3% |
| Decimal and conditional reductions | 2 | 0.298421 | 0.032820 | 0.265601 | 3.7% |
| Lookups and filters | 19 | 0.388924 | 0.158682 | 0.230242 | 3.2% |
| Sets | 2 | 0.144965 | 0.036130 | 0.108835 | 1.5% |
| Windows | 1 | 0.042775 | 0.004359 | 0.038416 | 0.5% |
| **All common answers** | 109 | 9.391211 | 2.293637 | 7.097574 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 53.36% | 0.003945 | 4.831561 | 0.018979 | 0.001789 | 4.856274 |
| Joins | 24 | 14.70% | 0.003345 | 1.330952 | 0.014320 | 0.001516 | 1.350133 |
| Grouping | 24 | 12.60% | 0.007724 | 1.140810 | 0.013716 | 0.044931 | 1.207181 |
| Wide scans | 4 | 6.68% | 0.004976 | 0.605213 | 0.004450 | 0.045910 | 0.660549 |
| Top-K | 9 | 6.18% | 0.001098 | 0.559972 | 0.006007 | 0.000714 | 0.567791 |
| Distinct | 5 | 1.87% | 0.000602 | 0.169133 | 0.002574 | 0.000311 | 0.172619 |
| Sets | 2 | 1.58% | 0.000269 | 0.143499 | 0.001076 | 0.000121 | 0.144965 |
| Filters | 10 | 1.47% | 0.001462 | 0.133437 | 0.005408 | 0.000617 | 0.140925 |
| Lookups | 9 | 1.09% | 0.014161 | 0.098347 | 0.008739 | 0.126752 | 0.247999 |
| Windows | 1 | 0.46% | 0.000147 | 0.042022 | 0.000549 | 0.000057 | 0.042775 |
| **All common answers** | 109 | 100.00% | 0.037729 | 9.054946 | 0.075817 | 0.222719 | 9.391211 |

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
| TPC-H (21) | 4.856274 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.046783 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.488153 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 4.856274 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.350133 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.207181 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.660549 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.567791 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.247999 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172619 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.144965 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.140925 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042775 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 4.856274 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.307409 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.094349 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.968052 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488153 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.357101 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.319871 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 10.183822 | 9.969464 | -0.214358 |
| Including session setup | 10.357624 | 10.143344 | -0.214279 |

**Retain** on the SQL-through-Arrow total.
