## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014757 | 0.014546 | 0.014584 | 0.014760 |
| Context creation | 0.158843 | 0.157135 | 0.157025 | 0.158339 |
| Registration | 0.000916 | 0.000898 | 0.000888 | 0.000903 |
| Session setup | 0.174516 | 0.172580 | 0.172497 | 0.174003 |
| SQL declaration | 0.043333 | 0.045438 | 0.042998 | 0.043757 |
| Engine execution | 4.615198 | 8.058929 | 6.509005 | 4.008637 |
| Other work inside `collect()` | 0.084933 | 0.205045 | 0.074645 | 0.069360 |
| Public `collect()` | 4.700131 | 8.263974 | 6.583650 | 4.077997 |
| Arrow export | 0.281987 | 0.275528 | 0.273496 | 0.279951 |
| Execution through Arrow | 4.982119 | 8.539502 | 6.857146 | 4.357948 |
| **SQL through Arrow** | 5.025452 | 8.584940 | 6.900144 | 4.401705 |
| **With session setup** | 5.199967 | 8.757519 | 7.072641 | 4.575707 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076446 | 0.488280 | 0.318759 | 0.202499 |
| Filters | 10 | 0.130822 | 0.268663 | 0.159416 | 0.083757 |
| Grouping | 25 | 0.721852 | 1.164592 | 1.027270 | 0.679399 |
| Distinct | 5 | 0.057541 | 0.089028 | 0.060383 | 0.038380 |
| Top-K | 9 | 0.313175 | 0.585761 | 0.818189 | 0.298877 |
| Joins | 24 | 0.926140 | 2.112145 | 1.113336 | 0.816384 |
| Sets | 2 | 0.049765 | 0.057793 | 0.048492 | 0.028554 |
| Windows | 1 | 0.012424 | 0.043996 | 0.013621 | 0.014571 |
| Wide scans | 4 | 0.301185 | 0.000725 | 0.450846 | 0.136474 |
| TPC-H | 22 | 2.025847 | 3.247947 | 2.498693 | 1.709742 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.239220 | 0.662157 | 0.472049 | 0.366454 |
| Filters | 10 | 0.138507 | 0.283575 | 0.166128 | 0.090373 |
| Grouping | 25 | 0.795040 | 1.252954 | 1.095614 | 0.745026 |
| Distinct | 5 | 0.061097 | 0.096106 | 0.063366 | 0.041292 |
| Top-K | 9 | 0.321254 | 0.610536 | 0.824919 | 0.304883 |
| Joins | 24 | 0.945362 | 2.148200 | 1.130338 | 0.833076 |
| Sets | 2 | 0.051295 | 0.060744 | 0.049874 | 0.030419 |
| Windows | 1 | 0.013146 | 0.045436 | 0.014280 | 0.015196 |
| Wide scans | 4 | 0.354379 | 0.066994 | 0.505784 | 0.188176 |
| TPC-H | 22 | 2.106151 | 3.358238 | 2.577792 | 1.786809 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014757 | 0.014546 | 0.014584 | 0.014760 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158843 | 0.157135 | 0.157025 | 0.158339 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000916 | 0.000898 | 0.000888 | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174516 | 0.172580 | 0.172497 | 0.174003 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038245 | 0.040448 | 0.038235 | 0.038622 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.306585 | 7.605727 | 6.121021 | 3.717700 | — | — | — |
| Other work inside `collect()` | 0.081594 | 0.199575 | 0.071643 | 0.066436 | — | — | — |
| Public `collect()` | 4.388178 | 7.805302 | 6.192664 | 3.784136 | 2.318495 | — | — |
| Arrow export | 0.233992 | 0.226926 | 0.225534 | 0.232044 | 0.214507 | — | — |
| Execution through Arrow | 4.622171 | 8.032228 | 6.418198 | 4.016181 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.660415 | 8.072676 | 6.456434 | 4.054802 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.834931 | 8.245255 | 6.628931 | 4.228805 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014757 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158843 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000916 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174516 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038245 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.306585 | — | — | — |
| Other work inside `collect()` | 0.081594 | — | — | — |
| Public `collect()` | 4.388178 | 2.318495 | — | — |
| Arrow export | 0.233992 | 0.214507 | — | — |
| Execution through Arrow | 4.622171 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.660415 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.834931 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.191656 | 0.332927 | 0.858729 | 36.3% |
| Repeated inputs and subqueries | 9 | 0.526056 | 0.192092 | 0.333963 | 14.1% |
| Direct joins, outer joins and fanout | 22 | 0.747197 | 0.429731 | 0.317466 | 13.4% |
| Grouping and DISTINCT | 30 | 0.870342 | 0.638792 | 0.231550 | 9.8% |
| Lookups and filters | 19 | 0.377726 | 0.158682 | 0.219044 | 9.3% |
| Decimal and conditional reductions | 2 | 0.207365 | 0.032820 | 0.174546 | 7.4% |
| Wide scans | 4 | 0.354379 | 0.204993 | 0.149386 | 6.3% |
| Top-K | 9 | 0.321254 | 0.263112 | 0.058143 | 2.5% |
| Sets | 2 | 0.051295 | 0.036130 | 0.015165 | 0.6% |
| Windows | 1 | 0.013146 | 0.004359 | 0.008787 | 0.4% |
| **All common answers** | 109 | 4.660415 | 2.293637 | 2.366778 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.64% | 0.003866 | 1.750189 | 0.018932 | 0.001823 | 1.774811 |
| Joins | 24 | 21.51% | 0.003340 | 0.926140 | 0.014377 | 0.001506 | 0.945362 |
| Grouping | 24 | 16.00% | 0.007704 | 0.688897 | 0.014789 | 0.049954 | 0.761343 |
| Top-K | 9 | 7.27% | 0.001128 | 0.313175 | 0.006198 | 0.000753 | 0.321254 |
| Wide scans | 4 | 6.99% | 0.005019 | 0.301185 | 0.005542 | 0.042633 | 0.354379 |
| Filters | 10 | 3.04% | 0.001512 | 0.130822 | 0.005553 | 0.000620 | 0.138507 |
| Lookups | 9 | 1.78% | 0.014640 | 0.076446 | 0.011912 | 0.136222 | 0.239220 |
| Distinct | 5 | 1.34% | 0.000628 | 0.057541 | 0.002615 | 0.000314 | 0.061097 |
| Sets | 2 | 1.16% | 0.000271 | 0.049765 | 0.001143 | 0.000116 | 0.051295 |
| Windows | 1 | 0.29% | 0.000137 | 0.012424 | 0.000533 | 0.000051 | 0.013146 |
| **All common answers** | 109 | 100.00% | 0.038245 | 4.306585 | 0.081594 | 0.233992 | 4.660415 |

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
| Standard (80) | 2.561879 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.774811 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.323725 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.774811 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.945362 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.761343 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.354379 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.321254 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.239220 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138507 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061097 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051295 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013146 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.774811 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.852088 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.718162 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.520813 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.323725 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.256832 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213984 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.060688 | 5.025452 | -0.035237 |
| Including session setup | 5.235614 | 5.199967 | -0.035647 |

**Retain** on the SQL-through-Arrow total.
