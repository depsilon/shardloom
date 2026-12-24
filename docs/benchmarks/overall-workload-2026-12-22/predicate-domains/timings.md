## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC |
| --- | ---: | ---: | ---: |
| Imports | 0.014927 | 0.015371 | 0.015753 |
| Context creation | 0.159352 | 0.164652 | 0.169561 |
| Registration | 0.000921 | 0.000944 | 0.000967 |
| Session setup | 0.175200 | 0.180967 | 0.186281 |
| SQL declaration | 0.045256 | 0.047002 | 0.046547 |
| Engine execution | 20.673147 | 29.304736 | 28.426484 |
| Other work inside `collect()` | 0.083648 | 0.207457 | 0.076164 |
| Public `collect()` | 20.756795 | 29.512193 | 28.502648 |
| Arrow export | 0.291671 | 0.309558 | 0.314910 |
| Execution through Arrow | 21.048467 | 29.821751 | 28.817558 |
| **SQL through Arrow** | 21.093722 | 29.868753 | 28.864105 |
| **With session setup** | 21.268922 | 30.049720 | 29.050387 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC |
| --- | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098211 | 0.566251 | 0.862556 |
| Filters | 10 | 0.138176 | 0.249640 | 0.258690 |
| Grouping | 25 | 2.214191 | 3.696927 | 3.589310 |
| Distinct | 5 | 0.578955 | 0.207292 | 0.783013 |
| Top-K | 9 | 1.144164 | 1.493483 | 2.970694 |
| Joins | 24 | 3.550271 | 5.402922 | 4.247726 |
| Sets | 2 | 0.362299 | 0.160446 | 0.408893 |
| Windows | 1 | 0.040252 | 0.100089 | 0.045315 |
| Wide scans | 4 | 0.621399 | 0.001098 | 1.253349 |
| TPC-H | 22 | 11.925228 | 17.426588 | 14.006937 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC |
| --- | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.255160 | 0.738812 | 1.018360 |
| Filters | 10 | 0.146110 | 0.265578 | 0.266038 |
| Grouping | 25 | 2.286116 | 3.791292 | 3.668662 |
| Distinct | 5 | 0.582895 | 0.215784 | 0.786714 |
| Top-K | 9 | 1.152608 | 1.518079 | 2.978303 |
| Joins | 24 | 3.571564 | 5.442733 | 4.266593 |
| Sets | 2 | 0.363996 | 0.163461 | 0.410495 |
| Windows | 1 | 0.041065 | 0.101588 | 0.046054 |
| Wide scans | 4 | 0.677537 | 0.066947 | 1.309452 |
| TPC-H | 22 | 12.016672 | 17.564479 | 14.113433 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014927 | 0.015371 | 0.015753 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159352 | 0.164652 | 0.169561 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000921 | 0.000944 | 0.000967 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175200 | 0.180967 | 0.186281 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040476 | 0.042089 | 0.041744 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 19.759303 | 28.014017 | 27.174467 | — | — | — |
| Other work inside `collect()` | 0.081435 | 0.202932 | 0.074095 | — | — | — |
| Public `collect()` | 19.840738 | 28.216948 | 27.248562 | 2.318495 | — | — |
| Arrow export | 0.233523 | 0.237678 | 0.241550 | 0.214507 | — | — |
| Execution through Arrow | 20.074262 | 28.454626 | 27.490112 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 20.114738 | 28.496715 | 27.531856 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 20.289938 | 28.677682 | 27.718137 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014927 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159352 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000921 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175200 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040476 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 19.759303 | — | — | — |
| Other work inside `collect()` | 0.081435 | — | — | — |
| Public `collect()` | 19.840738 | 2.318495 | — | — |
| Arrow export | 0.233523 | 0.214507 | — | — |
| Execution through Arrow | 20.074262 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 20.114738 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 20.289938 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 55.90% | 0.004442 | 11.045675 | 0.020662 | 0.002043 | 11.072823 |
| Joins | 24 | 17.97% | 0.003869 | 3.550271 | 0.015716 | 0.001708 | 3.571564 |
| Grouping | 24 | 11.03% | 0.008247 | 2.179901 | 0.014537 | 0.048296 | 2.250981 |
| Top-K | 9 | 5.79% | 0.001256 | 1.144164 | 0.006387 | 0.000801 | 1.152608 |
| Wide scans | 4 | 3.14% | 0.005103 | 0.621399 | 0.004628 | 0.046407 | 0.677537 |
| Distinct | 5 | 2.93% | 0.000712 | 0.578955 | 0.002841 | 0.000386 | 0.582895 |
| Sets | 2 | 1.83% | 0.000324 | 0.362299 | 0.001215 | 0.000158 | 0.363996 |
| Filters | 10 | 0.70% | 0.001585 | 0.138176 | 0.005675 | 0.000674 | 0.146110 |
| Lookups | 9 | 0.50% | 0.014785 | 0.098211 | 0.009178 | 0.132985 | 0.255160 |
| Windows | 1 | 0.20% | 0.000153 | 0.040252 | 0.000595 | 0.000065 | 0.041065 |
| **All common answers** | 109 | 100.00% | 0.040476 | 19.759303 | 0.081435 | 0.233523 | 20.114738 |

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
| TPC-H (21) | 11.072823 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 8.024575 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 1.017340 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 11.072823 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.571564 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.250981 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.152608 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.677537 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.582895 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.363996 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.255160 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.146110 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041065 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 11.072823 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 3.049426 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.515693 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.556253 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 1.017340 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.454076 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.449127 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 18.993151 | 21.093722 | 2.100571 |
| Including session setup | 19.163215 | 21.268922 | 2.105707 |

**Drop** on the SQL-through-Arrow total.
