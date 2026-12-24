## ShardLoom by input on the same build

Direct Vortex uses persisted native files. Preparation is separate.
Only the full Parquet workflow determines whether to retain a change.

**Incomplete direct Vortex control.** 6 of 111 calls lack a verified result. No full timing is reported.
- tpch / 2048 MiB / q01 (timeout)
- tpch / 2048 MiB / q05 (timeout)
- tpch / 2048 MiB / q06 (timeout)
- tpch / 2048 MiB / q13 (timeout)
- tpch / 2048 MiB / q18 (timeout)
- tpch / 2048 MiB / q21 (timeout)

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014889 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158119 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173919 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038063 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.408455 | — | — | — |
| Other work inside `collect()` | 0.075735 | — | — | — |
| Public `collect()` | 18.484190 | 2.318495 | — | — |
| Arrow export | 0.220579 | 0.214507 | — | — |
| Execution through Arrow | 18.704769 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 18.742832 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 18.916752 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 55.06% | 0.004227 | 10.135262 | 0.019565 | 0.001778 | 10.160831 |
| Joins | 24 | 18.72% | 0.003334 | 3.446945 | 0.014147 | 0.001468 | 3.465894 |
| Grouping | 24 | 10.63% | 0.007564 | 1.957549 | 0.013451 | 0.044616 | 2.023180 |
| Top-K | 9 | 5.99% | 0.001120 | 1.103397 | 0.006050 | 0.000700 | 1.111267 |
| Wide scans | 4 | 3.19% | 0.005074 | 0.587428 | 0.004432 | 0.045421 | 0.642355 |
| Distinct | 5 | 3.04% | 0.000609 | 0.558807 | 0.002505 | 0.000308 | 0.562227 |
| Sets | 2 | 1.89% | 0.000247 | 0.348378 | 0.001078 | 0.000131 | 0.349833 |
| Filters | 10 | 0.71% | 0.001450 | 0.131543 | 0.005307 | 0.000620 | 0.138921 |
| Lookups | 9 | 0.53% | 0.014291 | 0.097904 | 0.008651 | 0.125487 | 0.246333 |
| Windows | 1 | 0.22% | 0.000146 | 0.041242 | 0.000551 | 0.000051 | 0.041990 |
| **All common answers** | 109 | 100.00% | 0.038063 | 18.408455 | 0.075735 | 0.220579 | 18.742832 |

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
| TPC-H (21) | 10.160831 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.619105 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.962896 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 10.160831 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.465894 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.023180 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.111267 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.642355 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.562227 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.349833 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.246333 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138921 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041990 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 10.160831 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 2.950081 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.302594 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.491894 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.962896 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.442905 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.431631 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 19.501098 | 19.587965 | 0.086868 |
| Including session setup | 19.678484 | 19.761885 | 0.083401 |

**Drop** on the SQL-through-Arrow total.
