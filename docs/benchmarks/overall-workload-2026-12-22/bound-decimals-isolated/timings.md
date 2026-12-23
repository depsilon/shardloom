## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015311 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.164548 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000934 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.180792 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.042481 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 19.883053 | — | — | — |
| Other work inside `collect()` | 0.085991 | — | — | — |
| Public `collect()` | 19.969044 | 2.318495 | — | — |
| Arrow export | 0.237234 | 0.214507 | — | — |
| Execution through Arrow | 20.206278 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 20.248759 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 20.429551 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 55.67% | 0.004503 | 11.067934 | 0.020784 | 0.001980 | 11.095201 |
| Joins | 24 | 17.78% | 0.003687 | 3.535309 | 0.015267 | 0.001657 | 3.555920 |
| Grouping | 24 | 11.32% | 0.008308 | 2.251319 | 0.014506 | 0.047069 | 2.321202 |
| Top-K | 9 | 5.67% | 0.001343 | 1.126453 | 0.006490 | 0.000790 | 1.135076 |
| Wide scans | 4 | 3.34% | 0.005497 | 0.664264 | 0.004661 | 0.047969 | 0.722391 |
| Distinct | 5 | 2.88% | 0.000684 | 0.573281 | 0.002808 | 0.000396 | 0.577168 |
| Sets | 2 | 1.94% | 0.000311 | 0.385587 | 0.001205 | 0.000148 | 0.387251 |
| Filters | 10 | 0.68% | 0.001756 | 0.136115 | 0.005775 | 0.000681 | 0.144327 |
| Lookups | 9 | 0.51% | 0.016238 | 0.100459 | 0.013889 | 0.136480 | 0.267066 |
| Windows | 1 | 0.21% | 0.000155 | 0.042331 | 0.000605 | 0.000065 | 0.043157 |
| **All common answers** | 109 | 100.00% | 0.042481 | 19.883053 | 0.085991 | 0.237234 | 20.248759 |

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
| TPC-H (21) | 11.095201 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 8.119195 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 1.034363 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 11.095201 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.555920 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.321202 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.135076 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.722391 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.577168 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.387251 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.267066 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.144327 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.043157 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 11.095201 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 3.022872 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.584308 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.592023 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 1.034363 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.460703 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.459288 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 19.501098 | 21.071174 | 1.570076 |
| Including session setup | 19.678484 | 21.251966 | 1.573481 |

**Drop** on the SQL-through-Arrow total.
