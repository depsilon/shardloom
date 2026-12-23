## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015266 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.190277 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000378 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.205922 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.044889 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 26.637650 | — | — | — |
| Other work inside `collect()` | 0.083007 | — | — | — |
| Public `collect()` | 26.720658 | 2.318495 | — | — |
| Arrow export | 0.242963 | 0.214507 | — | — |
| Execution through Arrow | 26.963620 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 27.008509 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 27.214431 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 66.09% | 0.004746 | 17.606016 | 0.021214 | 0.002515 | 17.634491 |
| Joins | 24 | 13.73% | 0.003787 | 3.656283 | 0.015749 | 0.002190 | 3.678009 |
| Grouping | 24 | 8.59% | 0.009215 | 2.287898 | 0.014887 | 0.051693 | 2.363693 |
| Top-K | 9 | 4.55% | 0.001328 | 1.212481 | 0.006751 | 0.000998 | 1.221557 |
| Wide scans | 4 | 2.34% | 0.006148 | 0.622406 | 0.004751 | 0.047296 | 0.680601 |
| Distinct | 5 | 2.24% | 0.000732 | 0.597280 | 0.002864 | 0.000456 | 0.601332 |
| Sets | 2 | 1.41% | 0.000316 | 0.375249 | 0.001236 | 0.000177 | 0.376978 |
| Filters | 10 | 0.51% | 0.001585 | 0.134942 | 0.005644 | 0.000847 | 0.143018 |
| Lookups | 9 | 0.38% | 0.016871 | 0.102485 | 0.009324 | 0.136703 | 0.265383 |
| Windows | 1 | 0.16% | 0.000162 | 0.042610 | 0.000588 | 0.000088 | 0.043448 |
| **All common answers** | 109 | 100.00% | 0.044889 | 26.637650 | 0.083007 | 0.242963 | 27.008509 |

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
| TPC-H (21) | 17.634491 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 8.294587 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 1.079431 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 17.634491 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.678009 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.363693 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.221557 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.680601 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.601332 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.376978 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.265383 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.143018 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.043448 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 17.634491 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 3.128278 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.632162 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.617473 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 1.079431 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.461956 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.454719 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 30.417444 | 29.631835 | -0.785609 |
| Including session setup | 30.621566 | 29.837757 | -0.783809 |

**Retain** on the SQL-through-Arrow total.
