## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014873 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.182239 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000334 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.197446 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040210 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 27.926725 | — | — | — |
| Other work inside `collect()` | 0.075752 | — | — | — |
| Public `collect()` | 28.002477 | 2.318495 | — | — |
| Arrow export | 0.225735 | 0.214507 | — | — |
| Execution through Arrow | 28.228212 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 28.268422 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 28.465868 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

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
| TPC-H (21) | 19.740927 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.594067 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.933428 | 0.302932 | 0.346990 | 0.393777 |

## Operators on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 19.740927 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.421727 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.018121 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.122254 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.640631 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.541442 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.356913 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.247833 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.136718 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041857 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 19.740927 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 2.905625 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.304296 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.497491 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.933428 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.445213 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.441442 | 0.098949 | 0.128492 | 0.108228 |

## Supplied Linux run

| Sum of SQL-through-Arrow medians in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 23.812932 | 4.838432 | 5.287766 | 5.654170 |
| Constrained (8) | 3.318697 | 1.022512 | 1.080204 | 1.236675 |
| TPC-H (1) | 1.291782 | 0.037937 | 0.045815 | 0.059169 |
| All (89) | 28.423411 | 5.898881 | 6.413785 | 6.950014 |
