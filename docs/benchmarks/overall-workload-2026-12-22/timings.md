## Local Parquet timing on 89 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014969 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.184903 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000340 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.200211 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.035166 | 0.006184 | 0.048935 | 0.020759 |
| Engine execution | 8.649139 | — | — | — |
| Other work inside `collect()` | 0.054322 | — | — | — |
| Public `collect()` | 8.703461 | 1.784699 | — | — |
| Arrow export | 0.270236 | 0.211862 | — | — |
| Execution through Arrow | 8.973697 | 1.996561 | 2.498983 | 2.202577 |
| **SQL through Arrow** | 9.008863 | 2.002745 | 2.547917 | 2.223336 |
| **With session setup** | 9.209074 | 2.324556 | 2.789503 | 2.606487 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## Coverage on all 111 cases

| Status | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| pass | 89 | 110 | 110 | 109 |
| semantics | 1 | 1 | 1 | 1 |
| mismatch | 0 | 0 | 0 | 1 |
| error | 15 | 0 | 0 | 0 |
| timeout | 6 | 0 | 0 | 0 |

## Workloads on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 7.608921 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.957998 | 0.302932 | 0.346990 | 0.393777 |
| TPC-H (1) | 0.441944 | 0.013576 | 0.016345 | 0.015628 |

## Operators on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Joins (24) | 3.404448 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.025900 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.140182 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.641378 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.555220 | 0.062900 | 0.094539 | 0.057761 |
| TPC-H (1) | 0.441944 | 0.013576 | 0.016345 | 0.015628 |
| Sets (2) | 0.370192 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.252188 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.134389 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.043022 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Join scale & fanout (16) | 2.886801 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.296774 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.512563 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.957998 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.457870 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.454914 | 0.098949 | 0.128492 | 0.108228 |
| TPC-H query workload (1) | 0.441944 | 0.013576 | 0.016345 | 0.015628 |

## Supplied Linux run

| Sum of SQL-through-Arrow medians in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 23.812932 | 4.838432 | 5.287766 | 5.654170 |
| Constrained (8) | 3.318697 | 1.022512 | 1.080204 | 1.236675 |
| TPC-H (1) | 1.291782 | 0.037937 | 0.045815 | 0.059169 |
| All (89) | 28.423411 | 5.898881 | 6.413785 | 6.950014 |
