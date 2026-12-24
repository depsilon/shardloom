## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.018643 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.186579 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000961 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.206182 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.045543 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 25.614995 | — | — | — |
| Other work inside `collect()` | 0.081059 | — | — | — |
| Public `collect()` | 25.696054 | 2.318495 | — | — |
| Arrow export | 0.227878 | 0.214507 | — | — |
| Execution through Arrow | 25.923932 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 25.969475 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 26.175658 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 66.43% | 0.004599 | 17.017077 | 0.020599 | 0.001977 | 17.044252 |
| Joins | 24 | 13.71% | 0.003676 | 3.511403 | 0.014925 | 0.001610 | 3.531614 |
| Grouping | 24 | 8.31% | 0.008088 | 2.128669 | 0.014181 | 0.045905 | 2.196843 |
| Top-K | 9 | 4.39% | 0.001309 | 1.125699 | 0.006629 | 0.000772 | 1.134409 |
| Wide scans | 4 | 2.43% | 0.005281 | 0.622278 | 0.004553 | 0.046451 | 0.678564 |
| Distinct | 5 | 2.19% | 0.000678 | 0.561884 | 0.002673 | 0.000351 | 0.565586 |
| Sets | 2 | 1.40% | 0.000282 | 0.358282 | 0.001159 | 0.000143 | 0.359866 |
| Filters | 10 | 0.53% | 0.001514 | 0.135326 | 0.005558 | 0.000682 | 0.143080 |
| Lookups | 9 | 0.44% | 0.019948 | 0.112307 | 0.010193 | 0.129920 | 0.272368 |
| Windows | 1 | 0.16% | 0.000167 | 0.042070 | 0.000588 | 0.000067 | 0.042893 |
| **All common answers** | 109 | 100.00% | 0.045543 | 25.614995 | 0.081059 | 0.227878 | 25.969475 |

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
| TPC-H (21) | 17.044252 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.919935 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 1.005288 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 17.044252 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.531614 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.196843 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.134409 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.678564 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.565586 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.359866 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.272368 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.143080 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042893 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 17.044252 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 3.001717 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.476937 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.546221 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 1.005288 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.452256 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.442804 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 29.631835 | 28.382157 | -1.249678 |
| Including session setup | 29.837757 | 28.588340 | -1.249417 |

**Retain** on the SQL-through-Arrow total.
