## ShardLoom by input on the same build

Direct Vortex uses persisted native files. Preparation is separate.
Only the full Parquet workflow determines whether to retain a change.

| Clock in seconds, 111 calls | Parquet | Direct Vortex |
| --- | ---: | ---: |
| Imports | 0.014843 | 0.014519 |
| Context creation | 0.158337 | 0.155173 |
| Registration | 0.000937 | 0.000901 |
| Session setup | 0.174117 | 0.170592 |
| SQL declaration | 0.043825 | 0.045094 |
| Engine execution | 19.259848 | 44.230165 |
| Other work inside `collect()` | 0.078831 | 0.195822 |
| Public `collect()` | 19.338679 | 44.425987 |
| Arrow export | 0.273377 | 0.268806 |
| Execution through Arrow | 19.612057 | 44.694793 |
| **SQL through Arrow** | 19.655882 | 44.739887 |
| **With session setup** | 19.829999 | 44.910479 |

| Family | Cases | Parquet engine, s | Vortex engine, s | Parquet SQL through Arrow, s | Vortex SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097976 | 0.545296 | 0.248390 | 0.710552 |
| Filters | 10 | 0.133077 | 0.243671 | 0.140509 | 0.258361 |
| Grouping | 25 | 2.108404 | 7.173507 | 2.176811 | 7.257253 |
| Distinct | 5 | 0.607330 | 0.179479 | 0.610956 | 0.186724 |
| Top-K | 9 | 1.180342 | 1.443405 | 1.188566 | 1.466851 |
| Joins | 24 | 3.474231 | 6.106811 | 3.493554 | 6.143780 |
| Sets | 2 | 0.352757 | 0.156951 | 0.354241 | 0.159744 |
| Windows | 1 | 0.041612 | 0.092740 | 0.042377 | 0.094167 |
| Wide scans | 4 | 0.616972 | 0.001059 | 0.672259 | 0.065116 |
| TPC-H | 22 | 10.647146 | 28.287246 | 10.728219 | 28.397339 |

## Matched answers across both ShardLoom inputs and the saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom direct Vortex | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014843 | 0.014519 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158337 | 0.155173 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000937 | 0.000901 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174117 | 0.170592 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038767 | 0.040317 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.422889 | 43.274100 | — | — | — |
| Other work inside `collect()` | 0.076655 | 0.191469 | — | — | — |
| Public `collect()` | 18.499544 | 43.465569 | 2.318495 | — | — |
| Arrow export | 0.224194 | 0.221182 | 0.214507 | — | — |
| Execution through Arrow | 18.723738 | 43.686751 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 18.762505 | 43.727068 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 18.936622 | 43.897660 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014843 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158337 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000937 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174117 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038767 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.422889 | — | — | — |
| Other work inside `collect()` | 0.076655 | — | — | — |
| Public `collect()` | 18.499544 | 2.318495 | — | — |
| Arrow export | 0.224194 | 0.214507 | — | — |
| Execution through Arrow | 18.723738 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 18.762505 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 18.936622 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 53.43% | 0.004248 | 9.843347 | 0.019406 | 0.001757 | 9.868758 |
| Joins | 24 | 18.86% | 0.003400 | 3.474231 | 0.014421 | 0.001503 | 3.493554 |
| Grouping | 24 | 11.26% | 0.007786 | 2.075245 | 0.013639 | 0.046225 | 2.142895 |
| Top-K | 9 | 6.41% | 0.001208 | 1.180342 | 0.006270 | 0.000746 | 1.188566 |
| Wide scans | 4 | 3.35% | 0.005109 | 0.616972 | 0.004496 | 0.045683 | 0.672259 |
| Distinct | 5 | 3.30% | 0.000639 | 0.607330 | 0.002648 | 0.000339 | 0.610956 |
| Sets | 2 | 1.91% | 0.000269 | 0.352757 | 0.001091 | 0.000124 | 0.354241 |
| Filters | 10 | 0.72% | 0.001481 | 0.133077 | 0.005343 | 0.000609 | 0.140509 |
| Lookups | 9 | 0.53% | 0.014471 | 0.097976 | 0.008787 | 0.127156 | 0.248390 |
| Windows | 1 | 0.23% | 0.000157 | 0.041612 | 0.000556 | 0.000053 | 0.042377 |
| **All common answers** | 109 | 100.00% | 0.038767 | 18.422889 | 0.076655 | 0.224194 | 18.762505 |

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
| TPC-H (21) | 9.868758 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.920859 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.972888 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 9.868758 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.493554 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.142895 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.188566 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.672259 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.610956 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.354241 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.248390 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.140509 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042377 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 9.868758 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 2.986063 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.458985 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.591588 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.972888 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.446784 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.437441 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 19.392202 | 19.655882 | 0.263680 |
| Including session setup | 19.566599 | 19.829999 | 0.263399 |

**Drop** on the SQL-through-Arrow total.
