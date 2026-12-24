## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.018694 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.195896 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.001034 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.215624 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.045813 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 22.503861 | — | — | — |
| Other work inside `collect()` | 0.092064 | — | — | — |
| Public `collect()` | 22.595926 | 2.318495 | — | — |
| Arrow export | 0.277220 | 0.214507 | — | — |
| Execution through Arrow | 22.873146 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 22.918959 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 23.134583 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 48.82% | 0.004967 | 10.986042 | 0.021362 | 0.002065 | 11.014436 |
| Joins | 24 | 19.46% | 0.004660 | 4.380286 | 0.019303 | 0.002077 | 4.406326 |
| Grouping | 24 | 15.13% | 0.008717 | 3.405167 | 0.017046 | 0.051647 | 3.482577 |
| Top-K | 9 | 5.76% | 0.001467 | 1.296503 | 0.007458 | 0.000876 | 1.306304 |
| Distinct | 5 | 4.13% | 0.000896 | 0.928337 | 0.003598 | 0.000457 | 0.933287 |
| Wide scans | 4 | 2.92% | 0.005612 | 0.657003 | 0.004837 | 0.046761 | 0.714213 |
| Sets | 2 | 2.40% | 0.000332 | 0.539898 | 0.001317 | 0.000190 | 0.541736 |
| Filters | 10 | 0.70% | 0.002014 | 0.157886 | 0.006549 | 0.000777 | 0.167226 |
| Lookups | 9 | 0.49% | 0.016975 | 0.110923 | 0.009924 | 0.172298 | 0.310120 |
| Windows | 1 | 0.19% | 0.000174 | 0.041816 | 0.000671 | 0.000073 | 0.042734 |
| **All common answers** | 109 | 100.00% | 0.045813 | 22.503861 | 0.092064 | 0.277220 | 22.918959 |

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
| TPC-H (21) | 11.014436 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 10.809152 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 1.095371 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 11.014436 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 4.406326 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 3.482577 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.306304 | 0.259313 | 0.410632 | 0.390498 |
| Distinct (5) | 0.933287 | 0.062900 | 0.094539 | 0.057761 |
| Wide scans (4) | 0.714213 | 0.245560 | 0.386887 | 0.254965 |
| Sets (2) | 0.541736 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.310120 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.167226 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042734 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 11.014436 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 4.196611 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 3.804707 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 1.646188 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 1.095371 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.698770 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.462876 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 19.501098 | 23.780428 | 4.279330 |
| Including session setup | 19.678484 | 23.996052 | 4.317568 |

**Drop** on the SQL-through-Arrow total.
