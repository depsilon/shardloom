## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017434 | 0.017660 | 0.017611 | 0.017609 |
| Context creation | 0.185540 | 0.185806 | 0.186049 | 0.186715 |
| Registration | 0.000897 | 0.000899 | 0.000905 | 0.000908 |
| Session setup | 0.203870 | 0.204366 | 0.204566 | 0.205232 |
| SQL declaration | 0.047452 | 0.048623 | 0.047432 | 0.046762 |
| Engine execution | 4.044075 | 7.276182 | 5.526531 | 3.951939 |
| Other work inside `collect()` | 0.128125 | 0.257798 | 0.119070 | 0.105759 |
| Public `collect()` | 4.172200 | 7.533981 | 5.645601 | 4.057698 |
| Arrow export | 0.336991 | 0.344946 | 0.347239 | 0.348691 |
| Execution through Arrow | 4.509191 | 7.878927 | 5.992840 | 4.406389 |
| **SQL through Arrow** | 4.556643 | 7.927550 | 6.040271 | 4.453151 |
| **With session setup** | 4.760514 | 8.131916 | 6.244838 | 4.658383 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.092309 | 0.548921 | 0.344642 | 0.341934 |
| Filters | 10 | 0.133254 | 0.297829 | 0.160638 | 0.081956 |
| Grouping | 25 | 0.758140 | 1.248358 | 1.042445 | 0.749301 |
| Distinct | 5 | 0.058679 | 0.087672 | 0.060893 | 0.038450 |
| Top-K | 9 | 0.326767 | 0.612672 | 0.851386 | 0.312870 |
| Joins | 24 | 0.802900 | 1.573223 | 0.948610 | 0.757687 |
| Sets | 2 | 0.050382 | 0.058011 | 0.048287 | 0.028711 |
| Windows | 1 | 0.012082 | 0.043312 | 0.013635 | 0.014351 |
| Wide scans | 4 | 0.248886 | 0.000729 | 0.000430 | 0.293468 |
| TPC-H | 22 | 1.560674 | 2.805454 | 2.055565 | 1.333212 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.277951 | 0.762976 | 0.540448 | 0.538169 |
| Filters | 10 | 0.141478 | 0.313562 | 0.168059 | 0.088674 |
| Grouping | 25 | 0.841932 | 1.350115 | 1.122856 | 0.830603 |
| Distinct | 5 | 0.062359 | 0.095044 | 0.064052 | 0.041486 |
| Top-K | 9 | 0.335101 | 0.638011 | 0.858251 | 0.319001 |
| Joins | 24 | 0.857380 | 1.647392 | 0.997971 | 0.803809 |
| Sets | 2 | 0.051964 | 0.061067 | 0.049787 | 0.030561 |
| Windows | 1 | 0.012841 | 0.044838 | 0.014293 | 0.015019 |
| Wide scans | 4 | 0.315966 | 0.081058 | 0.066229 | 0.358563 |
| TPC-H | 22 | 1.659671 | 2.933486 | 2.158326 | 1.427266 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.017434 | 0.017660 | 0.017611 | 0.017609 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.185540 | 0.185806 | 0.186049 | 0.186715 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000897 | 0.000899 | 0.000905 | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.203870 | 0.204366 | 0.204566 | 0.205232 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.042066 | 0.043202 | 0.041993 | 0.041356 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.834233 | 6.933061 | 5.245241 | 3.728360 | — | — | — |
| Other work inside `collect()` | 0.124611 | 0.251620 | 0.115705 | 0.102575 | — | — | — |
| Public `collect()` | 3.958844 | 7.184681 | 5.360946 | 3.830936 | 2.318495 | — | — |
| Arrow export | 0.276507 | 0.287679 | 0.285961 | 0.289460 | 0.214507 | — | — |
| Execution through Arrow | 4.235351 | 7.472360 | 5.646906 | 4.120396 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.277418 | 7.515562 | 5.688899 | 4.161752 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.481288 | 7.719928 | 5.893466 | 4.366984 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017434 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.185540 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.203870 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.042066 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.834233 | — | — | — |
| Other work inside `collect()` | 0.124611 | — | — | — |
| Public `collect()` | 3.958844 | 2.318495 | — | — |
| Arrow export | 0.276507 | 0.214507 | — | — |
| Execution through Arrow | 4.235351 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.277418 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.481288 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.835066 | 0.332927 | 0.502139 | 25.3% |
| Direct joins, outer joins and fanout | 22 | 0.786036 | 0.429731 | 0.356305 | 18.0% |
| Repeated inputs and subqueries | 9 | 0.475578 | 0.192092 | 0.283486 | 14.3% |
| Grouping and DISTINCT | 30 | 0.919892 | 0.638792 | 0.281100 | 14.2% |
| Lookups and filters | 19 | 0.419429 | 0.158682 | 0.260747 | 13.1% |
| Wide scans | 4 | 0.315966 | 0.204993 | 0.110973 | 5.6% |
| Decimal and conditional reductions | 2 | 0.125544 | 0.032820 | 0.092725 | 4.7% |
| Top-K | 9 | 0.335101 | 0.263112 | 0.071990 | 3.6% |
| Sets | 2 | 0.051964 | 0.036130 | 0.015833 | 0.8% |
| Windows | 1 | 0.012841 | 0.004359 | 0.008482 | 0.4% |
| **All common answers** | 109 | 4.277418 | 2.293637 | 1.983781 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.12% | 0.003966 | 1.384944 | 0.024584 | 0.001812 | 1.415306 |
| Joins | 24 | 20.94% | 0.003495 | 0.802900 | 0.049390 | 0.001595 | 0.857380 |
| Grouping | 24 | 18.88% | 0.008486 | 0.724029 | 0.015358 | 0.059198 | 0.807071 |
| Top-K | 9 | 8.52% | 0.001157 | 0.326767 | 0.006404 | 0.000773 | 0.335101 |
| Wide scans | 4 | 6.49% | 0.005694 | 0.248886 | 0.006111 | 0.055275 | 0.315966 |
| Filters | 10 | 3.48% | 0.001758 | 0.133254 | 0.005800 | 0.000666 | 0.141478 |
| Lookups | 9 | 2.41% | 0.016405 | 0.092309 | 0.012532 | 0.156706 | 0.277951 |
| Distinct | 5 | 1.53% | 0.000670 | 0.058679 | 0.002708 | 0.000303 | 0.062359 |
| Sets | 2 | 1.31% | 0.000285 | 0.050382 | 0.001172 | 0.000124 | 0.051964 |
| Windows | 1 | 0.32% | 0.000151 | 0.012082 | 0.000553 | 0.000055 | 0.012841 |
| **All common answers** | 109 | 100.00% | 0.042066 | 3.834233 | 0.124611 | 0.276507 | 4.277418 |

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
| Standard (80) | 2.502231 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.415306 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.359881 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.415306 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.857380 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.807071 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 0.335101 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.315966 | 0.245560 | 0.386887 | 0.254965 |
| Lookups (9) | 0.277951 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.141478 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062359 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051964 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012841 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.415306 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.910623 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.604507 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.492669 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.359881 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.273381 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.221051 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.556643 | 0.214981 |
| Including session setup | 4.511398 | 4.760514 | 0.249115 |

**Drop** on the SQL-through-Arrow total.
