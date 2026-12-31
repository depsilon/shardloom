## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014690 | 0.014563 | 0.014879 | 0.014724 |
| Context creation | 0.156849 | 0.156931 | 0.156218 | 0.156525 |
| Registration | 0.000896 | 0.000894 | 0.000893 | 0.000897 |
| Session setup | 0.172435 | 0.172387 | 0.171989 | 0.172146 |
| SQL declaration | 0.042950 | 0.044898 | 0.043091 | 0.043052 |
| Engine execution | 4.008104 | 6.922997 | 5.465513 | 3.479303 |
| Other work inside `collect()` | 0.084362 | 0.204813 | 0.074659 | 0.069102 |
| Public `collect()` | 4.092466 | 7.127810 | 5.540173 | 3.548405 |
| Arrow export | 0.271570 | 0.274200 | 0.269067 | 0.275538 |
| Execution through Arrow | 4.364037 | 7.402010 | 5.809240 | 3.823943 |
| **SQL through Arrow** | 4.406987 | 7.446908 | 5.852330 | 3.866994 |
| **With session setup** | 4.579422 | 7.619295 | 6.024319 | 4.039140 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078235 | 0.485766 | 0.322522 | 0.204872 |
| Filters | 10 | 0.129478 | 0.266451 | 0.160699 | 0.082717 |
| Grouping | 25 | 0.725266 | 1.165152 | 1.033591 | 0.687777 |
| Distinct | 5 | 0.058978 | 0.088296 | 0.060493 | 0.039003 |
| Top-K | 9 | 0.315829 | 0.575756 | 0.804363 | 0.305644 |
| Joins | 24 | 0.817729 | 1.537529 | 1.023442 | 0.758197 |
| Sets | 2 | 0.050047 | 0.057608 | 0.049014 | 0.029584 |
| Windows | 1 | 0.011940 | 0.043993 | 0.013603 | 0.014461 |
| Wide scans | 4 | 0.296659 | 0.000691 | 0.000408 | 0.133334 |
| TPC-H | 22 | 1.523943 | 2.701756 | 1.997378 | 1.223714 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234429 | 0.659179 | 0.475055 | 0.358703 |
| Filters | 10 | 0.137163 | 0.281259 | 0.167541 | 0.089386 |
| Grouping | 25 | 0.794288 | 1.255446 | 1.103305 | 0.757080 |
| Distinct | 5 | 0.062437 | 0.095453 | 0.063518 | 0.041931 |
| Top-K | 9 | 0.323860 | 0.600584 | 0.811119 | 0.311632 |
| Joins | 24 | 0.836856 | 1.573297 | 1.040811 | 0.774786 |
| Sets | 2 | 0.051548 | 0.060617 | 0.050376 | 0.031464 |
| Windows | 1 | 0.012677 | 0.045488 | 0.014285 | 0.015106 |
| Wide scans | 4 | 0.350177 | 0.066710 | 0.051658 | 0.184873 |
| TPC-H | 22 | 1.603551 | 2.808873 | 2.074663 | 1.302033 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014690 | 0.014563 | 0.014879 | 0.014724 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156849 | 0.156931 | 0.156218 | 0.156525 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000896 | 0.000894 | 0.000893 | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172435 | 0.172387 | 0.171989 | 0.172146 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038121 | 0.040118 | 0.038264 | 0.038262 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.803705 | 6.621046 | 5.191290 | 3.286510 | — | — | — |
| Other work inside `collect()` | 0.081268 | 0.199427 | 0.071767 | 0.066296 | — | — | — |
| Public `collect()` | 3.884972 | 6.820473 | 5.263056 | 3.352806 | 2.318495 | — | — |
| Arrow export | 0.224304 | 0.228937 | 0.222913 | 0.226399 | 0.214507 | — | — |
| Execution through Arrow | 4.109276 | 7.049410 | 5.485969 | 3.579205 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.147397 | 7.089528 | 5.524233 | 3.617467 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.319832 | 7.261915 | 5.696222 | 3.789613 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014690 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156849 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172435 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038121 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.803705 | — | — | — |
| Other work inside `collect()` | 0.081268 | — | — | — |
| Public `collect()` | 3.884972 | 2.318495 | — | — |
| Arrow export | 0.224304 | 0.214507 | — | — |
| Execution through Arrow | 4.109276 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.147397 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.319832 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.857316 | 0.332927 | 0.524389 | 28.3% |
| Direct joins, outer joins and fanout | 22 | 0.728440 | 0.429731 | 0.298709 | 16.1% |
| Repeated inputs and subqueries | 9 | 0.457669 | 0.192092 | 0.265577 | 14.3% |
| Grouping and DISTINCT | 30 | 0.869481 | 0.638792 | 0.230689 | 12.4% |
| Lookups and filters | 19 | 0.371592 | 0.158682 | 0.212910 | 11.5% |
| Wide scans | 4 | 0.350177 | 0.204993 | 0.145184 | 7.8% |
| Decimal and conditional reductions | 2 | 0.124637 | 0.032820 | 0.091818 | 5.0% |
| Top-K | 9 | 0.323860 | 0.263112 | 0.060749 | 3.3% |
| Sets | 2 | 0.051548 | 0.036130 | 0.015417 | 0.8% |
| Windows | 1 | 0.012677 | 0.004359 | 0.008318 | 0.4% |
| **All common answers** | 109 | 4.147397 | 2.293637 | 1.853760 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.58% | 0.003952 | 1.353513 | 0.019366 | 0.001835 | 1.378665 |
| Joins | 24 | 21.50% | 0.003318 | 0.817729 | 0.014295 | 0.001514 | 0.836856 |
| Grouping | 24 | 18.17% | 0.007631 | 0.691297 | 0.014577 | 0.046081 | 0.759585 |
| Top-K | 9 | 8.30% | 0.001122 | 0.315829 | 0.006186 | 0.000723 | 0.323860 |
| Wide scans | 4 | 7.80% | 0.005048 | 0.296659 | 0.005476 | 0.042994 | 0.350177 |
| Filters | 10 | 3.40% | 0.001518 | 0.129478 | 0.005552 | 0.000614 | 0.137163 |
| Lookups | 9 | 2.06% | 0.014515 | 0.078235 | 0.011619 | 0.130061 | 0.234429 |
| Distinct | 5 | 1.55% | 0.000615 | 0.058978 | 0.002537 | 0.000308 | 0.062437 |
| Sets | 2 | 1.32% | 0.000262 | 0.050047 | 0.001123 | 0.000116 | 0.051548 |
| Windows | 1 | 0.31% | 0.000141 | 0.011940 | 0.000537 | 0.000059 | 0.012677 |
| **All common answers** | 109 | 100.00% | 0.038121 | 3.803705 | 0.081268 | 0.224304 | 4.147397 |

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
| Standard (80) | 2.447289 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.378665 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.321443 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.378665 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.836856 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.759585 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.350177 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.323860 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234429 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137163 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062437 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051548 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012677 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.378665 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.848306 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.608948 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.516649 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.321443 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262235 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.211152 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.428131 | 4.406987 | -0.021145 |
| Including session setup | 4.600139 | 4.579422 | -0.020717 |

**Retain** on the SQL-through-Arrow total.
