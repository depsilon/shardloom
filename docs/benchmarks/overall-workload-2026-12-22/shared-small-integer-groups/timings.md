## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014445 | 0.014484 | 0.014420 | 0.014385 |
| Context creation | 0.156164 | 0.155848 | 0.156461 | 0.156904 |
| Registration | 0.000895 | 0.000891 | 0.000892 | 0.000902 |
| Session setup | 0.171504 | 0.171223 | 0.171773 | 0.172191 |
| SQL declaration | 0.043737 | 0.045518 | 0.043794 | 0.043822 |
| Engine execution | 3.939186 | 6.859308 | 5.306088 | 3.378356 |
| Other work inside `collect()` | 0.084604 | 0.207041 | 0.075523 | 0.069156 |
| Public `collect()` | 4.023790 | 7.066349 | 5.381611 | 3.447512 |
| Arrow export | 0.276572 | 0.279167 | 0.273239 | 0.282111 |
| Execution through Arrow | 4.300363 | 7.345517 | 5.654849 | 3.729623 |
| **SQL through Arrow** | 4.344100 | 7.391035 | 5.698644 | 3.773446 |
| **With session setup** | 4.515604 | 7.562258 | 5.870417 | 3.945636 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079359 | 0.479571 | 0.321648 | 0.214787 |
| Filters | 10 | 0.130805 | 0.263557 | 0.159528 | 0.081828 |
| Grouping | 25 | 0.674780 | 1.155925 | 0.933452 | 0.607657 |
| Distinct | 5 | 0.059879 | 0.088140 | 0.061290 | 0.039288 |
| Top-K | 9 | 0.318895 | 0.573458 | 0.810110 | 0.307324 |
| Joins | 24 | 0.789309 | 1.510720 | 0.950134 | 0.720106 |
| Sets | 2 | 0.050658 | 0.056188 | 0.048362 | 0.028734 |
| Windows | 1 | 0.011906 | 0.043881 | 0.013767 | 0.014445 |
| Wide scans | 4 | 0.302072 | 0.000709 | 0.000428 | 0.139293 |
| TPC-H | 22 | 1.521522 | 2.687158 | 2.007369 | 1.224895 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.240381 | 0.656234 | 0.478599 | 0.378338 |
| Filters | 10 | 0.138435 | 0.278782 | 0.166453 | 0.088550 |
| Grouping | 25 | 0.744973 | 1.245349 | 1.001273 | 0.675045 |
| Distinct | 5 | 0.063452 | 0.095488 | 0.064300 | 0.042189 |
| Top-K | 9 | 0.326967 | 0.598586 | 0.817030 | 0.313372 |
| Joins | 24 | 0.808607 | 1.546717 | 0.967713 | 0.736642 |
| Sets | 2 | 0.052163 | 0.059303 | 0.049801 | 0.030600 |
| Windows | 1 | 0.012649 | 0.045363 | 0.014459 | 0.015085 |
| Wide scans | 4 | 0.355479 | 0.069245 | 0.052387 | 0.191929 |
| TPC-H | 22 | 1.600995 | 2.795966 | 2.086630 | 1.301695 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014445 | 0.014484 | 0.014420 | 0.014385 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156164 | 0.155848 | 0.156461 | 0.156904 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000895 | 0.000891 | 0.000892 | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171504 | 0.171223 | 0.171773 | 0.172191 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038773 | 0.040546 | 0.038932 | 0.038886 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.732058 | 6.556745 | 5.034570 | 3.187480 | — | — | — |
| Other work inside `collect()` | 0.081535 | 0.201568 | 0.072617 | 0.066386 | — | — | — |
| Public `collect()` | 3.813593 | 6.758313 | 5.107186 | 3.253865 | 2.318495 | — | — |
| Arrow export | 0.229485 | 0.232824 | 0.225409 | 0.234553 | 0.214507 | — | — |
| Execution through Arrow | 4.043078 | 6.991138 | 5.332595 | 3.488418 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.081851 | 7.031684 | 5.371527 | 3.527305 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.253356 | 7.202907 | 5.543301 | 3.699495 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014445 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156164 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171504 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038773 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.732058 | — | — | — |
| Other work inside `collect()` | 0.081535 | — | — | — |
| Public `collect()` | 3.813593 | 2.318495 | — | — |
| Arrow export | 0.229485 | 0.214507 | — | — |
| Execution through Arrow | 4.043078 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.081851 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.253356 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.817704 | 0.332927 | 0.484778 | 27.1% |
| Direct joins, outer joins and fanout | 22 | 0.737069 | 0.429731 | 0.307338 | 17.2% |
| Repeated inputs and subqueries | 9 | 0.455558 | 0.192092 | 0.263466 | 14.7% |
| Lookups and filters | 19 | 0.378815 | 0.158682 | 0.220133 | 12.3% |
| Grouping and DISTINCT | 30 | 0.820845 | 0.638792 | 0.182053 | 10.2% |
| Wide scans | 4 | 0.355479 | 0.204993 | 0.150486 | 8.4% |
| Decimal and conditional reductions | 2 | 0.124601 | 0.032820 | 0.091782 | 5.1% |
| Top-K | 9 | 0.326967 | 0.263112 | 0.063856 | 3.6% |
| Sets | 2 | 0.052163 | 0.036130 | 0.016032 | 0.9% |
| Windows | 1 | 0.012649 | 0.004359 | 0.008290 | 0.5% |
| **All common answers** | 109 | 4.081851 | 2.293637 | 1.788214 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.15% | 0.003922 | 1.349102 | 0.019384 | 0.001788 | 1.374196 |
| Joins | 24 | 21.15% | 0.003360 | 0.789309 | 0.014398 | 0.001540 | 0.808607 |
| Grouping | 24 | 17.15% | 0.007844 | 0.640073 | 0.014653 | 0.046953 | 0.709523 |
| Top-K | 9 | 8.54% | 0.001134 | 0.318895 | 0.006218 | 0.000720 | 0.326967 |
| Wide scans | 4 | 8.09% | 0.005125 | 0.302072 | 0.005411 | 0.042870 | 0.355479 |
| Filters | 10 | 3.50% | 0.001489 | 0.130805 | 0.005541 | 0.000599 | 0.138435 |
| Lookups | 9 | 2.13% | 0.014854 | 0.079359 | 0.011633 | 0.134534 | 0.240381 |
| Distinct | 5 | 1.60% | 0.000628 | 0.059879 | 0.002632 | 0.000313 | 0.063452 |
| Sets | 2 | 1.36% | 0.000269 | 0.050658 | 0.001121 | 0.000114 | 0.052163 |
| Windows | 1 | 0.32% | 0.000149 | 0.011906 | 0.000542 | 0.000053 | 0.012649 |
| **All common answers** | 109 | 100.00% | 0.038773 | 3.732058 | 0.081535 | 0.229485 | 4.081851 |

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
| Standard (80) | 2.384480 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.374196 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.323175 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.374196 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.808607 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.709523 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.355479 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.326967 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.240381 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138435 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063452 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052163 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012649 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.374196 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.825506 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.579215 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.523878 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.323175 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.255540 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.200341 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.344100 | 0.002437 |
| Including session setup | 4.511398 | 4.515604 | 0.004206 |

**Drop** on the SQL-through-Arrow total.
