## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014690 | 0.014566 | 0.014470 | 0.014579 |
| Context creation | 0.158198 | 0.156994 | 0.155847 | 0.158385 |
| Registration | 0.000900 | 0.000893 | 0.000889 | 0.000897 |
| Session setup | 0.173788 | 0.172453 | 0.171207 | 0.173861 |
| SQL declaration | 0.043285 | 0.044484 | 0.042998 | 0.043373 |
| Engine execution | 6.002024 | 10.536595 | 8.822675 | 5.700169 |
| Other work inside `collect()` | 0.078315 | 0.192164 | 0.068902 | 0.063807 |
| Public `collect()` | 6.080339 | 10.728759 | 8.891577 | 5.763976 |
| Arrow export | 0.286576 | 0.275481 | 0.279406 | 0.289713 |
| Execution through Arrow | 6.366915 | 11.004239 | 9.170983 | 6.053689 |
| **SQL through Arrow** | 6.410201 | 11.048724 | 9.213981 | 6.097062 |
| **With session setup** | 6.583989 | 11.221177 | 9.385188 | 6.270923 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078743 | 0.442863 | 0.319955 | 0.204265 |
| Filters | 10 | 0.140676 | 0.242976 | 0.186618 | 0.086353 |
| Grouping | 25 | 0.929018 | 1.674105 | 1.485196 | 0.946808 |
| Distinct | 5 | 0.168870 | 0.180896 | 0.204087 | 0.154837 |
| Top-K | 9 | 0.350600 | 1.094676 | 1.078817 | 0.558730 |
| Joins | 24 | 1.354190 | 3.248373 | 1.860131 | 1.277969 |
| Sets | 2 | 0.050516 | 0.072590 | 0.052225 | 0.030396 |
| Windows | 1 | 0.011925 | 0.068354 | 0.013675 | 0.014153 |
| Wide scans | 4 | 0.601089 | 0.000737 | 0.787533 | 0.431573 |
| TPC-H | 22 | 2.316397 | 3.511025 | 2.834438 | 1.995086 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.241578 | 0.611789 | 0.471016 | 0.365346 |
| Filters | 10 | 0.148233 | 0.257785 | 0.193268 | 0.092987 |
| Grouping | 25 | 0.996496 | 1.757937 | 1.553047 | 1.013922 |
| Distinct | 5 | 0.172319 | 0.188011 | 0.207217 | 0.157856 |
| Top-K | 9 | 0.358692 | 1.117982 | 1.085590 | 0.564755 |
| Joins | 24 | 1.373179 | 3.283979 | 1.877327 | 1.294602 |
| Sets | 2 | 0.052005 | 0.075378 | 0.053554 | 0.032229 |
| Windows | 1 | 0.012669 | 0.069725 | 0.014323 | 0.014821 |
| Wide scans | 4 | 0.657462 | 0.065014 | 0.842244 | 0.485781 |
| TPC-H | 22 | 2.397568 | 3.621123 | 2.916395 | 2.074763 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014690 | 0.014566 | 0.014470 | 0.014579 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158198 | 0.156994 | 0.155847 | 0.158385 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000900 | 0.000893 | 0.000889 | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173788 | 0.172453 | 0.171207 | 0.173861 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038348 | 0.039664 | 0.038180 | 0.038453 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.596980 | 10.001389 | 8.327346 | 5.296318 | — | — | — |
| Other work inside `collect()` | 0.076115 | 0.187827 | 0.066910 | 0.061908 | — | — | — |
| Public `collect()` | 5.673095 | 10.189215 | 8.394256 | 5.358226 | 2.318495 | — | — |
| Arrow export | 0.236555 | 0.225076 | 0.227757 | 0.238423 | 0.214507 | — | — |
| Execution through Arrow | 5.909650 | 10.414291 | 8.622013 | 5.596649 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.947999 | 10.453955 | 8.660192 | 5.635102 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.121787 | 10.626409 | 8.831399 | 5.808963 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014690 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158198 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173788 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038348 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.596980 | — | — | — |
| Other work inside `collect()` | 0.076115 | — | — | — |
| Public `collect()` | 5.673095 | 2.318495 | — | — |
| Arrow export | 0.236555 | 0.214507 | — | — |
| Execution through Arrow | 5.909650 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.947999 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.121787 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.401061 | 0.332927 | 1.068135 | 29.2% |
| Direct joins, outer joins and fanout | 22 | 1.028736 | 0.429731 | 0.599005 | 16.4% |
| Grouping and DISTINCT | 30 | 1.210502 | 0.638792 | 0.571710 | 15.6% |
| Wide scans | 4 | 0.657462 | 0.204993 | 0.452469 | 12.4% |
| Repeated inputs and subqueries | 9 | 0.627244 | 0.192092 | 0.435152 | 11.9% |
| Lookups and filters | 19 | 0.389811 | 0.158682 | 0.231129 | 6.3% |
| Decimal and conditional reductions | 2 | 0.209815 | 0.032820 | 0.176996 | 4.8% |
| Top-K | 9 | 0.358692 | 0.263112 | 0.095581 | 2.6% |
| Sets | 2 | 0.052005 | 0.036130 | 0.015875 | 0.4% |
| Windows | 1 | 0.012669 | 0.004359 | 0.008310 | 0.2% |
| **All common answers** | 109 | 5.947999 | 2.293637 | 3.654361 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 34.75% | 0.003993 | 1.945149 | 0.018986 | 0.001756 | 1.969884 |
| Joins | 24 | 24.20% | 0.003340 | 1.354190 | 0.014152 | 0.001497 | 1.373179 |
| Grouping | 24 | 15.99% | 0.007634 | 0.895222 | 0.013661 | 0.045461 | 0.961978 |
| Wide scans | 4 | 10.74% | 0.005037 | 0.601089 | 0.004569 | 0.046767 | 0.657462 |
| Top-K | 9 | 6.26% | 0.001130 | 0.350600 | 0.006204 | 0.000758 | 0.358692 |
| Distinct | 5 | 3.02% | 0.000620 | 0.168870 | 0.002538 | 0.000291 | 0.172319 |
| Filters | 10 | 2.51% | 0.001492 | 0.140676 | 0.005437 | 0.000628 | 0.148233 |
| Lookups | 9 | 1.41% | 0.014696 | 0.078743 | 0.008915 | 0.139224 | 0.241578 |
| Sets | 2 | 0.90% | 0.000258 | 0.050516 | 0.001115 | 0.000116 | 0.052005 |
| Windows | 1 | 0.21% | 0.000148 | 0.011925 | 0.000539 | 0.000057 | 0.012669 |
| **All common answers** | 109 | 100.00% | 0.038348 | 5.596980 | 0.076115 | 0.236555 | 5.947999 |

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
| Standard (80) | 3.583293 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.969884 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.394822 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.969884 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.373179 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.961978 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.657462 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.358692 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.241578 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172319 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.148233 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.052005 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012669 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.969884 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.119482 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.080439 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.835330 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.394822 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.303489 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.244553 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.389868 | 6.410201 | 0.020333 |
| Including session setup | 6.562767 | 6.583989 | 0.021222 |

**Drop** on the SQL-through-Arrow total.
