## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014807 | 0.014556 | 0.014658 | 0.014780 |
| Context creation | 0.158126 | 0.156233 | 0.157237 | 0.158527 |
| Registration | 0.000912 | 0.000888 | 0.000899 | 0.000910 |
| Session setup | 0.173845 | 0.171678 | 0.172794 | 0.174218 |
| SQL declaration | 0.042392 | 0.044060 | 0.042428 | 0.042543 |
| Engine execution | 6.024786 | 10.842328 | 8.906733 | 5.804654 |
| Other work inside `collect()` | 0.078047 | 0.194567 | 0.068279 | 0.063119 |
| Public `collect()` | 6.102832 | 11.036895 | 8.975012 | 5.867773 |
| Arrow export | 0.284125 | 0.273836 | 0.275237 | 0.279012 |
| Execution through Arrow | 6.386957 | 11.310731 | 9.250250 | 6.146784 |
| **SQL through Arrow** | 6.429349 | 11.354791 | 9.292678 | 6.189327 |
| **With session setup** | 6.603194 | 11.526468 | 9.465472 | 6.363545 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076866 | 0.453235 | 0.320692 | 0.219480 |
| Filters | 10 | 0.134329 | 0.243261 | 0.182508 | 0.087910 |
| Grouping | 25 | 0.916704 | 1.696964 | 1.472164 | 0.933736 |
| Distinct | 5 | 0.167371 | 0.183119 | 0.204251 | 0.156035 |
| Top-K | 9 | 0.348538 | 1.219550 | 1.128842 | 0.632974 |
| Joins | 24 | 1.314841 | 3.314068 | 1.823169 | 1.243146 |
| Sets | 2 | 0.050310 | 0.077773 | 0.051067 | 0.029712 |
| Windows | 1 | 0.038628 | 0.095662 | 0.039925 | 0.042109 |
| Wide scans | 4 | 0.600235 | 0.000710 | 0.765605 | 0.452728 |
| TPC-H | 22 | 2.376964 | 3.557985 | 2.918509 | 2.006822 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233053 | 0.623021 | 0.473319 | 0.373310 |
| Filters | 10 | 0.141859 | 0.258164 | 0.189173 | 0.094407 |
| Grouping | 25 | 0.986619 | 1.779862 | 1.536222 | 0.998039 |
| Distinct | 5 | 0.170912 | 0.190354 | 0.207398 | 0.159103 |
| Top-K | 9 | 0.356509 | 1.243512 | 1.135578 | 0.638994 |
| Joins | 24 | 1.333857 | 3.350099 | 1.840243 | 1.259733 |
| Sets | 2 | 0.051834 | 0.080634 | 0.052438 | 0.031638 |
| Windows | 1 | 0.039335 | 0.097072 | 0.040603 | 0.042771 |
| Wide scans | 4 | 0.658710 | 0.064641 | 0.818861 | 0.509049 |
| TPC-H | 22 | 2.456660 | 3.667432 | 2.998843 | 2.082283 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014807 | 0.014556 | 0.014658 | 0.014780 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158126 | 0.156233 | 0.157237 | 0.158527 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000912 | 0.000888 | 0.000899 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173845 | 0.171678 | 0.172794 | 0.174218 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037615 | 0.039282 | 0.037642 | 0.037583 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.617692 | 10.313767 | 8.420496 | 5.402112 | — | — | — |
| Other work inside `collect()` | 0.075996 | 0.190276 | 0.066361 | 0.061281 | — | — | — |
| Public `collect()` | 5.693688 | 10.504044 | 8.486857 | 5.463393 | 2.318495 | — | — |
| Arrow export | 0.235568 | 0.224876 | 0.225049 | 0.231471 | 0.214507 | — | — |
| Execution through Arrow | 5.929256 | 10.728920 | 8.711906 | 5.694864 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.966871 | 10.768202 | 8.749548 | 5.732446 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.140716 | 10.939880 | 8.922342 | 5.906664 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014807 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158126 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173845 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037615 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.617692 | — | — | — |
| Other work inside `collect()` | 0.075996 | — | — | — |
| Public `collect()` | 5.693688 | 2.318495 | — | — |
| Arrow export | 0.235568 | 0.214507 | — | — |
| Execution through Arrow | 5.929256 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.966871 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.140716 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.394865 | 0.332927 | 1.061939 | 28.9% |
| Grouping and DISTINCT | 30 | 1.206387 | 0.638792 | 0.567595 | 15.5% |
| Direct joins, outer joins and fanout | 22 | 0.990020 | 0.429731 | 0.560289 | 15.3% |
| Repeated inputs and subqueries | 9 | 0.685666 | 0.192092 | 0.493574 | 13.4% |
| Wide scans | 4 | 0.658710 | 0.204993 | 0.453717 | 12.4% |
| Lookups and filters | 19 | 0.374912 | 0.158682 | 0.216230 | 5.9% |
| Decimal and conditional reductions | 2 | 0.208633 | 0.032820 | 0.175813 | 4.8% |
| Top-K | 9 | 0.356509 | 0.263112 | 0.093398 | 2.5% |
| Windows | 1 | 0.039335 | 0.004359 | 0.034976 | 1.0% |
| Sets | 2 | 0.051834 | 0.036130 | 0.015703 | 0.4% |
| **All common answers** | 109 | 5.966871 | 2.293637 | 3.673234 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.66% | 0.003966 | 2.002990 | 0.019302 | 0.001763 | 2.028021 |
| Joins | 24 | 23.41% | 0.003267 | 1.314841 | 0.014186 | 0.001563 | 1.333857 |
| Grouping | 24 | 15.73% | 0.007650 | 0.883585 | 0.013608 | 0.047938 | 0.952780 |
| Wide scans | 4 | 10.68% | 0.004969 | 0.600235 | 0.004493 | 0.049013 | 0.658710 |
| Top-K | 9 | 6.20% | 0.001105 | 0.348538 | 0.006116 | 0.000750 | 0.356509 |
| Distinct | 5 | 2.98% | 0.000643 | 0.167371 | 0.002590 | 0.000307 | 0.170912 |
| Filters | 10 | 2.39% | 0.001482 | 0.134329 | 0.005437 | 0.000612 | 0.141859 |
| Lookups | 9 | 1.37% | 0.014111 | 0.076866 | 0.008633 | 0.133443 | 0.233053 |
| Sets | 2 | 0.90% | 0.000288 | 0.050310 | 0.001115 | 0.000121 | 0.051834 |
| Windows | 1 | 0.69% | 0.000134 | 0.038628 | 0.000516 | 0.000058 | 0.039335 |
| **All common answers** | 109 | 100.00% | 0.037615 | 5.617692 | 0.075996 | 0.235568 | 5.966871 |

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
| Standard (80) | 3.542601 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.028021 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.396249 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.028021 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.333857 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.952780 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.658710 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.356509 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233053 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.170912 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.141859 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.051834 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.039335 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.028021 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.082136 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.067168 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.834923 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.396249 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.319174 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.239199 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.481920 | 6.429349 | -0.052571 |
| Including session setup | 6.651459 | 6.603194 | -0.048264 |

**Retain** on the SQL-through-Arrow total.
