## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014790 | 0.014578 | 0.014520 | 0.014922 |
| Context creation | 0.158412 | 0.156218 | 0.156044 | 0.156536 |
| Registration | 0.000904 | 0.000885 | 0.000893 | 0.000899 |
| Session setup | 0.174106 | 0.171681 | 0.171456 | 0.172357 |
| SQL declaration | 0.043262 | 0.044516 | 0.042633 | 0.042501 |
| Engine execution | 4.537010 | 7.876612 | 6.452744 | 3.962718 |
| Other work inside `collect()` | 0.083811 | 0.204172 | 0.073661 | 0.068147 |
| Public `collect()` | 4.620821 | 8.080784 | 6.526405 | 4.030865 |
| Arrow export | 0.272796 | 0.275504 | 0.269980 | 0.280178 |
| Execution through Arrow | 4.893617 | 8.356288 | 6.796386 | 4.311043 |
| **SQL through Arrow** | 4.936879 | 8.400804 | 6.839018 | 4.353543 |
| **With session setup** | 5.110985 | 8.572485 | 7.010475 | 4.525900 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076901 | 0.486114 | 0.322623 | 0.210450 |
| Filters | 10 | 0.130277 | 0.265632 | 0.159794 | 0.082597 |
| Grouping | 25 | 0.717176 | 1.147037 | 1.028489 | 0.678796 |
| Distinct | 5 | 0.057053 | 0.087607 | 0.061359 | 0.038106 |
| Top-K | 9 | 0.313616 | 0.580815 | 0.813903 | 0.303117 |
| Joins | 24 | 0.921454 | 2.110009 | 1.123935 | 0.823753 |
| Sets | 2 | 0.049284 | 0.056647 | 0.048190 | 0.028574 |
| Windows | 1 | 0.012283 | 0.043272 | 0.013622 | 0.014571 |
| Wide scans | 4 | 0.297193 | 0.000712 | 0.453247 | 0.144414 |
| TPC-H | 22 | 1.961773 | 3.098768 | 2.427581 | 1.638339 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.232974 | 0.659386 | 0.474757 | 0.369715 |
| Filters | 10 | 0.137796 | 0.280472 | 0.166479 | 0.089103 |
| Grouping | 25 | 0.786764 | 1.234377 | 1.096319 | 0.747959 |
| Distinct | 5 | 0.060520 | 0.094632 | 0.064318 | 0.040959 |
| Top-K | 9 | 0.321576 | 0.605647 | 0.820534 | 0.309124 |
| Joins | 24 | 0.940365 | 2.145375 | 1.140991 | 0.840114 |
| Sets | 2 | 0.050802 | 0.059561 | 0.049524 | 0.030391 |
| Windows | 1 | 0.013017 | 0.044666 | 0.014286 | 0.015183 |
| Wide scans | 4 | 0.351167 | 0.066920 | 0.505582 | 0.195933 |
| TPC-H | 22 | 2.041897 | 3.209768 | 2.506229 | 1.715060 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014790 | 0.014578 | 0.014520 | 0.014922 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158412 | 0.156218 | 0.156044 | 0.156536 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000904 | 0.000885 | 0.000893 | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174106 | 0.171681 | 0.171456 | 0.172357 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038148 | 0.039759 | 0.037918 | 0.037730 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.225605 | 7.422696 | 6.067240 | 3.670449 | — | — | — |
| Other work inside `collect()` | 0.080616 | 0.198793 | 0.070758 | 0.065396 | — | — | — |
| Public `collect()` | 4.306221 | 7.621488 | 6.137998 | 3.735845 | 2.318495 | — | — |
| Arrow export | 0.225134 | 0.226305 | 0.222223 | 0.232040 | 0.214507 | — | — |
| Execution through Arrow | 4.531355 | 7.847793 | 6.360221 | 3.967886 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.569504 | 7.887552 | 6.398138 | 4.005615 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.743610 | 8.059233 | 6.569595 | 4.177972 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014790 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158412 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174106 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038148 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.225605 | — | — | — |
| Other work inside `collect()` | 0.080616 | — | — | — |
| Public `collect()` | 4.306221 | 2.318495 | — | — |
| Arrow export | 0.225134 | 0.214507 | — | — |
| Execution through Arrow | 4.531355 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.569504 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.743610 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.181014 | 0.332927 | 0.848088 | 37.3% |
| Repeated inputs and subqueries | 9 | 0.515121 | 0.192092 | 0.323029 | 14.2% |
| Direct joins, outer joins and fanout | 22 | 0.745491 | 0.429731 | 0.315760 | 13.9% |
| Grouping and DISTINCT | 30 | 0.862128 | 0.638792 | 0.223336 | 9.8% |
| Lookups and filters | 19 | 0.370770 | 0.158682 | 0.212088 | 9.3% |
| Wide scans | 4 | 0.351167 | 0.204993 | 0.146174 | 6.4% |
| Decimal and conditional reductions | 2 | 0.158417 | 0.032820 | 0.125597 | 5.5% |
| Top-K | 9 | 0.321576 | 0.263112 | 0.058465 | 2.6% |
| Sets | 2 | 0.050802 | 0.036130 | 0.014672 | 0.6% |
| Windows | 1 | 0.013017 | 0.004359 | 0.008658 | 0.4% |
| **All common answers** | 109 | 4.569504 | 2.293637 | 2.275866 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.83% | 0.003961 | 1.682922 | 0.019148 | 0.001782 | 1.707813 |
| Joins | 24 | 21.81% | 0.003313 | 0.921454 | 0.014137 | 0.001460 | 0.940365 |
| Grouping | 24 | 16.20% | 0.007641 | 0.684623 | 0.014453 | 0.046756 | 0.753473 |
| Top-K | 9 | 7.42% | 0.001080 | 0.313616 | 0.006161 | 0.000720 | 0.321576 |
| Wide scans | 4 | 7.03% | 0.005120 | 0.297193 | 0.005453 | 0.043401 | 0.351167 |
| Filters | 10 | 3.08% | 0.001469 | 0.130277 | 0.005448 | 0.000603 | 0.137796 |
| Lookups | 9 | 1.82% | 0.014508 | 0.076901 | 0.011607 | 0.129958 | 0.232974 |
| Distinct | 5 | 1.35% | 0.000630 | 0.057053 | 0.002545 | 0.000292 | 0.060520 |
| Sets | 2 | 1.17% | 0.000282 | 0.049284 | 0.001125 | 0.000111 | 0.050802 |
| Windows | 1 | 0.29% | 0.000144 | 0.012283 | 0.000539 | 0.000051 | 0.013017 |
| **All common answers** | 109 | 100.00% | 0.038148 | 4.225605 | 0.080616 | 0.225134 | 4.569504 |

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
| Standard (80) | 2.542113 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.707813 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.319578 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.707813 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.940365 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.753473 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.351167 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.321576 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.232974 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137796 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060520 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.050802 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013017 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.707813 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.842939 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.714660 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.517507 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.319578 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.254395 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.212613 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.902397 | 4.936879 | 0.034481 |
| Including session setup | 5.072651 | 5.110985 | 0.038333 |

**Drop** on the SQL-through-Arrow total.
