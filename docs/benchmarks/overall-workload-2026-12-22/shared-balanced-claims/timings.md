## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014907 | 0.014588 | 0.014636 | 0.014822 |
| Context creation | 0.159552 | 0.157061 | 0.155419 | 0.158351 |
| Registration | 0.000926 | 0.000893 | 0.000891 | 0.000913 |
| Session setup | 0.175386 | 0.172542 | 0.170946 | 0.174086 |
| SQL declaration | 0.043487 | 0.044827 | 0.042594 | 0.042615 |
| Engine execution | 4.563346 | 7.884478 | 6.471784 | 3.934787 |
| Other work inside `collect()` | 0.083489 | 0.204633 | 0.073701 | 0.068144 |
| Public `collect()` | 4.646835 | 8.089111 | 6.545485 | 4.002931 |
| Arrow export | 0.273117 | 0.275175 | 0.275127 | 0.280247 |
| Execution through Arrow | 4.919952 | 8.364286 | 6.820612 | 4.283177 |
| **SQL through Arrow** | 4.963438 | 8.409112 | 6.863206 | 4.325792 |
| **With session setup** | 5.138824 | 8.581654 | 7.034153 | 4.499878 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076614 | 0.480900 | 0.322191 | 0.199180 |
| Filters | 10 | 0.129845 | 0.267208 | 0.160221 | 0.081422 |
| Grouping | 25 | 0.717730 | 1.143652 | 1.037526 | 0.677910 |
| Distinct | 5 | 0.056764 | 0.089273 | 0.060398 | 0.037428 |
| Top-K | 9 | 0.313559 | 0.580130 | 0.812118 | 0.298971 |
| Joins | 24 | 0.923655 | 2.085859 | 1.119928 | 0.817508 |
| Sets | 2 | 0.049790 | 0.057032 | 0.048820 | 0.028893 |
| Windows | 1 | 0.012547 | 0.043502 | 0.013621 | 0.014942 |
| Wide scans | 4 | 0.297362 | 0.000707 | 0.455844 | 0.133505 |
| TPC-H | 22 | 1.985479 | 3.136216 | 2.441117 | 1.645028 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234113 | 0.653550 | 0.476451 | 0.361471 |
| Filters | 10 | 0.137387 | 0.281968 | 0.166928 | 0.087815 |
| Grouping | 25 | 0.787224 | 1.231129 | 1.107335 | 0.744479 |
| Distinct | 5 | 0.060181 | 0.096580 | 0.063409 | 0.040368 |
| Top-K | 9 | 0.321486 | 0.604868 | 0.818767 | 0.304867 |
| Joins | 24 | 0.942645 | 2.121428 | 1.136936 | 0.833662 |
| Sets | 2 | 0.051284 | 0.060034 | 0.050106 | 0.030677 |
| Windows | 1 | 0.013301 | 0.044981 | 0.014278 | 0.015603 |
| Wide scans | 4 | 0.350407 | 0.069375 | 0.507404 | 0.184762 |
| TPC-H | 22 | 2.065409 | 3.245201 | 2.521592 | 1.722087 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014907 | 0.014588 | 0.014636 | 0.014822 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159552 | 0.157061 | 0.155419 | 0.158351 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000926 | 0.000893 | 0.000891 | 0.000913 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175386 | 0.172542 | 0.170946 | 0.174086 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038419 | 0.040042 | 0.037840 | 0.037545 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.251421 | 7.432105 | 6.085848 | 3.643345 | — | — | — |
| Other work inside `collect()` | 0.080278 | 0.199214 | 0.070753 | 0.065225 | — | — | — |
| Public `collect()` | 4.331699 | 7.631319 | 6.156601 | 3.708570 | 2.318495 | — | — |
| Arrow export | 0.225378 | 0.227488 | 0.225491 | 0.232199 | 0.214507 | — | — |
| Execution through Arrow | 4.557077 | 7.858807 | 6.382092 | 3.940769 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.595495 | 7.898849 | 6.419932 | 3.978314 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.770881 | 8.071391 | 6.590878 | 4.152400 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014907 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159552 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000926 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175386 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038419 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.251421 | — | — | — |
| Other work inside `collect()` | 0.080278 | — | — | — |
| Public `collect()` | 4.331699 | 2.318495 | — | — |
| Arrow export | 0.225378 | 0.214507 | — | — |
| Execution through Arrow | 4.557077 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.595495 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.770881 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.198672 | 0.332927 | 0.865746 | 37.6% |
| Repeated inputs and subqueries | 9 | 0.522286 | 0.192092 | 0.330194 | 14.3% |
| Direct joins, outer joins and fanout | 22 | 0.744901 | 0.429731 | 0.315170 | 13.7% |
| Grouping and DISTINCT | 30 | 0.861950 | 0.638792 | 0.223159 | 9.7% |
| Lookups and filters | 19 | 0.371500 | 0.158682 | 0.212818 | 9.2% |
| Wide scans | 4 | 0.350407 | 0.204993 | 0.145414 | 6.3% |
| Decimal and conditional reductions | 2 | 0.159706 | 0.032820 | 0.126887 | 5.5% |
| Top-K | 9 | 0.321486 | 0.263112 | 0.058375 | 2.5% |
| Sets | 2 | 0.051284 | 0.036130 | 0.015154 | 0.7% |
| Windows | 1 | 0.013301 | 0.004359 | 0.008942 | 0.4% |
| **All common answers** | 109 | 4.595495 | 2.293637 | 2.301858 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.14% | 0.003923 | 1.706505 | 0.018888 | 0.001801 | 1.731116 |
| Joins | 24 | 21.73% | 0.003324 | 0.923655 | 0.014186 | 0.001480 | 0.942645 |
| Grouping | 24 | 16.11% | 0.007761 | 0.684781 | 0.014424 | 0.046609 | 0.753575 |
| Top-K | 9 | 7.38% | 0.001103 | 0.313559 | 0.006123 | 0.000701 | 0.321486 |
| Wide scans | 4 | 6.99% | 0.005019 | 0.297362 | 0.005402 | 0.042624 | 0.350407 |
| Filters | 10 | 3.05% | 0.001468 | 0.129845 | 0.005471 | 0.000604 | 0.137387 |
| Lookups | 9 | 1.80% | 0.014800 | 0.076614 | 0.011610 | 0.131088 | 0.234113 |
| Distinct | 5 | 1.34% | 0.000596 | 0.056764 | 0.002521 | 0.000299 | 0.060181 |
| Sets | 2 | 1.17% | 0.000275 | 0.049790 | 0.001101 | 0.000118 | 0.051284 |
| Windows | 1 | 0.30% | 0.000151 | 0.012547 | 0.000550 | 0.000054 | 0.013301 |
| **All common answers** | 109 | 100.00% | 0.038419 | 4.251421 | 0.080278 | 0.225378 | 4.595495 |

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
| Standard (80) | 2.544855 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.731116 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.319524 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.731116 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.942645 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.753575 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.350407 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.321486 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234113 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137387 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060181 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051284 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013301 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.731116 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.838179 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.716327 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.517539 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.319524 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.260335 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.212475 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.902397 | 4.963438 | 0.061041 |
| Including session setup | 5.072651 | 5.138824 | 0.066173 |

**Drop** on the SQL-through-Arrow total.
