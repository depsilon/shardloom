## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014829 | 0.014652 | 0.014681 | 0.014943 |
| Context creation | 0.159258 | 0.156314 | 0.158378 | 0.159116 |
| Registration | 0.000912 | 0.000896 | 0.000920 | 0.000913 |
| Session setup | 0.174999 | 0.171861 | 0.173980 | 0.174971 |
| SQL declaration | 0.043116 | 0.043923 | 0.043055 | 0.042771 |
| Engine execution | 13.565316 | 20.309994 | 18.155923 | 12.404255 |
| Other work inside `collect()` | 0.078733 | 0.195595 | 0.068959 | 0.062228 |
| Public `collect()` | 13.644049 | 20.505590 | 18.224882 | 12.466483 |
| Arrow export | 0.283793 | 0.285009 | 0.293821 | 0.273310 |
| Execution through Arrow | 13.927842 | 20.790598 | 18.518702 | 12.739793 |
| **SQL through Arrow** | 13.970958 | 20.834521 | 18.561757 | 12.782564 |
| **With session setup** | 14.145958 | 21.006382 | 18.735737 | 12.957535 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.099548 | 0.553542 | 0.661068 | 0.252557 |
| Filters | 10 | 0.134486 | 0.243274 | 0.187089 | 0.085927 |
| Grouping | 25 | 1.323393 | 2.156951 | 1.818388 | 1.323196 |
| Distinct | 5 | 0.547608 | 0.186855 | 0.697742 | 0.544043 |
| Top-K | 9 | 1.115190 | 1.402105 | 1.916826 | 0.841953 |
| Joins | 24 | 1.345026 | 3.434627 | 1.879846 | 1.269196 |
| Sets | 2 | 0.357684 | 0.158583 | 0.346062 | 0.290819 |
| Windows | 1 | 0.041290 | 0.098841 | 0.041575 | 0.043169 |
| Wide scans | 4 | 0.607837 | 0.001076 | 0.863516 | 0.429786 |
| TPC-H | 22 | 7.993255 | 12.074140 | 9.743812 | 7.323609 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.252376 | 0.718599 | 0.809747 | 0.401188 |
| Filters | 10 | 0.141879 | 0.257937 | 0.193795 | 0.092262 |
| Grouping | 25 | 1.390699 | 2.240377 | 1.886913 | 1.388057 |
| Distinct | 5 | 0.551173 | 0.194216 | 0.700828 | 0.547173 |
| Top-K | 9 | 1.123253 | 1.425769 | 1.923660 | 0.847943 |
| Joins | 24 | 1.364141 | 3.470304 | 1.897087 | 1.285376 |
| Sets | 2 | 0.359206 | 0.161360 | 0.347452 | 0.292088 |
| Windows | 1 | 0.042044 | 0.100229 | 0.042220 | 0.043829 |
| Wide scans | 4 | 0.662798 | 0.065145 | 0.917409 | 0.482807 |
| TPC-H | 22 | 8.083388 | 12.200586 | 9.842646 | 7.401841 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014829 | 0.014652 | 0.014681 | 0.014943 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159258 | 0.156314 | 0.158378 | 0.159116 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000912 | 0.000896 | 0.000920 | 0.000913 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174999 | 0.171861 | 0.173980 | 0.174971 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038061 | 0.039250 | 0.038328 | 0.037630 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.939648 | 19.484341 | 17.353774 | 11.839694 | — | — | — |
| Other work inside `collect()` | 0.076524 | 0.191328 | 0.066906 | 0.060316 | — | — | — |
| Public `collect()` | 13.016172 | 19.675669 | 17.420680 | 11.900010 | 2.318495 | — | — |
| Arrow export | 0.225622 | 0.221003 | 0.225679 | 0.223700 | 0.214507 | — | — |
| Execution through Arrow | 13.241794 | 19.896673 | 17.646359 | 12.123710 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.279855 | 19.935923 | 17.684687 | 12.161340 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.454854 | 20.107784 | 17.858666 | 12.336311 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014829 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159258 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174999 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038061 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.939648 | — | — | — |
| Other work inside `collect()` | 0.076524 | — | — | — |
| Public `collect()` | 13.016172 | 2.318495 | — | — |
| Arrow export | 0.225622 | 0.214507 | — | — |
| Execution through Arrow | 13.241794 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.279855 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.454854 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 57.20% | 0.004155 | 7.401302 | 0.019396 | 0.001846 | 7.426699 |
| Joins | 24 | 10.39% | 0.003282 | 1.345026 | 0.014305 | 0.001528 | 1.364141 |
| Grouping | 24 | 9.97% | 0.007675 | 1.289677 | 0.013777 | 0.045156 | 1.356286 |
| Top-K | 9 | 8.62% | 0.001134 | 1.115190 | 0.006180 | 0.000749 | 1.123253 |
| Wide scans | 4 | 4.70% | 0.005060 | 0.607837 | 0.004457 | 0.045444 | 0.662798 |
| Distinct | 5 | 4.23% | 0.000643 | 0.547608 | 0.002609 | 0.000313 | 0.551173 |
| Sets | 2 | 2.76% | 0.000278 | 0.357684 | 0.001117 | 0.000127 | 0.359206 |
| Filters | 10 | 1.04% | 0.001439 | 0.134486 | 0.005339 | 0.000616 | 0.141879 |
| Lookups | 9 | 0.77% | 0.014251 | 0.099548 | 0.008793 | 0.129784 | 0.252376 |
| Windows | 1 | 0.32% | 0.000146 | 0.041290 | 0.000551 | 0.000058 | 0.042044 |
| **All common answers** | 109 | 100.00% | 0.038061 | 12.939648 | 0.076524 | 0.225622 | 13.279855 |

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
| TPC-H (21) | 7.426699 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.210274 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.642882 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.426699 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.364141 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.356286 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.123253 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.662798 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.551173 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.359206 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.252376 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.141879 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042044 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.426699 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.693136 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.520865 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.104677 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.642882 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.446596 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.444999 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 13.865002 | 13.970958 | 0.105956 |
| Including session setup | 14.037781 | 14.145958 | 0.108177 |

**Drop** on the SQL-through-Arrow total.
