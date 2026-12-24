## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015068 | 0.015131 | 0.015248 | 0.015099 |
| Context creation | 0.160705 | 0.159119 | 0.162446 | 0.171740 |
| Registration | 0.000923 | 0.000908 | 0.000944 | 0.001112 |
| Session setup | 0.176695 | 0.175158 | 0.178638 | 0.187951 |
| SQL declaration | 0.043217 | 0.044392 | 0.043534 | 0.047249 |
| Engine execution | 10.481741 | 18.780960 | 14.912034 | 10.523203 |
| Other work inside `collect()` | 0.079585 | 0.197372 | 0.070351 | 0.067084 |
| Public `collect()` | 10.561326 | 18.978332 | 14.982386 | 10.590288 |
| Arrow export | 0.285912 | 0.280659 | 0.284423 | 0.289575 |
| Execution through Arrow | 10.847239 | 19.258992 | 15.266809 | 10.879863 |
| **SQL through Arrow** | 10.890456 | 19.303384 | 15.310343 | 10.927112 |
| **With session setup** | 11.067151 | 19.478542 | 15.488980 | 11.115063 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.100874 | 0.547803 | 0.674332 | 0.270871 |
| Filters | 10 | 0.134663 | 0.246565 | 0.186923 | 0.088487 |
| Grouping | 25 | 1.172416 | 2.026561 | 1.683063 | 1.169078 |
| Distinct | 5 | 0.164807 | 0.190075 | 0.209023 | 0.150971 |
| Top-K | 9 | 0.571557 | 1.415193 | 1.834098 | 0.816666 |
| Joins | 24 | 1.347722 | 3.334860 | 1.887595 | 1.329585 |
| Sets | 2 | 0.154349 | 0.155035 | 0.141901 | 0.091688 |
| Windows | 1 | 0.041785 | 0.099490 | 0.041610 | 0.044571 |
| Wide scans | 4 | 0.604811 | 0.001051 | 0.805096 | 0.456809 |
| TPC-H | 22 | 6.188757 | 10.764327 | 7.448393 | 6.104477 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.254846 | 0.717691 | 0.824286 | 0.430885 |
| Filters | 10 | 0.142347 | 0.261761 | 0.193798 | 0.095101 |
| Grouping | 25 | 1.242233 | 2.115449 | 1.749893 | 1.239028 |
| Distinct | 5 | 0.168320 | 0.197635 | 0.212243 | 0.154125 |
| Top-K | 9 | 0.579634 | 1.438783 | 1.840788 | 0.823011 |
| Joins | 24 | 1.367166 | 3.371466 | 1.905018 | 1.347010 |
| Sets | 2 | 0.155833 | 0.157892 | 0.143206 | 0.093000 |
| Windows | 1 | 0.042559 | 0.100915 | 0.042283 | 0.045276 |
| Wide scans | 4 | 0.661869 | 0.065305 | 0.867840 | 0.511748 |
| TPC-H | 22 | 6.275649 | 10.876488 | 7.530986 | 6.187928 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015068 | 0.015131 | 0.015248 | 0.015099 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160705 | 0.159119 | 0.162446 | 0.171740 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000923 | 0.000908 | 0.000944 | 0.001112 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.176695 | 0.175158 | 0.178638 | 0.187951 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038157 | 0.039563 | 0.038656 | 0.041949 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.823245 | 18.018566 | 14.168808 | 9.878654 | — | — | — |
| Other work inside `collect()` | 0.077250 | 0.193115 | 0.068276 | 0.065101 | — | — | — |
| Public `collect()` | 9.900495 | 18.211681 | 14.237084 | 9.943755 | 2.318495 | — | — |
| Arrow export | 0.231302 | 0.229974 | 0.233048 | 0.237778 | 0.214507 | — | — |
| Execution through Arrow | 10.131797 | 18.441654 | 14.470132 | 10.181533 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.169955 | 18.481218 | 14.508787 | 10.223482 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.346650 | 18.656375 | 14.687425 | 10.411432 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015068 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160705 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000923 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.176695 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038157 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.823245 | — | — | — |
| Other work inside `collect()` | 0.077250 | — | — | — |
| Public `collect()` | 9.900495 | 2.318495 | — | — |
| Arrow export | 0.231302 | 0.214507 | — | — |
| Execution through Arrow | 10.131797 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.169955 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.346650 | 2.863094 | 3.470457 | 3.330499 |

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
| Repeated inputs and subqueries | 9 | 2.609868 | 0.192092 | 2.417776 | 30.7% |
| Selective joins and late payloads | 11 | 2.608955 | 0.332927 | 2.276029 | 28.9% |
| Direct joins, outer joins and fanout | 22 | 1.349549 | 0.429731 | 0.919818 | 11.7% |
| Grouping and DISTINCT | 30 | 1.459665 | 0.638792 | 0.820873 | 10.4% |
| Wide scans | 4 | 0.661869 | 0.204993 | 0.456876 | 5.8% |
| Top-K | 9 | 0.579634 | 0.263112 | 0.316522 | 4.0% |
| Decimal and conditional reductions | 2 | 0.304830 | 0.032820 | 0.272010 | 3.5% |
| Lookups and filters | 19 | 0.397193 | 0.158682 | 0.238511 | 3.0% |
| Sets | 2 | 0.155833 | 0.036130 | 0.119703 | 1.5% |
| Windows | 1 | 0.042559 | 0.004359 | 0.038200 | 0.5% |
| **All common answers** | 109 | 10.169955 | 2.293637 | 7.876317 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 56.64% | 0.004111 | 5.563918 | 0.019631 | 0.001912 | 5.589573 |
| Joins | 24 | 13.72% | 0.003367 | 1.347722 | 0.014550 | 0.001527 | 1.367166 |
| Grouping | 24 | 11.59% | 0.007607 | 1.138758 | 0.013675 | 0.047769 | 1.207809 |
| Wide scans | 4 | 6.16% | 0.005166 | 0.604811 | 0.004498 | 0.047394 | 0.661869 |
| Top-K | 9 | 5.82% | 0.001144 | 0.571557 | 0.006186 | 0.000747 | 0.579634 |
| Distinct | 5 | 1.68% | 0.000630 | 0.164807 | 0.002592 | 0.000291 | 0.168320 |
| Sets | 2 | 1.57% | 0.000282 | 0.154349 | 0.001089 | 0.000112 | 0.155833 |
| Filters | 10 | 1.37% | 0.001526 | 0.134663 | 0.005534 | 0.000624 | 0.142347 |
| Lookups | 9 | 1.03% | 0.014176 | 0.100874 | 0.008931 | 0.130865 | 0.254846 |
| Windows | 1 | 0.43% | 0.000149 | 0.041785 | 0.000563 | 0.000061 | 0.042559 |
| **All common answers** | 109 | 100.00% | 0.038157 | 9.823245 | 0.077250 | 0.231302 | 10.169955 |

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
| TPC-H (21) | 5.589573 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.075739 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.504643 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.589573 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.367166 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.207809 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.661869 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.579634 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.254846 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.168320 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.155833 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142347 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042559 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.589573 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.303744 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.097659 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.981468 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.504643 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.362028 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.330841 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 10.555496 | 10.890456 | 0.334960 |
| Including session setup | 10.729893 | 11.067151 | 0.337258 |

**Drop** on the SQL-through-Arrow total.
