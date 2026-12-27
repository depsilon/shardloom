## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014776 | 0.014750 | 0.014489 | 0.014712 |
| Context creation | 0.159338 | 0.158658 | 0.156592 | 0.159047 |
| Registration | 0.000906 | 0.000916 | 0.000885 | 0.000920 |
| Session setup | 0.175020 | 0.174324 | 0.171966 | 0.174679 |
| SQL declaration | 0.042595 | 0.043989 | 0.042296 | 0.042353 |
| Engine execution | 6.282434 | 10.911303 | 9.227372 | 5.855394 |
| Other work inside `collect()` | 0.078040 | 0.192865 | 0.067526 | 0.062050 |
| Public `collect()` | 6.360475 | 11.104167 | 9.294898 | 5.917444 |
| Arrow export | 0.278100 | 0.275127 | 0.271635 | 0.277637 |
| Execution through Arrow | 6.638574 | 11.379295 | 9.566533 | 6.195080 |
| **SQL through Arrow** | 6.681169 | 11.423284 | 9.608829 | 6.237433 |
| **With session setup** | 6.856189 | 11.597608 | 9.780795 | 6.412112 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077705 | 0.456506 | 0.321535 | 0.202332 |
| Filters | 10 | 0.134195 | 0.244026 | 0.185513 | 0.087810 |
| Grouping | 25 | 0.899234 | 1.680114 | 1.473479 | 0.932785 |
| Distinct | 5 | 0.169519 | 0.182537 | 0.208428 | 0.155551 |
| Top-K | 9 | 0.347810 | 1.208223 | 1.136255 | 0.631838 |
| Joins | 24 | 1.312242 | 3.195707 | 1.831539 | 1.258020 |
| Sets | 2 | 0.152316 | 0.154521 | 0.138665 | 0.091193 |
| Windows | 1 | 0.040743 | 0.094599 | 0.040399 | 0.043247 |
| Wide scans | 4 | 0.597210 | 0.000764 | 0.776591 | 0.438929 |
| TPC-H | 22 | 2.551460 | 3.694307 | 3.114968 | 2.013689 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.231571 | 0.625192 | 0.470985 | 0.358586 |
| Filters | 10 | 0.141736 | 0.258820 | 0.192183 | 0.094244 |
| Grouping | 25 | 0.968178 | 1.765255 | 1.537428 | 0.995842 |
| Distinct | 5 | 0.173008 | 0.189707 | 0.211511 | 0.158597 |
| Top-K | 9 | 0.355787 | 1.231771 | 1.142879 | 0.637796 |
| Joins | 24 | 1.331433 | 3.231068 | 1.848491 | 1.274504 |
| Sets | 2 | 0.153766 | 0.157348 | 0.140031 | 0.092466 |
| Windows | 1 | 0.041491 | 0.095953 | 0.041033 | 0.043887 |
| Wide scans | 4 | 0.651973 | 0.065144 | 0.830832 | 0.492200 |
| TPC-H | 22 | 2.632226 | 3.803027 | 3.193457 | 2.089312 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014776 | 0.014750 | 0.014489 | 0.014712 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159338 | 0.158658 | 0.156592 | 0.159047 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000906 | 0.000916 | 0.000885 | 0.000920 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175020 | 0.174324 | 0.171966 | 0.174679 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037616 | 0.039368 | 0.037469 | 0.037367 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.873677 | 10.381852 | 8.730902 | 5.455783 | — | — | — |
| Other work inside `collect()` | 0.075908 | 0.188641 | 0.065624 | 0.060192 | — | — | — |
| Public `collect()` | 5.949585 | 10.570493 | 8.796526 | 5.515976 | 2.318495 | — | — |
| Arrow export | 0.228584 | 0.226190 | 0.223035 | 0.229927 | 0.214507 | — | — |
| Execution through Arrow | 6.178169 | 10.796683 | 9.019561 | 5.745902 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.215784 | 10.836051 | 9.057029 | 5.783269 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.390804 | 11.010375 | 9.228996 | 5.957948 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014776 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159338 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175020 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037616 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.873677 | — | — | — |
| Other work inside `collect()` | 0.075908 | — | — | — |
| Public `collect()` | 5.949585 | 2.318495 | — | — |
| Arrow export | 0.228584 | 0.214507 | — | — |
| Execution through Arrow | 6.178169 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.215784 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.390804 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.508928 | 0.332927 | 1.176002 | 30.0% |
| Direct joins, outer joins and fanout | 22 | 1.015944 | 0.429731 | 0.586213 | 14.9% |
| Grouping and DISTINCT | 30 | 1.191363 | 0.638792 | 0.552571 | 14.1% |
| Repeated inputs and subqueries | 9 | 0.713641 | 0.192092 | 0.521548 | 13.3% |
| Wide scans | 4 | 0.651973 | 0.204993 | 0.446980 | 11.4% |
| Lookups and filters | 19 | 0.373307 | 0.158682 | 0.214625 | 5.5% |
| Decimal and conditional reductions | 2 | 0.209585 | 0.032820 | 0.176766 | 4.5% |
| Sets | 2 | 0.153766 | 0.036130 | 0.117636 | 3.0% |
| Top-K | 9 | 0.355787 | 0.263112 | 0.092676 | 2.4% |
| Windows | 1 | 0.041491 | 0.004359 | 0.037132 | 0.9% |
| **All common answers** | 109 | 6.215784 | 2.293637 | 3.922147 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.03% | 0.004019 | 2.174923 | 0.019091 | 0.001757 | 2.199790 |
| Joins | 24 | 22.34% | 0.003319 | 1.312242 | 0.014345 | 0.001527 | 1.331433 |
| Grouping | 24 | 14.76% | 0.007573 | 0.867013 | 0.013563 | 0.047081 | 0.935230 |
| Wide scans | 4 | 10.17% | 0.004951 | 0.597210 | 0.004501 | 0.045310 | 0.651973 |
| Top-K | 9 | 5.92% | 0.001106 | 0.347810 | 0.006117 | 0.000753 | 0.355787 |
| Distinct | 5 | 2.89% | 0.000614 | 0.169519 | 0.002568 | 0.000307 | 0.173008 |
| Sets | 2 | 2.59% | 0.000268 | 0.152316 | 0.001063 | 0.000119 | 0.153766 |
| Filters | 10 | 2.28% | 0.001490 | 0.134195 | 0.005406 | 0.000646 | 0.141736 |
| Lookups | 9 | 1.32% | 0.014133 | 0.077705 | 0.008705 | 0.131027 | 0.231571 |
| Windows | 1 | 0.69% | 0.000142 | 0.040743 | 0.000548 | 0.000058 | 0.041491 |
| **All common answers** | 109 | 100.00% | 0.037616 | 5.873677 | 0.075908 | 0.228584 | 6.215784 |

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
| Standard (80) | 3.621131 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.199790 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.394864 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.199790 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.331433 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.935230 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.651973 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.355787 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.231571 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.173008 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.153766 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.141736 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041491 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.199790 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.081683 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.051010 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.829210 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.394864 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.344698 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.314529 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.763222 | 6.681169 | -0.082053 |
| Including session setup | 6.936296 | 6.856189 | -0.080106 |

**Retain** on the SQL-through-Arrow total.
