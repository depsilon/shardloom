## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017249 | 0.017751 | 0.017632 | 0.017327 |
| Context creation | 0.181176 | 0.186293 | 0.185404 | 0.182468 |
| Registration | 0.000896 | 0.000897 | 0.000897 | 0.000909 |
| Session setup | 0.199321 | 0.204941 | 0.203933 | 0.200704 |
| SQL declaration | 0.046774 | 0.049028 | 0.047281 | 0.046737 |
| Engine execution | 4.007541 | 7.238074 | 5.497857 | 3.984625 |
| Other work inside `collect()` | 0.143006 | 0.271484 | 0.129570 | 0.123447 |
| Public `collect()` | 4.150547 | 7.509558 | 5.627426 | 4.108072 |
| Arrow export | 0.337386 | 0.335803 | 0.344948 | 0.348724 |
| Execution through Arrow | 4.487933 | 7.845361 | 5.972375 | 4.456796 |
| **SQL through Arrow** | 4.534707 | 7.894390 | 6.019656 | 4.503533 |
| **With session setup** | 4.734027 | 8.099331 | 6.223589 | 4.704237 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.090138 | 0.546530 | 0.343351 | 0.308479 |
| Filters | 10 | 0.133661 | 0.286288 | 0.158404 | 0.082132 |
| Grouping | 25 | 0.752981 | 1.202877 | 1.035961 | 0.729809 |
| Distinct | 5 | 0.060078 | 0.088186 | 0.060113 | 0.039207 |
| Top-K | 9 | 0.326504 | 0.609162 | 0.856234 | 0.322496 |
| Joins | 24 | 0.809965 | 1.591240 | 0.947757 | 0.758981 |
| Sets | 2 | 0.050630 | 0.056740 | 0.048594 | 0.029008 |
| Windows | 1 | 0.011887 | 0.043772 | 0.013640 | 0.014381 |
| Wide scans | 4 | 0.202061 | 0.000714 | 0.000446 | 0.291540 |
| TPC-H | 22 | 1.569636 | 2.812564 | 2.033357 | 1.408593 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.272492 | 0.750494 | 0.536806 | 0.503403 |
| Filters | 10 | 0.141847 | 0.301780 | 0.165628 | 0.089494 |
| Grouping | 25 | 0.838212 | 1.304403 | 1.116862 | 0.811065 |
| Distinct | 5 | 0.063910 | 0.096200 | 0.063318 | 0.042206 |
| Top-K | 9 | 0.334743 | 0.634757 | 0.863292 | 0.329002 |
| Joins | 24 | 0.858691 | 1.662728 | 0.991315 | 0.806947 |
| Sets | 2 | 0.052188 | 0.059760 | 0.049998 | 0.030868 |
| Windows | 1 | 0.012648 | 0.045281 | 0.014290 | 0.015067 |
| Wide scans | 4 | 0.269633 | 0.082055 | 0.066098 | 0.356392 |
| TPC-H | 22 | 1.690344 | 2.956932 | 2.152048 | 1.519090 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.017249 | 0.017751 | 0.017632 | 0.017327 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.181176 | 0.186293 | 0.185404 | 0.182468 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000896 | 0.000897 | 0.000897 | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.199321 | 0.204941 | 0.203933 | 0.200704 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041330 | 0.043585 | 0.041863 | 0.041419 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.796196 | 6.892442 | 5.214916 | 3.760562 | — | — | — |
| Other work inside `collect()` | 0.139508 | 0.265364 | 0.126279 | 0.120277 | — | — | — |
| Public `collect()` | 3.935703 | 7.157806 | 5.341195 | 3.880840 | 2.318495 | — | — |
| Arrow export | 0.276026 | 0.277488 | 0.284497 | 0.289122 | 0.214507 | — | — |
| Execution through Arrow | 4.211730 | 7.435294 | 5.625692 | 4.169961 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.253060 | 7.478879 | 5.667555 | 4.211380 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.452381 | 7.683820 | 5.871488 | 4.412084 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017249 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.181176 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.199321 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041330 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.796196 | — | — | — |
| Other work inside `collect()` | 0.139508 | — | — | — |
| Public `collect()` | 3.935703 | 2.318495 | — | — |
| Arrow export | 0.276026 | 0.214507 | — | — |
| Execution through Arrow | 4.211730 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.253060 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.452381 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.850498 | 0.332927 | 0.517571 | 26.4% |
| Direct joins, outer joins and fanout | 22 | 0.784856 | 0.429731 | 0.355125 | 18.1% |
| Repeated inputs and subqueries | 9 | 0.488852 | 0.192092 | 0.296760 | 15.1% |
| Grouping and DISTINCT | 30 | 0.919195 | 0.638792 | 0.280403 | 14.3% |
| Lookups and filters | 19 | 0.414338 | 0.158682 | 0.255656 | 13.0% |
| Decimal and conditional reductions | 2 | 0.126110 | 0.032820 | 0.093291 | 4.8% |
| Top-K | 9 | 0.334743 | 0.263112 | 0.071632 | 3.7% |
| Wide scans | 4 | 0.269633 | 0.204993 | 0.064640 | 3.3% |
| Sets | 2 | 0.052188 | 0.036130 | 0.016057 | 0.8% |
| Windows | 1 | 0.012648 | 0.004359 | 0.008288 | 0.4% |
| **All common answers** | 109 | 4.253060 | 2.293637 | 1.959423 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.69% | 0.004006 | 1.392989 | 0.045317 | 0.001824 | 1.444137 |
| Joins | 24 | 21.34% | 0.003449 | 0.809965 | 0.043670 | 0.001607 | 0.858691 |
| Grouping | 24 | 18.92% | 0.008380 | 0.718283 | 0.015387 | 0.060723 | 0.802772 |
| Top-K | 9 | 8.60% | 0.001149 | 0.326504 | 0.006331 | 0.000759 | 0.334743 |
| Wide scans | 4 | 5.32% | 0.005698 | 0.202061 | 0.005981 | 0.055893 | 0.269633 |
| Filters | 10 | 3.52% | 0.001753 | 0.133661 | 0.005762 | 0.000670 | 0.141847 |
| Lookups | 9 | 2.37% | 0.015684 | 0.090138 | 0.012625 | 0.154046 | 0.272492 |
| Distinct | 5 | 1.58% | 0.000777 | 0.060078 | 0.002728 | 0.000327 | 0.063910 |
| Sets | 2 | 1.33% | 0.000288 | 0.050630 | 0.001152 | 0.000117 | 0.052188 |
| Windows | 1 | 0.31% | 0.000146 | 0.011887 | 0.000554 | 0.000060 | 0.012648 |
| **All common answers** | 109 | 100.00% | 0.041330 | 3.796196 | 0.139508 | 0.276026 | 4.253060 |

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
| Standard (80) | 2.446469 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.444137 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.362454 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.444137 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.858691 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.802772 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 0.334743 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.272492 | 0.194148 | 0.226643 | 0.143170 |
| Wide scans (4) | 0.269633 | 0.245560 | 0.386887 | 0.254965 |
| Filters (10) | 0.141847 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063910 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052188 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012648 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.444137 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.908125 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.607732 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.444090 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.362454 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.268581 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217942 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.534707 | 0.193044 |
| Including session setup | 4.511398 | 4.734027 | 0.222629 |

**Drop** on the SQL-through-Arrow total.
