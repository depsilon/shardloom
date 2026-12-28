## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014803 | 0.014740 | 0.014615 | 0.014895 |
| Context creation | 0.159084 | 0.157717 | 0.156005 | 0.158558 |
| Registration | 0.000930 | 0.000900 | 0.000900 | 0.000912 |
| Session setup | 0.174818 | 0.173357 | 0.171520 | 0.174365 |
| SQL declaration | 0.043698 | 0.045116 | 0.043073 | 0.043303 |
| Engine execution | 5.484385 | 9.695882 | 7.678421 | 5.068589 |
| Other work inside `collect()` | 0.085127 | 0.201006 | 0.074975 | 0.069617 |
| Public `collect()` | 5.569512 | 9.896888 | 7.753396 | 5.138206 |
| Arrow export | 0.280404 | 0.275058 | 0.277017 | 0.281586 |
| Execution through Arrow | 5.849916 | 10.171946 | 8.030413 | 5.419792 |
| **SQL through Arrow** | 5.893614 | 10.217062 | 8.073486 | 5.463095 |
| **With session setup** | 6.068432 | 10.390419 | 8.245006 | 5.637460 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078246 | 0.465456 | 0.324195 | 0.207433 |
| Filters | 10 | 0.138780 | 0.252795 | 0.172889 | 0.092132 |
| Grouping | 25 | 0.730204 | 1.425093 | 1.088869 | 0.726437 |
| Distinct | 5 | 0.056901 | 0.125395 | 0.061145 | 0.038073 |
| Top-K | 9 | 0.327220 | 1.040271 | 0.963369 | 0.457429 |
| Joins | 24 | 1.273780 | 2.489493 | 1.537451 | 1.174740 |
| Sets | 2 | 0.049738 | 0.077674 | 0.049040 | 0.029210 |
| Windows | 1 | 0.012605 | 0.067971 | 0.013780 | 0.015081 |
| Wide scans | 4 | 0.512503 | 0.000731 | 0.707841 | 0.345834 |
| TPC-H | 22 | 2.304408 | 3.751003 | 2.759842 | 1.982220 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.236171 | 0.635560 | 0.476309 | 0.366420 |
| Filters | 10 | 0.146242 | 0.267670 | 0.179705 | 0.098603 |
| Grouping | 25 | 0.803802 | 1.513459 | 1.157048 | 0.793637 |
| Distinct | 5 | 0.060415 | 0.132383 | 0.064255 | 0.041000 |
| Top-K | 9 | 0.335319 | 1.063932 | 0.970135 | 0.463546 |
| Joins | 24 | 1.293068 | 2.525167 | 1.554810 | 1.191356 |
| Sets | 2 | 0.051257 | 0.080498 | 0.050368 | 0.031068 |
| Windows | 1 | 0.013362 | 0.069321 | 0.014431 | 0.015744 |
| Wide scans | 4 | 0.568847 | 0.066203 | 0.762841 | 0.400862 |
| TPC-H | 22 | 2.385131 | 3.862867 | 2.843584 | 2.060860 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014803 | 0.014740 | 0.014615 | 0.014895 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159084 | 0.157717 | 0.156005 | 0.158558 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000930 | 0.000900 | 0.000900 | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174818 | 0.173357 | 0.171520 | 0.174365 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038570 | 0.040261 | 0.038310 | 0.038234 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.101511 | 9.155035 | 7.206930 | 4.697735 | — | — | — |
| Other work inside `collect()` | 0.081931 | 0.195759 | 0.072070 | 0.066687 | — | — | — |
| Public `collect()` | 5.183441 | 9.350793 | 7.279000 | 4.764421 | 2.318495 | — | — |
| Arrow export | 0.232486 | 0.225460 | 0.224863 | 0.232550 | 0.214507 | — | — |
| Execution through Arrow | 5.415927 | 9.576254 | 7.503863 | 4.996971 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.454498 | 9.616515 | 7.542172 | 5.035206 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.629315 | 9.789872 | 7.713692 | 5.209571 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014803 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159084 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000930 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174818 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038570 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.101511 | — | — | — |
| Other work inside `collect()` | 0.081931 | — | — | — |
| Public `collect()` | 5.183441 | 2.318495 | — | — |
| Arrow export | 0.232486 | 0.214507 | — | — |
| Execution through Arrow | 5.415927 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.454498 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.629315 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.408995 | 0.332927 | 1.076069 | 34.0% |
| Direct joins, outer joins and fanout | 22 | 0.983179 | 0.429731 | 0.553448 | 17.5% |
| Repeated inputs and subqueries | 9 | 0.604853 | 0.192092 | 0.412761 | 13.1% |
| Wide scans | 4 | 0.568847 | 0.204993 | 0.363854 | 11.5% |
| Grouping and DISTINCT | 30 | 0.901544 | 0.638792 | 0.262752 | 8.3% |
| Lookups and filters | 19 | 0.382414 | 0.158682 | 0.223731 | 7.1% |
| Decimal and conditional reductions | 2 | 0.204729 | 0.032820 | 0.171909 | 5.4% |
| Top-K | 9 | 0.335319 | 0.263112 | 0.072207 | 2.3% |
| Sets | 2 | 0.051257 | 0.036130 | 0.015127 | 0.5% |
| Windows | 1 | 0.013362 | 0.004359 | 0.009003 | 0.3% |
| **All common answers** | 109 | 5.454498 | 2.293637 | 3.160860 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 38.30% | 0.003988 | 1.954034 | 0.019394 | 0.001850 | 1.979267 |
| Joins | 24 | 24.97% | 0.003385 | 1.273780 | 0.014401 | 0.001503 | 1.293068 |
| Grouping | 24 | 13.68% | 0.007944 | 0.697704 | 0.014754 | 0.050147 | 0.770550 |
| Wide scans | 4 | 10.05% | 0.005006 | 0.512503 | 0.005553 | 0.045785 | 0.568847 |
| Top-K | 9 | 6.41% | 0.001144 | 0.327220 | 0.006217 | 0.000738 | 0.335319 |
| Filters | 10 | 2.72% | 0.001437 | 0.138780 | 0.005403 | 0.000622 | 0.146242 |
| Lookups | 9 | 1.53% | 0.014620 | 0.078246 | 0.011941 | 0.131364 | 0.236171 |
| Distinct | 5 | 1.12% | 0.000626 | 0.056901 | 0.002582 | 0.000306 | 0.060415 |
| Sets | 2 | 0.97% | 0.000274 | 0.049738 | 0.001130 | 0.000116 | 0.051257 |
| Windows | 1 | 0.25% | 0.000145 | 0.012605 | 0.000557 | 0.000055 | 0.013362 |
| **All common answers** | 109 | 100.00% | 0.038570 | 5.101511 | 0.081931 | 0.232486 | 5.454498 |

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
| Standard (80) | 3.133334 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.979267 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.341897 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.979267 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.293068 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.770550 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.568847 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.335319 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.236171 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.146242 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060415 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051257 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013362 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.979267 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.038988 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.876296 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.744847 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.341897 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.255831 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217373 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.814554 | 5.893614 | 0.079060 |
| Including session setup | 5.989284 | 6.068432 | 0.079148 |

**Drop** on the SQL-through-Arrow total.
