## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014672 | 0.014528 | 0.014573 | 0.015379 |
| Context creation | 0.156446 | 0.156379 | 0.156677 | 0.161855 |
| Registration | 0.000890 | 0.000901 | 0.000896 | 0.001137 |
| Session setup | 0.172008 | 0.171808 | 0.172145 | 0.178371 |
| SQL declaration | 0.043541 | 0.045232 | 0.042796 | 0.046329 |
| Engine execution | 4.026145 | 6.941303 | 5.471307 | 3.808088 |
| Other work inside `collect()` | 0.085072 | 0.206753 | 0.075378 | 0.077418 |
| Public `collect()` | 4.111217 | 7.148055 | 5.546685 | 3.885506 |
| Arrow export | 0.273373 | 0.271243 | 0.270641 | 0.290206 |
| Execution through Arrow | 4.384590 | 7.419299 | 5.817326 | 4.175712 |
| **SQL through Arrow** | 4.428131 | 7.464531 | 5.860122 | 4.222040 |
| **With session setup** | 4.600139 | 7.636339 | 6.032268 | 4.400412 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077341 | 0.478565 | 0.319651 | 0.262182 |
| Filters | 10 | 0.131130 | 0.265987 | 0.159341 | 0.083737 |
| Grouping | 25 | 0.732206 | 1.163454 | 1.037454 | 0.718685 |
| Distinct | 5 | 0.058667 | 0.088378 | 0.061662 | 0.040446 |
| Top-K | 9 | 0.317164 | 0.574078 | 0.810508 | 0.345718 |
| Joins | 24 | 0.825251 | 1.544882 | 1.025328 | 0.802049 |
| Sets | 2 | 0.050704 | 0.057288 | 0.048484 | 0.030936 |
| Windows | 1 | 0.011962 | 0.043260 | 0.013675 | 0.015172 |
| Wide scans | 4 | 0.297656 | 0.000739 | 0.000421 | 0.207880 |
| TPC-H | 22 | 1.524063 | 2.724672 | 1.994782 | 1.301284 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234570 | 0.651690 | 0.475385 | 0.424886 |
| Filters | 10 | 0.138809 | 0.281071 | 0.166184 | 0.090503 |
| Grouping | 25 | 0.802431 | 1.251093 | 1.103527 | 0.792112 |
| Distinct | 5 | 0.062159 | 0.095595 | 0.064753 | 0.043704 |
| Top-K | 9 | 0.325233 | 0.599162 | 0.817282 | 0.352244 |
| Joins | 24 | 0.844572 | 1.580820 | 1.042658 | 0.821418 |
| Sets | 2 | 0.052282 | 0.060311 | 0.049820 | 0.032939 |
| Windows | 1 | 0.012718 | 0.044744 | 0.014345 | 0.015938 |
| Wide scans | 4 | 0.351558 | 0.066882 | 0.052292 | 0.265131 |
| TPC-H | 22 | 1.603800 | 2.833163 | 2.073874 | 1.383166 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014672 | 0.014528 | 0.014573 | 0.015379 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156446 | 0.156379 | 0.156677 | 0.161855 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000890 | 0.000901 | 0.000896 | 0.001137 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172008 | 0.171808 | 0.172145 | 0.178371 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038539 | 0.040269 | 0.038050 | 0.041273 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.819761 | 6.637389 | 5.195681 | 3.588042 | — | — | — |
| Other work inside `collect()` | 0.081909 | 0.201295 | 0.072370 | 0.073926 | — | — | — |
| Public `collect()` | 3.901670 | 6.838684 | 5.268051 | 3.661967 | 2.318495 | — | — |
| Arrow export | 0.226058 | 0.225056 | 0.222950 | 0.240706 | 0.214507 | — | — |
| Execution through Arrow | 4.127728 | 7.063740 | 5.491002 | 3.902673 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.166266 | 7.104009 | 5.529052 | 3.943946 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.338274 | 7.275817 | 5.701197 | 4.122317 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014672 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156446 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000890 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172008 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038539 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.819761 | — | — | — |
| Other work inside `collect()` | 0.081909 | — | — | — |
| Public `collect()` | 3.901670 | 2.318495 | — | — |
| Arrow export | 0.226058 | 0.214507 | — | — |
| Execution through Arrow | 4.127728 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.166266 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.338274 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.855319 | 0.332927 | 0.522393 | 27.9% |
| Direct joins, outer joins and fanout | 22 | 0.736899 | 0.429731 | 0.307168 | 16.4% |
| Repeated inputs and subqueries | 9 | 0.456597 | 0.192092 | 0.264505 | 14.1% |
| Grouping and DISTINCT | 30 | 0.877135 | 0.638792 | 0.238343 | 12.7% |
| Lookups and filters | 19 | 0.373379 | 0.158682 | 0.214697 | 11.5% |
| Wide scans | 4 | 0.351558 | 0.204993 | 0.146565 | 7.8% |
| Decimal and conditional reductions | 2 | 0.125147 | 0.032820 | 0.092328 | 4.9% |
| Top-K | 9 | 0.325233 | 0.263112 | 0.062121 | 3.3% |
| Sets | 2 | 0.052282 | 0.036130 | 0.016151 | 0.9% |
| Windows | 1 | 0.012718 | 0.004359 | 0.008359 | 0.4% |
| **All common answers** | 109 | 4.166266 | 2.293637 | 1.872629 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.39% | 0.003969 | 1.351853 | 0.019225 | 0.001822 | 1.376869 |
| Joins | 24 | 21.60% | 0.003363 | 0.825251 | 0.014434 | 0.001524 | 0.844572 |
| Grouping | 24 | 18.27% | 0.007784 | 0.698033 | 0.014741 | 0.046940 | 0.767497 |
| Top-K | 9 | 8.30% | 0.001111 | 0.317164 | 0.006197 | 0.000761 | 0.325233 |
| Wide scans | 4 | 7.79% | 0.005100 | 0.297656 | 0.005603 | 0.043199 | 0.351558 |
| Filters | 10 | 3.43% | 0.001503 | 0.131130 | 0.005556 | 0.000620 | 0.138809 |
| Lookups | 9 | 2.02% | 0.014667 | 0.077341 | 0.011849 | 0.130713 | 0.234570 |
| Distinct | 5 | 1.54% | 0.000626 | 0.058667 | 0.002571 | 0.000295 | 0.062159 |
| Sets | 2 | 1.33% | 0.000271 | 0.050704 | 0.001181 | 0.000126 | 0.052282 |
| Windows | 1 | 0.31% | 0.000146 | 0.011962 | 0.000552 | 0.000058 | 0.012718 |
| **All common answers** | 109 | 100.00% | 0.038539 | 3.819761 | 0.081909 | 0.226058 | 4.166266 |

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
| Standard (80) | 2.461340 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.376869 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.328057 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.376869 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.844572 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.767497 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.351558 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.325233 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234570 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138809 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062159 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052282 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012718 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.376869 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.853917 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.611482 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.519663 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.328057 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.265109 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.211169 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.461359 | 4.428131 | -0.033228 |
| Including session setup | 4.633871 | 4.600139 | -0.033732 |

**Retain** on the SQL-through-Arrow total.
