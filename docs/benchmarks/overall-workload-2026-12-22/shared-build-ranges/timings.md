## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014360 | 0.014493 | 0.014729 | 0.014987 |
| Context creation | 0.156773 | 0.156416 | 0.156187 | 0.161479 |
| Registration | 0.000901 | 0.000895 | 0.000899 | 0.000913 |
| Session setup | 0.172034 | 0.171803 | 0.171814 | 0.177380 |
| SQL declaration | 0.043075 | 0.044744 | 0.043257 | 0.044261 |
| Engine execution | 6.962321 | 11.698929 | 10.183716 | 6.610524 |
| Other work inside `collect()` | 0.077348 | 0.192470 | 0.067834 | 0.063633 |
| Public `collect()` | 7.039669 | 11.891399 | 10.251550 | 6.674156 |
| Arrow export | 0.275301 | 0.276217 | 0.275654 | 0.283495 |
| Execution through Arrow | 7.314970 | 12.167616 | 10.527204 | 6.957651 |
| **SQL through Arrow** | 7.358045 | 12.212360 | 10.570460 | 7.001912 |
| **With session setup** | 7.530079 | 12.384163 | 10.742274 | 7.179292 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097461 | 0.543377 | 0.650444 | 0.266783 |
| Filters | 10 | 0.135228 | 0.243758 | 0.184973 | 0.087185 |
| Grouping | 25 | 1.190043 | 1.945156 | 1.636900 | 1.176295 |
| Distinct | 5 | 0.170219 | 0.183110 | 0.202344 | 0.153988 |
| Top-K | 9 | 0.431298 | 1.300854 | 1.318096 | 0.688217 |
| Joins | 24 | 1.336951 | 3.277025 | 1.833725 | 1.261530 |
| Sets | 2 | 0.145527 | 0.153111 | 0.139262 | 0.091500 |
| Windows | 1 | 0.038602 | 0.095066 | 0.042006 | 0.041013 |
| Wide scans | 4 | 0.604127 | 0.000726 | 0.774242 | 0.452323 |
| TPC-H | 22 | 2.812865 | 3.956748 | 3.401725 | 2.391688 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251822 | 0.711982 | 0.802799 | 0.419067 |
| Filters | 10 | 0.142612 | 0.258633 | 0.191738 | 0.093648 |
| Grouping | 25 | 1.257294 | 2.027867 | 1.701321 | 1.242109 |
| Distinct | 5 | 0.173726 | 0.190594 | 0.205445 | 0.156998 |
| Top-K | 9 | 0.439383 | 1.324306 | 1.324735 | 0.694285 |
| Joins | 24 | 1.355896 | 3.312616 | 1.850596 | 1.278022 |
| Sets | 2 | 0.147030 | 0.155912 | 0.140623 | 0.092894 |
| Windows | 1 | 0.039328 | 0.096418 | 0.042630 | 0.041658 |
| Wide scans | 4 | 0.659529 | 0.067534 | 0.828976 | 0.509650 |
| TPC-H | 22 | 2.891427 | 4.066500 | 3.481597 | 2.473581 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014360 | 0.014493 | 0.014729 | 0.014987 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156773 | 0.156416 | 0.156187 | 0.161479 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000901 | 0.000895 | 0.000899 | 0.000913 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172034 | 0.171803 | 0.171814 | 0.177380 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038231 | 0.039852 | 0.038442 | 0.039352 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.557777 | 11.172829 | 9.690324 | 6.193844 | — | — | — |
| Other work inside `collect()` | 0.075287 | 0.188194 | 0.065926 | 0.061736 | — | — | — |
| Public `collect()` | 6.633064 | 11.361023 | 9.756251 | 6.255581 | 2.318495 | — | — |
| Arrow export | 0.227384 | 0.226093 | 0.225797 | 0.230420 | 0.214507 | — | — |
| Execution through Arrow | 6.860449 | 11.587117 | 9.982048 | 6.486000 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.898680 | 11.626968 | 10.020490 | 6.525353 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.070714 | 11.798771 | 10.192304 | 6.702733 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014360 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156773 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000901 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172034 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038231 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.557777 | — | — | — |
| Other work inside `collect()` | 0.075287 | — | — | — |
| Public `collect()` | 6.633064 | 2.318495 | — | — |
| Arrow export | 0.227384 | 0.214507 | — | — |
| Execution through Arrow | 6.860449 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.898680 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.070714 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.613894 | 0.332927 | 1.280967 | 27.8% |
| Grouping and DISTINCT | 30 | 1.478929 | 0.638792 | 0.840137 | 18.2% |
| Repeated inputs and subqueries | 9 | 0.856581 | 0.192092 | 0.664489 | 14.4% |
| Direct joins, outer joins and fanout | 22 | 1.059024 | 0.429731 | 0.629293 | 13.7% |
| Wide scans | 4 | 0.659529 | 0.204993 | 0.454536 | 9.9% |
| Lookups and filters | 19 | 0.394434 | 0.158682 | 0.235751 | 5.1% |
| Decimal and conditional reductions | 2 | 0.210550 | 0.032820 | 0.177730 | 3.9% |
| Top-K | 9 | 0.439383 | 0.263112 | 0.176272 | 3.8% |
| Sets | 2 | 0.147030 | 0.036130 | 0.110900 | 2.4% |
| Windows | 1 | 0.039328 | 0.004359 | 0.034968 | 0.8% |
| **All common answers** | 109 | 6.898680 | 2.293637 | 4.605043 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.24% | 0.003951 | 2.442293 | 0.018819 | 0.001694 | 2.466757 |
| Joins | 24 | 20.39% | 0.003326 | 1.336951 | 0.014124 | 0.001495 | 1.355896 |
| Grouping | 24 | 17.63% | 0.007828 | 1.156071 | 0.013508 | 0.045191 | 1.222598 |
| Wide scans | 4 | 9.21% | 0.005040 | 0.604127 | 0.004474 | 0.045888 | 0.659529 |
| Top-K | 9 | 6.58% | 0.001167 | 0.431298 | 0.006183 | 0.000735 | 0.439383 |
| Distinct | 5 | 2.60% | 0.000636 | 0.170219 | 0.002574 | 0.000297 | 0.173726 |
| Sets | 2 | 2.22% | 0.000283 | 0.145527 | 0.001106 | 0.000115 | 0.147030 |
| Filters | 10 | 2.06% | 0.001441 | 0.135228 | 0.005340 | 0.000604 | 0.142612 |
| Lookups | 9 | 1.49% | 0.014420 | 0.097461 | 0.008631 | 0.131310 | 0.251822 |
| Windows | 1 | 0.59% | 0.000141 | 0.038602 | 0.000528 | 0.000057 | 0.039328 |
| **All common answers** | 109 | 100.00% | 0.038231 | 6.557777 | 0.075287 | 0.227384 | 6.898680 |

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
| Standard (80) | 3.940723 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.466757 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.491200 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.466757 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.355896 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.222598 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.659529 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.439383 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.251822 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.173726 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.147030 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142612 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039328 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.466757 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.323316 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.100282 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.837247 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.491200 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.356006 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.323871 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 7.583848 | 7.358045 | -0.225803 |
| Including session setup | 7.758559 | 7.530079 | -0.228480 |

**Retain** on the SQL-through-Arrow total.
