## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014771 | 0.014720 | 0.014595 | 0.014563 |
| Context creation | 0.158400 | 0.155800 | 0.156160 | 0.158951 |
| Registration | 0.000926 | 0.000895 | 0.000901 | 0.000910 |
| Session setup | 0.174096 | 0.171415 | 0.171656 | 0.174425 |
| SQL declaration | 0.043613 | 0.044276 | 0.043135 | 0.043242 |
| Engine execution | 4.527859 | 7.872518 | 6.393968 | 3.880295 |
| Other work inside `collect()` | 0.084259 | 0.205727 | 0.074357 | 0.068745 |
| Public `collect()` | 4.612118 | 8.078245 | 6.468325 | 3.949040 |
| Arrow export | 0.272229 | 0.268627 | 0.270326 | 0.275801 |
| Execution through Arrow | 4.884347 | 8.346873 | 6.738651 | 4.224841 |
| **SQL through Arrow** | 4.927960 | 8.391149 | 6.781786 | 4.268083 |
| **With session setup** | 5.102056 | 8.562564 | 6.953442 | 4.442508 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077515 | 0.491074 | 0.322079 | 0.196043 |
| Filters | 10 | 0.129822 | 0.266948 | 0.159182 | 0.082514 |
| Grouping | 25 | 0.743822 | 1.162250 | 1.025717 | 0.680312 |
| Distinct | 5 | 0.059842 | 0.087552 | 0.061347 | 0.038994 |
| Top-K | 9 | 0.314456 | 0.583128 | 0.806746 | 0.300783 |
| Joins | 24 | 0.923837 | 2.108306 | 1.120022 | 0.819486 |
| Sets | 2 | 0.049809 | 0.057951 | 0.048516 | 0.029840 |
| Windows | 1 | 0.012244 | 0.043999 | 0.013677 | 0.014594 |
| Wide scans | 4 | 0.296921 | 0.000729 | 0.448072 | 0.133350 |
| TPC-H | 22 | 1.919593 | 3.070581 | 2.388610 | 1.584379 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234736 | 0.660381 | 0.474697 | 0.353537 |
| Filters | 10 | 0.137394 | 0.281962 | 0.165928 | 0.089032 |
| Grouping | 25 | 0.813964 | 1.248101 | 1.093635 | 0.747776 |
| Distinct | 5 | 0.063365 | 0.094721 | 0.064422 | 0.041901 |
| Top-K | 9 | 0.322520 | 0.607994 | 0.813490 | 0.306820 |
| Joins | 24 | 0.943115 | 2.144127 | 1.137129 | 0.835875 |
| Sets | 2 | 0.051301 | 0.060928 | 0.049844 | 0.031691 |
| Windows | 1 | 0.012961 | 0.045452 | 0.014346 | 0.015227 |
| Wide scans | 4 | 0.349975 | 0.067023 | 0.500800 | 0.185057 |
| TPC-H | 22 | 1.998628 | 3.180460 | 2.467495 | 1.661167 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014771 | 0.014720 | 0.014595 | 0.014563 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158400 | 0.155800 | 0.156160 | 0.158951 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000926 | 0.000895 | 0.000901 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174096 | 0.171415 | 0.171656 | 0.174425 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038650 | 0.039472 | 0.038234 | 0.038196 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.261380 | 7.465014 | 6.058241 | 3.631976 | — | — | — |
| Other work inside `collect()` | 0.081150 | 0.200300 | 0.071461 | 0.065869 | — | — | — |
| Public `collect()` | 4.342530 | 7.665313 | 6.129702 | 3.697845 | 2.318495 | — | — |
| Arrow export | 0.225419 | 0.220506 | 0.222662 | 0.228384 | 0.214507 | — | — |
| Execution through Arrow | 4.567949 | 7.885820 | 6.352364 | 3.926228 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.606599 | 7.925291 | 6.390598 | 3.964424 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.780695 | 8.096706 | 6.562254 | 4.138849 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014771 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158400 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000926 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174096 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038650 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.261380 | — | — | — |
| Other work inside `collect()` | 0.081150 | — | — | — |
| Public `collect()` | 4.342530 | 2.318495 | — | — |
| Arrow export | 0.225419 | 0.214507 | — | — |
| Execution through Arrow | 4.567949 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.606599 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.780695 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.186045 | 0.332927 | 0.853119 | 36.9% |
| Repeated inputs and subqueries | 9 | 0.515343 | 0.192092 | 0.323251 | 14.0% |
| Direct joins, outer joins and fanout | 22 | 0.746246 | 0.429731 | 0.316515 | 13.7% |
| Grouping and DISTINCT | 30 | 0.891741 | 0.638792 | 0.252950 | 10.9% |
| Lookups and filters | 19 | 0.372130 | 0.158682 | 0.213448 | 9.2% |
| Wide scans | 4 | 0.349975 | 0.204993 | 0.144982 | 6.3% |
| Decimal and conditional reductions | 2 | 0.158335 | 0.032820 | 0.125516 | 5.4% |
| Top-K | 9 | 0.322520 | 0.263112 | 0.059409 | 2.6% |
| Sets | 2 | 0.051301 | 0.036130 | 0.015171 | 0.7% |
| Windows | 1 | 0.012961 | 0.004359 | 0.008602 | 0.4% |
| **All common answers** | 109 | 4.606599 | 2.293637 | 2.312962 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.56% | 0.003966 | 1.685595 | 0.019064 | 0.001837 | 1.710462 |
| Joins | 24 | 21.68% | 0.003386 | 0.923837 | 0.014375 | 0.001516 | 0.943115 |
| Grouping | 24 | 16.69% | 0.007724 | 0.711341 | 0.014674 | 0.047030 | 0.780770 |
| Top-K | 9 | 7.38% | 0.001123 | 0.314456 | 0.006175 | 0.000767 | 0.322520 |
| Wide scans | 4 | 6.97% | 0.005049 | 0.296921 | 0.005457 | 0.042549 | 0.349975 |
| Filters | 10 | 3.05% | 0.001470 | 0.129822 | 0.005497 | 0.000605 | 0.137394 |
| Lookups | 9 | 1.82% | 0.014908 | 0.077515 | 0.011680 | 0.130634 | 0.234736 |
| Distinct | 5 | 1.40% | 0.000621 | 0.059842 | 0.002591 | 0.000312 | 0.063365 |
| Sets | 2 | 1.17% | 0.000269 | 0.049809 | 0.001107 | 0.000117 | 0.051301 |
| Windows | 1 | 0.29% | 0.000133 | 0.012244 | 0.000530 | 0.000053 | 0.012961 |
| **All common answers** | 109 | 100.00% | 0.038650 | 4.261380 | 0.081150 | 0.225419 | 4.606599 |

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
| Standard (80) | 2.575757 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.710462 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.320381 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.710462 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.943115 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.780770 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.349975 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.322520 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234736 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137394 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063365 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051301 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012961 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.710462 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.871558 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.717787 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.516528 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.320381 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.255875 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214008 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.981257 | 4.927960 | -0.053297 |
| Including session setup | 5.157880 | 5.102056 | -0.055824 |

**Retain** on the SQL-through-Arrow total.
