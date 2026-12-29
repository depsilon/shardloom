## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015043 | 0.014512 | 0.014608 | 0.014765 |
| Context creation | 0.158504 | 0.156417 | 0.155867 | 0.157770 |
| Registration | 0.000907 | 0.000898 | 0.000893 | 0.000917 |
| Session setup | 0.174454 | 0.171827 | 0.171368 | 0.173452 |
| SQL declaration | 0.043220 | 0.044406 | 0.043251 | 0.043256 |
| Engine execution | 4.702479 | 8.198191 | 6.582601 | 4.108392 |
| Other work inside `collect()` | 0.083932 | 0.205739 | 0.073811 | 0.068453 |
| Public `collect()` | 4.786411 | 8.403930 | 6.656412 | 4.176845 |
| Arrow export | 0.276503 | 0.274865 | 0.271486 | 0.277322 |
| Execution through Arrow | 5.062914 | 8.678795 | 6.927898 | 4.454167 |
| **SQL through Arrow** | 5.106134 | 8.723201 | 6.971149 | 4.497422 |
| **With session setup** | 5.280588 | 8.895028 | 7.142517 | 4.670874 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.075928 | 0.480881 | 0.316986 | 0.197266 |
| Filters | 10 | 0.130190 | 0.267721 | 0.158694 | 0.082461 |
| Grouping | 25 | 0.719994 | 1.175741 | 1.031082 | 0.684160 |
| Distinct | 5 | 0.056760 | 0.088339 | 0.061339 | 0.038189 |
| Top-K | 9 | 0.312271 | 0.587865 | 0.813831 | 0.304602 |
| Joins | 24 | 0.920529 | 2.121562 | 1.119092 | 0.819466 |
| Sets | 2 | 0.049797 | 0.056913 | 0.048840 | 0.029315 |
| Windows | 1 | 0.012606 | 0.043019 | 0.013675 | 0.014234 |
| Wide scans | 4 | 0.300050 | 0.000706 | 0.449913 | 0.130787 |
| TPC-H | 22 | 2.124354 | 3.375444 | 2.569149 | 1.807912 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235489 | 0.653960 | 0.470144 | 0.357624 |
| Filters | 10 | 0.137758 | 0.282769 | 0.165368 | 0.088895 |
| Grouping | 25 | 0.789879 | 1.263178 | 1.099445 | 0.749822 |
| Distinct | 5 | 0.060209 | 0.095542 | 0.064363 | 0.041152 |
| Top-K | 9 | 0.320306 | 0.612970 | 0.820535 | 0.310604 |
| Joins | 24 | 0.939679 | 2.157580 | 1.136085 | 0.835736 |
| Sets | 2 | 0.051277 | 0.059864 | 0.050174 | 0.031167 |
| Windows | 1 | 0.013365 | 0.044489 | 0.014327 | 0.014870 |
| Wide scans | 4 | 0.353564 | 0.066946 | 0.502439 | 0.182314 |
| TPC-H | 22 | 2.204608 | 3.485902 | 2.648268 | 1.885239 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015043 | 0.014512 | 0.014608 | 0.014765 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158504 | 0.156417 | 0.155867 | 0.157770 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000907 | 0.000898 | 0.000893 | 0.000917 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174454 | 0.171827 | 0.171368 | 0.173452 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038187 | 0.039631 | 0.038359 | 0.038184 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.314151 | 7.669268 | 6.121498 | 3.748599 | — | — | — |
| Other work inside `collect()` | 0.080727 | 0.200314 | 0.070917 | 0.065538 | — | — | — |
| Public `collect()` | 4.394878 | 7.869582 | 6.192415 | 3.814137 | 2.318495 | — | — |
| Arrow export | 0.228755 | 0.225650 | 0.223379 | 0.229330 | 0.214507 | — | — |
| Execution through Arrow | 4.623633 | 8.095232 | 6.415794 | 4.043468 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.661819 | 8.134863 | 6.454153 | 4.081651 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.836273 | 8.306690 | 6.625522 | 4.255103 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015043 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158504 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174454 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038187 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.314151 | — | — | — |
| Other work inside `collect()` | 0.080727 | — | — | — |
| Public `collect()` | 4.394878 | 2.318495 | — | — |
| Arrow export | 0.228755 | 0.214507 | — | — |
| Execution through Arrow | 4.623633 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.661819 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.836273 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.203758 | 0.332927 | 0.870832 | 36.8% |
| Repeated inputs and subqueries | 9 | 0.529662 | 0.192092 | 0.337570 | 14.3% |
| Direct joins, outer joins and fanout | 22 | 0.744539 | 0.429731 | 0.314808 | 13.3% |
| Grouping and DISTINCT | 30 | 0.864517 | 0.638792 | 0.225725 | 9.5% |
| Lookups and filters | 19 | 0.373246 | 0.158682 | 0.214564 | 9.1% |
| Decimal and conditional reductions | 2 | 0.207583 | 0.032820 | 0.174764 | 7.4% |
| Wide scans | 4 | 0.353564 | 0.204993 | 0.148571 | 6.3% |
| Top-K | 9 | 0.320306 | 0.263112 | 0.057195 | 2.4% |
| Sets | 2 | 0.051277 | 0.036130 | 0.015147 | 0.6% |
| Windows | 1 | 0.013365 | 0.004359 | 0.009006 | 0.4% |
| **All common answers** | 109 | 4.661819 | 2.293637 | 2.368182 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 41.01% | 0.003975 | 1.769239 | 0.019193 | 0.001804 | 1.794212 |
| Joins | 24 | 21.34% | 0.003325 | 0.920529 | 0.014342 | 0.001483 | 0.939679 |
| Grouping | 24 | 15.92% | 0.007616 | 0.686780 | 0.014414 | 0.047150 | 0.755960 |
| Top-K | 9 | 7.24% | 0.001145 | 0.312271 | 0.006152 | 0.000738 | 0.320306 |
| Wide scans | 4 | 6.96% | 0.004985 | 0.300050 | 0.005427 | 0.043102 | 0.353564 |
| Filters | 10 | 3.02% | 0.001471 | 0.130190 | 0.005478 | 0.000619 | 0.137758 |
| Lookups | 9 | 1.76% | 0.014652 | 0.075928 | 0.011520 | 0.133388 | 0.235489 |
| Distinct | 5 | 1.32% | 0.000619 | 0.056760 | 0.002541 | 0.000289 | 0.060209 |
| Sets | 2 | 1.15% | 0.000253 | 0.049797 | 0.001105 | 0.000121 | 0.051277 |
| Windows | 1 | 0.29% | 0.000145 | 0.012606 | 0.000553 | 0.000061 | 0.013365 |
| **All common answers** | 109 | 100.00% | 0.038187 | 4.314151 | 0.080727 | 0.228755 | 4.661819 |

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
| Standard (80) | 2.549629 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.794212 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.317978 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.794212 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.939679 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.755960 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353564 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.320306 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235489 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137758 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060209 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051277 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013365 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.794212 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.847032 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.713196 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.519246 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.317978 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.257764 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.212392 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.060688 | 5.106134 | 0.045446 |
| Including session setup | 5.235614 | 5.280588 | 0.044974 |

**Drop** on the SQL-through-Arrow total.
