## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.016487 | 0.014893 | 0.015353 | 0.015716 |
| Context creation | 0.172089 | 0.160531 | 0.169093 | 0.170766 |
| Registration | 0.000992 | 0.000933 | 0.000936 | 0.000955 |
| Session setup | 0.189568 | 0.176357 | 0.185382 | 0.187437 |
| SQL declaration | 0.047204 | 0.045246 | 0.045457 | 0.045952 |
| Engine execution | 10.858917 | 18.926549 | 14.986128 | 10.231015 |
| Other work inside `collect()` | 0.090468 | 0.197371 | 0.072380 | 0.066733 |
| Public `collect()` | 10.949385 | 19.123920 | 15.058508 | 10.297747 |
| Arrow export | 0.292048 | 0.277625 | 0.292526 | 0.298218 |
| Execution through Arrow | 11.241433 | 19.401545 | 15.351034 | 10.595965 |
| **SQL through Arrow** | 11.288636 | 19.446791 | 15.396492 | 10.641917 |
| **With session setup** | 11.478205 | 19.623148 | 15.581873 | 10.829354 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.101401 | 0.560003 | 0.684691 | 0.277916 |
| Filters | 10 | 0.135683 | 0.246486 | 0.189400 | 0.089576 |
| Grouping | 25 | 1.199661 | 2.051933 | 1.724571 | 1.188083 |
| Distinct | 5 | 0.175256 | 0.190397 | 0.217196 | 0.163372 |
| Top-K | 9 | 0.594937 | 1.408648 | 1.841423 | 0.837108 |
| Joins | 24 | 1.375675 | 3.338571 | 1.944161 | 1.304626 |
| Sets | 2 | 0.153706 | 0.157931 | 0.142785 | 0.105204 |
| Windows | 1 | 0.041950 | 0.095624 | 0.044255 | 0.045393 |
| Wide scans | 4 | 0.677131 | 0.001119 | 0.784893 | 0.442679 |
| TPC-H | 22 | 6.403516 | 10.875837 | 7.412752 | 5.777057 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.255792 | 0.729360 | 0.850488 | 0.445167 |
| Filters | 10 | 0.143390 | 0.261364 | 0.196750 | 0.096424 |
| Grouping | 25 | 1.275523 | 2.136931 | 1.792093 | 1.257396 |
| Distinct | 5 | 0.178972 | 0.198061 | 0.220662 | 0.166649 |
| Top-K | 9 | 0.603664 | 1.432600 | 1.848534 | 0.843692 |
| Joins | 24 | 1.396032 | 3.375842 | 1.962777 | 1.322302 |
| Sets | 2 | 0.155306 | 0.160754 | 0.144237 | 0.106658 |
| Windows | 1 | 0.042761 | 0.097061 | 0.044966 | 0.046099 |
| Wide scans | 4 | 0.733999 | 0.067008 | 0.840810 | 0.497831 |
| TPC-H | 22 | 6.503196 | 10.987810 | 7.495175 | 5.859698 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.016487 | 0.014893 | 0.015353 | 0.015716 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.172089 | 0.160531 | 0.169093 | 0.170766 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000992 | 0.000933 | 0.000936 | 0.000955 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.189568 | 0.176357 | 0.185382 | 0.187437 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041216 | 0.040364 | 0.040423 | 0.040901 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.162433 | 18.172392 | 14.249819 | 9.592073 | — | — | — |
| Other work inside `collect()` | 0.087552 | 0.192835 | 0.070158 | 0.064775 | — | — | — |
| Public `collect()` | 10.249985 | 18.365227 | 14.319977 | 9.656848 | 2.318495 | — | — |
| Arrow export | 0.234496 | 0.227294 | 0.241485 | 0.245561 | 0.214507 | — | — |
| Execution through Arrow | 10.484481 | 18.592521 | 14.561462 | 9.902410 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.525696 | 18.632885 | 14.601885 | 9.943310 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.715265 | 18.809242 | 14.787266 | 10.130747 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.016487 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.172089 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000992 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.189568 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041216 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.162433 | — | — | — |
| Other work inside `collect()` | 0.087552 | — | — | — |
| Public `collect()` | 10.249985 | 2.318495 | — | — |
| Arrow export | 0.234496 | 0.214507 | — | — |
| Execution through Arrow | 10.484481 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.525696 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.715265 | 2.863094 | 3.470457 | 3.330499 |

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
| Repeated inputs and subqueries | 9 | 2.669242 | 0.192092 | 2.477150 | 30.1% |
| Selective joins and late payloads | 11 | 2.706664 | 0.332927 | 2.373737 | 28.8% |
| Direct joins, outer joins and fanout | 22 | 1.404412 | 0.429731 | 0.974681 | 11.8% |
| Grouping and DISTINCT | 30 | 1.505097 | 0.638792 | 0.866305 | 10.5% |
| Wide scans | 4 | 0.733999 | 0.204993 | 0.529006 | 6.4% |
| Top-K | 9 | 0.603664 | 0.263112 | 0.340552 | 4.1% |
| Decimal and conditional reductions | 2 | 0.305369 | 0.032820 | 0.272549 | 3.3% |
| Lookups and filters | 19 | 0.399183 | 0.158682 | 0.240500 | 2.9% |
| Sets | 2 | 0.155306 | 0.036130 | 0.119176 | 1.4% |
| Windows | 1 | 0.042761 | 0.004359 | 0.038402 | 0.5% |
| **All common answers** | 109 | 10.525696 | 2.293637 | 8.232059 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 56.49% | 0.004406 | 5.741066 | 0.027608 | 0.001997 | 5.775077 |
| Joins | 24 | 13.54% | 0.003588 | 1.375675 | 0.015051 | 0.001717 | 1.396032 |
| Grouping | 24 | 11.47% | 0.008598 | 1.165627 | 0.014355 | 0.052122 | 1.240702 |
| Wide scans | 4 | 6.66% | 0.005397 | 0.677131 | 0.004767 | 0.046704 | 0.733999 |
| Top-K | 9 | 5.85% | 0.001342 | 0.594937 | 0.006558 | 0.000827 | 0.603664 |
| Distinct | 5 | 1.72% | 0.000651 | 0.175256 | 0.002707 | 0.000359 | 0.178972 |
| Sets | 2 | 1.51% | 0.000288 | 0.153706 | 0.001161 | 0.000151 | 0.155306 |
| Filters | 10 | 1.34% | 0.001544 | 0.135683 | 0.005511 | 0.000652 | 0.143390 |
| Lookups | 9 | 1.00% | 0.015242 | 0.101401 | 0.009248 | 0.129901 | 0.255792 |
| Windows | 1 | 0.41% | 0.000159 | 0.041950 | 0.000586 | 0.000066 | 0.042761 |
| **All common answers** | 109 | 100.00% | 0.041216 | 10.162433 | 0.087552 | 0.234496 | 10.525696 |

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
| TPC-H (21) | 5.775077 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.218875 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.531744 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.775077 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.396032 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.240702 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.733999 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.603664 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.255792 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.178972 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.155306 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.143390 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042761 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.775077 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.340623 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.109413 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 1.069019 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.531744 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.366820 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.333000 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 11.157397 | 11.288636 | 0.131239 |
| Including session setup | 11.343067 | 11.478205 | 0.135138 |

**Drop** on the SQL-through-Arrow total.
