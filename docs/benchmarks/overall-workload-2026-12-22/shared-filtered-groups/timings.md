## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014735 | 0.014702 | 0.014824 | 0.014683 |
| Context creation | 0.157373 | 0.156054 | 0.156209 | 0.157418 |
| Registration | 0.000895 | 0.000889 | 0.000891 | 0.000907 |
| Session setup | 0.173003 | 0.171646 | 0.171923 | 0.173008 |
| SQL declaration | 0.042566 | 0.043813 | 0.042179 | 0.042260 |
| Engine execution | 8.118421 | 13.466065 | 12.466012 | 7.581794 |
| Other work inside `collect()` | 0.077533 | 0.193103 | 0.067425 | 0.061766 |
| Public `collect()` | 8.195954 | 13.659168 | 12.533437 | 7.643560 |
| Arrow export | 0.275024 | 0.267663 | 0.271994 | 0.271087 |
| Execution through Arrow | 8.470978 | 13.926831 | 12.805431 | 7.914647 |
| **SQL through Arrow** | 8.513543 | 13.970644 | 12.847610 | 7.956907 |
| **With session setup** | 8.686547 | 14.142290 | 13.019533 | 8.129915 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098870 | 0.552700 | 0.653096 | 0.261352 |
| Filters | 10 | 0.133405 | 0.243411 | 0.186049 | 0.088108 |
| Grouping | 25 | 1.172088 | 1.974339 | 1.647130 | 1.141453 |
| Distinct | 5 | 0.169196 | 0.183855 | 0.208183 | 0.154370 |
| Top-K | 9 | 0.558496 | 1.405100 | 1.792890 | 0.798212 |
| Joins | 24 | 1.338352 | 3.298195 | 1.846776 | 1.266755 |
| Sets | 2 | 0.147844 | 0.154798 | 0.137492 | 0.090786 |
| Windows | 1 | 0.041422 | 0.095332 | 0.041308 | 0.044019 |
| Wide scans | 4 | 0.596613 | 0.001058 | 0.774778 | 0.440522 |
| TPC-H | 22 | 3.862134 | 5.557277 | 5.178312 | 3.296217 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.252063 | 0.717525 | 0.801717 | 0.409544 |
| Filters | 10 | 0.140710 | 0.258137 | 0.192653 | 0.094528 |
| Grouping | 25 | 1.238779 | 2.056826 | 1.711596 | 1.205091 |
| Distinct | 5 | 0.172785 | 0.191202 | 0.211289 | 0.157314 |
| Top-K | 9 | 0.566279 | 1.428460 | 1.799535 | 0.804087 |
| Joins | 24 | 1.357529 | 3.333827 | 1.863462 | 1.283156 |
| Sets | 2 | 0.149307 | 0.157570 | 0.138816 | 0.092039 |
| Windows | 1 | 0.042183 | 0.096776 | 0.041909 | 0.044680 |
| Wide scans | 4 | 0.651739 | 0.064976 | 0.826954 | 0.493477 |
| TPC-H | 22 | 3.942170 | 5.665344 | 5.259679 | 3.372991 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014735 | 0.014702 | 0.014824 | 0.014683 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157373 | 0.156054 | 0.156209 | 0.157418 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000895 | 0.000889 | 0.000891 | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173003 | 0.171646 | 0.171923 | 0.173008 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037840 | 0.039184 | 0.037569 | 0.037260 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.713051 | 12.940743 | 11.970566 | 7.180100 | — | — | — |
| Other work inside `collect()` | 0.075471 | 0.188927 | 0.065542 | 0.059908 | — | — | — |
| Public `collect()` | 7.788522 | 13.129670 | 12.036108 | 7.240009 | 2.318495 | — | — |
| Arrow export | 0.225723 | 0.219686 | 0.220289 | 0.222261 | 0.214507 | — | — |
| Execution through Arrow | 8.014244 | 13.349356 | 12.256397 | 7.462270 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.052084 | 13.388540 | 12.293966 | 7.499530 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.225088 | 13.560185 | 12.465889 | 7.672538 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014735 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157373 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173003 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037840 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.713051 | — | — | — |
| Other work inside `collect()` | 0.075471 | — | — | — |
| Public `collect()` | 7.788522 | 2.318495 | — | — |
| Arrow export | 0.225723 | 0.214507 | — | — |
| Execution through Arrow | 8.014244 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.052084 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.225088 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.232984 | 0.332927 | 1.900058 | 33.0% |
| Repeated inputs and subqueries | 9 | 1.197461 | 0.192092 | 1.005369 | 17.5% |
| Grouping and DISTINCT | 30 | 1.460350 | 0.638792 | 0.821558 | 14.3% |
| Direct joins, outer joins and fanout | 22 | 1.062214 | 0.429731 | 0.632483 | 11.0% |
| Wide scans | 4 | 0.651739 | 0.204993 | 0.446746 | 7.8% |
| Top-K | 9 | 0.566279 | 0.263112 | 0.303167 | 5.3% |
| Decimal and conditional reductions | 2 | 0.296794 | 0.032820 | 0.263974 | 4.6% |
| Lookups and filters | 19 | 0.392772 | 0.158682 | 0.234090 | 4.1% |
| Sets | 2 | 0.149307 | 0.036130 | 0.113176 | 2.0% |
| Windows | 1 | 0.042183 | 0.004359 | 0.037824 | 0.7% |
| **All common answers** | 109 | 8.052084 | 2.293637 | 5.758447 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 45.24% | 0.003977 | 3.489722 | 0.018912 | 0.001772 | 3.514383 |
| Joins | 24 | 17.35% | 0.003365 | 1.338352 | 0.014310 | 0.001502 | 1.357529 |
| Grouping | 24 | 14.77% | 0.007547 | 1.139130 | 0.013594 | 0.044836 | 1.205107 |
| Wide scans | 4 | 7.74% | 0.004939 | 0.596613 | 0.004455 | 0.045733 | 0.651739 |
| Top-K | 9 | 7.24% | 0.001067 | 0.558496 | 0.005975 | 0.000741 | 0.566279 |
| Distinct | 5 | 2.19% | 0.000645 | 0.169196 | 0.002634 | 0.000310 | 0.172785 |
| Sets | 2 | 1.92% | 0.000277 | 0.147844 | 0.001061 | 0.000124 | 0.149307 |
| Filters | 10 | 1.73% | 0.001437 | 0.133405 | 0.005250 | 0.000616 | 0.140710 |
| Lookups | 9 | 1.28% | 0.014436 | 0.098870 | 0.008727 | 0.130030 | 0.252063 |
| Windows | 1 | 0.54% | 0.000149 | 0.041422 | 0.000553 | 0.000059 | 0.042183 |
| **All common answers** | 109 | 100.00% | 0.037840 | 7.713051 | 0.075471 | 0.225723 | 8.052084 |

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
| Standard (80) | 4.048073 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 3.514383 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.489629 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 3.514383 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.357529 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.205107 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.651739 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566279 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.252063 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172785 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149307 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.140710 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042183 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 3.514383 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.309641 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.100437 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.958932 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.489629 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.355558 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.323504 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 8.664197 | 8.513543 | -0.150654 |
| Including session setup | 8.837892 | 8.686547 | -0.151345 |

**Retain** on the SQL-through-Arrow total.
