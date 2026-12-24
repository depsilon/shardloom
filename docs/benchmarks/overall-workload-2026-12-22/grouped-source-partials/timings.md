## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015462 | 0.015096 | 0.015204 | 0.016412 |
| Context creation | 0.170113 | 0.163522 | 0.157509 | 0.179201 |
| Registration | 0.001066 | 0.000923 | 0.000936 | 0.000989 |
| Session setup | 0.186641 | 0.179540 | 0.173649 | 0.196602 |
| SQL declaration | 0.045768 | 0.045496 | 0.043762 | 0.046579 |
| Engine execution | 10.520681 | 19.148429 | 15.103576 | 10.130994 |
| Other work inside `collect()` | 0.083460 | 0.199377 | 0.071851 | 0.076473 |
| Public `collect()` | 10.604141 | 19.347806 | 15.175427 | 10.207466 |
| Arrow export | 0.295877 | 0.284249 | 0.275570 | 0.305118 |
| Execution through Arrow | 10.900018 | 19.632055 | 15.450997 | 10.512585 |
| **SQL through Arrow** | 10.945786 | 19.677551 | 15.494759 | 10.559164 |
| **With session setup** | 11.132427 | 19.857092 | 15.668408 | 10.755766 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.106024 | 0.600050 | 0.662416 | 0.268421 |
| Filters | 10 | 0.152533 | 0.261586 | 0.184985 | 0.090525 |
| Grouping | 25 | 1.234911 | 2.120198 | 1.659912 | 1.231964 |
| Distinct | 5 | 0.170669 | 0.213698 | 0.199886 | 0.164980 |
| Top-K | 9 | 0.594893 | 1.429071 | 1.811009 | 0.850988 |
| Joins | 24 | 1.517552 | 3.598557 | 1.857481 | 1.328779 |
| Sets | 2 | 0.166019 | 0.162444 | 0.142190 | 0.096823 |
| Windows | 1 | 0.042914 | 0.094670 | 0.042981 | 0.044814 |
| Wide scans | 4 | 0.637581 | 0.001121 | 0.786963 | 0.469363 |
| TPC-H | 22 | 5.897583 | 10.667035 | 7.755752 | 5.584337 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.276621 | 0.775272 | 0.813114 | 0.420980 |
| Filters | 10 | 0.160808 | 0.277381 | 0.191894 | 0.097289 |
| Grouping | 25 | 1.305452 | 2.207784 | 1.725372 | 1.303428 |
| Distinct | 5 | 0.174437 | 0.221801 | 0.203070 | 0.168371 |
| Top-K | 9 | 0.603384 | 1.453059 | 1.817941 | 0.857394 |
| Joins | 24 | 1.539059 | 3.635707 | 1.874958 | 1.347431 |
| Sets | 2 | 0.167745 | 0.165358 | 0.143623 | 0.098290 |
| Windows | 1 | 0.043820 | 0.096088 | 0.043723 | 0.045588 |
| Wide scans | 4 | 0.696043 | 0.065948 | 0.841987 | 0.544328 |
| TPC-H | 22 | 5.978417 | 10.779153 | 7.839079 | 5.676064 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015462 | 0.015096 | 0.015204 | 0.016412 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.170113 | 0.163522 | 0.157509 | 0.179201 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.001066 | 0.000923 | 0.000936 | 0.000989 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.186641 | 0.179540 | 0.173649 | 0.196602 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040379 | 0.040682 | 0.038880 | 0.041374 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.901947 | 18.410491 | 14.403817 | 9.485587 | — | — | — |
| Other work inside `collect()` | 0.081172 | 0.194971 | 0.069838 | 0.072361 | — | — | — |
| Public `collect()` | 9.983119 | 18.605462 | 14.473655 | 9.557949 | 2.318495 | — | — |
| Arrow export | 0.247383 | 0.233945 | 0.225545 | 0.249391 | 0.214507 | — | — |
| Execution through Arrow | 10.230502 | 18.839406 | 14.699200 | 9.807339 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.270880 | 18.880088 | 14.738081 | 9.848713 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.457521 | 19.059629 | 14.911729 | 10.045316 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015462 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.170113 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.001066 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.186641 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040379 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.901947 | — | — | — |
| Other work inside `collect()` | 0.081172 | — | — | — |
| Public `collect()` | 9.983119 | 2.318495 | — | — |
| Arrow export | 0.247383 | 0.214507 | — | — |
| Execution through Arrow | 10.230502 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.270880 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.457521 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.629787 | 0.332927 | 2.296860 | 28.8% |
| Repeated inputs and subqueries | 9 | 2.354252 | 0.192092 | 2.162160 | 27.1% |
| Direct joins, outer joins and fanout | 22 | 1.499920 | 0.429731 | 1.070189 | 13.4% |
| Grouping and DISTINCT | 30 | 1.531684 | 0.638792 | 0.892892 | 11.2% |
| Wide scans | 4 | 0.696043 | 0.204993 | 0.491050 | 6.2% |
| Top-K | 9 | 0.603384 | 0.263112 | 0.340273 | 4.3% |
| Lookups and filters | 19 | 0.437429 | 0.158682 | 0.278747 | 3.5% |
| Decimal and conditional reductions | 2 | 0.306817 | 0.032820 | 0.273997 | 3.4% |
| Sets | 2 | 0.167745 | 0.036130 | 0.131615 | 1.6% |
| Windows | 1 | 0.043820 | 0.004359 | 0.039461 | 0.5% |
| **All common answers** | 109 | 10.270880 | 2.293637 | 7.977243 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 53.65% | 0.004045 | 5.312564 | 0.019551 | 0.001838 | 5.337998 |
| Joins | 24 | 15.33% | 0.003760 | 1.517552 | 0.015988 | 0.001759 | 1.539059 |
| Grouping | 24 | 12.13% | 0.007996 | 1.201197 | 0.014672 | 0.047101 | 1.270966 |
| Wide scans | 4 | 6.44% | 0.005409 | 0.637581 | 0.004725 | 0.048327 | 0.696043 |
| Top-K | 9 | 6.01% | 0.001260 | 0.594893 | 0.006444 | 0.000787 | 0.603384 |
| Distinct | 5 | 1.72% | 0.000675 | 0.170669 | 0.002738 | 0.000355 | 0.174437 |
| Sets | 2 | 1.68% | 0.000318 | 0.166019 | 0.001258 | 0.000150 | 0.167745 |
| Filters | 10 | 1.54% | 0.001739 | 0.152533 | 0.005840 | 0.000696 | 0.160808 |
| Lookups | 9 | 1.07% | 0.015009 | 0.106024 | 0.009302 | 0.146286 | 0.276621 |
| Windows | 1 | 0.43% | 0.000168 | 0.042914 | 0.000655 | 0.000083 | 0.043820 |
| **All common answers** | 109 | 100.00% | 0.040379 | 9.901947 | 0.081172 | 0.247383 | 10.270880 |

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
| TPC-H (21) | 5.337998 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.422873 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.510010 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.337998 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.539059 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.270966 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.696043 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.603384 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.276621 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.174437 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.167745 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.160808 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.043820 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.337998 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.386374 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.271596 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 1.013259 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.510010 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.380975 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.370669 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 10.555496 | 10.945786 | 0.390290 |
| Including session setup | 10.729893 | 11.132427 | 0.402534 |

**Drop** on the SQL-through-Arrow total.
