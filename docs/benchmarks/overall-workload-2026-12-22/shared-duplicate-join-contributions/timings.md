## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014572 | 0.014542 | 0.014578 | 0.014660 |
| Context creation | 0.156810 | 0.156247 | 0.156481 | 0.157013 |
| Registration | 0.000892 | 0.000903 | 0.000896 | 0.000902 |
| Session setup | 0.172274 | 0.171692 | 0.171955 | 0.172575 |
| SQL declaration | 0.043132 | 0.044718 | 0.043005 | 0.043159 |
| Engine execution | 4.180687 | 6.997642 | 5.631907 | 3.633436 |
| Other work inside `collect()` | 0.085019 | 0.206443 | 0.074806 | 0.069298 |
| Public `collect()` | 4.265707 | 7.204085 | 5.706713 | 3.702735 |
| Arrow export | 0.272881 | 0.267754 | 0.269886 | 0.276624 |
| Execution through Arrow | 4.538587 | 7.471839 | 5.976599 | 3.979359 |
| **SQL through Arrow** | 4.581720 | 7.516557 | 6.019604 | 4.022518 |
| **With session setup** | 4.753994 | 7.688249 | 6.191559 | 4.195093 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077161 | 0.489183 | 0.320583 | 0.206561 |
| Filters | 10 | 0.130289 | 0.268233 | 0.158625 | 0.080593 |
| Grouping | 25 | 0.726649 | 1.162653 | 1.031949 | 0.680562 |
| Distinct | 5 | 0.058617 | 0.089519 | 0.060956 | 0.038800 |
| Top-K | 9 | 0.314839 | 0.580014 | 0.808763 | 0.308259 |
| Joins | 24 | 0.862130 | 1.594082 | 1.078230 | 0.797538 |
| Sets | 2 | 0.050074 | 0.057422 | 0.048601 | 0.028816 |
| Windows | 1 | 0.012403 | 0.043523 | 0.013493 | 0.014231 |
| Wide scans | 4 | 0.297704 | 0.000725 | 0.000427 | 0.136213 |
| TPC-H | 22 | 1.650822 | 2.712288 | 2.110279 | 1.341864 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233836 | 0.659045 | 0.473825 | 0.366090 |
| Filters | 10 | 0.137914 | 0.283312 | 0.165337 | 0.087258 |
| Grouping | 25 | 0.797334 | 1.250875 | 1.099695 | 0.747557 |
| Distinct | 5 | 0.062043 | 0.096710 | 0.064000 | 0.041650 |
| Top-K | 9 | 0.322812 | 0.605073 | 0.815518 | 0.314305 |
| Joins | 24 | 0.881493 | 1.630143 | 1.095531 | 0.814052 |
| Sets | 2 | 0.051640 | 0.060380 | 0.049952 | 0.030652 |
| Windows | 1 | 0.013144 | 0.045022 | 0.014163 | 0.014895 |
| Wide scans | 4 | 0.350795 | 0.066824 | 0.052067 | 0.187684 |
| TPC-H | 22 | 1.730709 | 2.819174 | 2.189516 | 1.418377 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014572 | 0.014542 | 0.014578 | 0.014660 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156810 | 0.156247 | 0.156481 | 0.157013 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000892 | 0.000903 | 0.000896 | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172274 | 0.171692 | 0.171955 | 0.172575 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038284 | 0.039880 | 0.037952 | 0.038293 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.974807 | 6.694943 | 5.358158 | 3.441231 | — | — | — |
| Other work inside `collect()` | 0.081843 | 0.200950 | 0.071881 | 0.066405 | — | — | — |
| Public `collect()` | 4.056650 | 6.895893 | 5.430040 | 3.507636 | 2.318495 | — | — |
| Arrow export | 0.225629 | 0.222670 | 0.222108 | 0.229339 | 0.214507 | — | — |
| Execution through Arrow | 4.282279 | 7.118563 | 5.652148 | 3.736975 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.320563 | 7.158443 | 5.690100 | 3.775267 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.492838 | 7.330135 | 5.862054 | 3.947842 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014572 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156810 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000892 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172274 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038284 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.974807 | — | — | — |
| Other work inside `collect()` | 0.081843 | — | — | — |
| Public `collect()` | 4.056650 | 2.318495 | — | — |
| Arrow export | 0.225629 | 0.214507 | — | — |
| Execution through Arrow | 4.282279 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.320563 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.492838 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.986715 | 0.332927 | 0.653788 | 32.3% |
| Direct joins, outer joins and fanout | 22 | 0.731286 | 0.429731 | 0.301555 | 14.9% |
| Repeated inputs and subqueries | 9 | 0.460415 | 0.192092 | 0.268323 | 13.2% |
| Grouping and DISTINCT | 30 | 0.872970 | 0.638792 | 0.234178 | 11.6% |
| Lookups and filters | 19 | 0.371750 | 0.158682 | 0.213068 | 10.5% |
| Wide scans | 4 | 0.350795 | 0.204993 | 0.145802 | 7.2% |
| Decimal and conditional reductions | 2 | 0.159036 | 0.032820 | 0.126217 | 6.2% |
| Top-K | 9 | 0.322812 | 0.263112 | 0.059700 | 2.9% |
| Sets | 2 | 0.051640 | 0.036130 | 0.015510 | 0.8% |
| Windows | 1 | 0.013144 | 0.004359 | 0.008784 | 0.4% |
| **All common answers** | 109 | 4.320563 | 2.293637 | 2.026926 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.21% | 0.004025 | 1.478873 | 0.019461 | 0.001860 | 1.504219 |
| Joins | 24 | 21.69% | 0.003346 | 0.862130 | 0.014451 | 0.001566 | 0.881493 |
| Grouping | 24 | 17.43% | 0.007726 | 0.692718 | 0.014650 | 0.047574 | 0.762668 |
| Top-K | 9 | 7.92% | 0.001093 | 0.314839 | 0.006147 | 0.000733 | 0.322812 |
| Wide scans | 4 | 7.49% | 0.005099 | 0.297704 | 0.005570 | 0.042423 | 0.350795 |
| Filters | 10 | 3.28% | 0.001499 | 0.130289 | 0.005510 | 0.000616 | 0.137914 |
| Lookups | 9 | 1.94% | 0.014453 | 0.077161 | 0.011844 | 0.130378 | 0.233836 |
| Distinct | 5 | 1.47% | 0.000607 | 0.058617 | 0.002518 | 0.000301 | 0.062043 |
| Sets | 2 | 1.26% | 0.000293 | 0.050074 | 0.001149 | 0.000125 | 0.051640 |
| Windows | 1 | 0.31% | 0.000144 | 0.012403 | 0.000544 | 0.000053 | 0.013144 |
| **All common answers** | 109 | 100.00% | 0.038284 | 3.974807 | 0.081843 | 0.225629 | 4.320563 |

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
| Standard (80) | 2.491188 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.504219 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.325157 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.504219 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.881493 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.762668 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.350795 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.322812 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233836 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137914 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062043 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051640 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013144 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.504219 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.848071 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.649002 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.517881 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.325157 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262894 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213339 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.586783 | 4.581720 | -0.005064 |
| Including session setup | 4.758760 | 4.753994 | -0.004766 |

**Retain** on the SQL-through-Arrow total.
