## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014957 | 0.014592 | 0.014798 | 0.014791 |
| Context creation | 0.161637 | 0.157182 | 0.159847 | 0.158194 |
| Registration | 0.000934 | 0.000890 | 0.000910 | 0.000903 |
| Session setup | 0.177528 | 0.172663 | 0.175556 | 0.173888 |
| SQL declaration | 0.043796 | 0.044527 | 0.042980 | 0.043409 |
| Engine execution | 4.731713 | 8.195238 | 6.623311 | 4.122509 |
| Other work inside `collect()` | 0.084567 | 0.205074 | 0.074293 | 0.069333 |
| Public `collect()` | 4.816280 | 8.400312 | 6.697604 | 4.191842 |
| Arrow export | 0.280824 | 0.275182 | 0.280615 | 0.287180 |
| Execution through Arrow | 5.097104 | 8.675493 | 6.978219 | 4.479022 |
| **SQL through Arrow** | 5.140900 | 8.720021 | 7.021198 | 4.522431 |
| **With session setup** | 5.318428 | 8.892684 | 7.196754 | 4.696320 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077536 | 0.486415 | 0.321102 | 0.197358 |
| Filters | 10 | 0.130227 | 0.270785 | 0.160118 | 0.082795 |
| Grouping | 25 | 0.723460 | 1.163263 | 1.029212 | 0.681046 |
| Distinct | 5 | 0.056955 | 0.088464 | 0.062138 | 0.037969 |
| Top-K | 9 | 0.315298 | 0.585564 | 0.808766 | 0.305072 |
| Joins | 24 | 0.923322 | 2.122176 | 1.114865 | 0.820121 |
| Sets | 2 | 0.050758 | 0.057877 | 0.048011 | 0.029083 |
| Windows | 1 | 0.011898 | 0.042679 | 0.013664 | 0.014436 |
| Wide scans | 4 | 0.299429 | 0.000715 | 0.454417 | 0.135905 |
| TPC-H | 22 | 2.142831 | 3.377301 | 2.611018 | 1.818725 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237246 | 0.660799 | 0.477467 | 0.362879 |
| Filters | 10 | 0.137770 | 0.285745 | 0.166815 | 0.089462 |
| Grouping | 25 | 0.797599 | 1.249456 | 1.099278 | 0.751024 |
| Distinct | 5 | 0.060345 | 0.095503 | 0.065192 | 0.040884 |
| Top-K | 9 | 0.323326 | 0.610514 | 0.815522 | 0.311055 |
| Joins | 24 | 0.942433 | 2.158013 | 1.131923 | 0.836719 |
| Sets | 2 | 0.052252 | 0.060745 | 0.049345 | 0.030977 |
| Windows | 1 | 0.012617 | 0.044118 | 0.014318 | 0.015113 |
| Wide scans | 4 | 0.352718 | 0.067466 | 0.507032 | 0.187199 |
| TPC-H | 22 | 2.224594 | 3.487661 | 2.694307 | 1.897119 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014957 | 0.014592 | 0.014798 | 0.014791 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161637 | 0.157182 | 0.159847 | 0.158194 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000934 | 0.000890 | 0.000910 | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177528 | 0.172663 | 0.175556 | 0.173888 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038599 | 0.039671 | 0.038264 | 0.038335 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.329948 | 7.670389 | 6.148431 | 3.743816 | — | — | — |
| Other work inside `collect()` | 0.081317 | 0.199685 | 0.071388 | 0.066404 | — | — | — |
| Public `collect()` | 4.411266 | 7.870073 | 6.219820 | 3.810220 | 2.318495 | — | — |
| Arrow export | 0.231943 | 0.226632 | 0.228252 | 0.238296 | 0.214507 | — | — |
| Execution through Arrow | 4.643209 | 8.096706 | 6.448071 | 4.048516 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.681808 | 8.136377 | 6.486335 | 4.086851 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.859336 | 8.309040 | 6.661891 | 4.260739 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014957 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161637 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000934 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177528 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038599 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.329948 | — | — | — |
| Other work inside `collect()` | 0.081317 | — | — | — |
| Public `collect()` | 4.411266 | 2.318495 | — | — |
| Arrow export | 0.231943 | 0.214507 | — | — |
| Execution through Arrow | 4.643209 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.681808 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.859336 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.208866 | 0.332927 | 0.875940 | 36.7% |
| Repeated inputs and subqueries | 9 | 0.531645 | 0.192092 | 0.339553 | 14.2% |
| Direct joins, outer joins and fanout | 22 | 0.744262 | 0.429731 | 0.314531 | 13.2% |
| Grouping and DISTINCT | 30 | 0.871424 | 0.638792 | 0.232632 | 9.7% |
| Lookups and filters | 19 | 0.375016 | 0.158682 | 0.216334 | 9.1% |
| Decimal and conditional reductions | 2 | 0.209680 | 0.032820 | 0.176861 | 7.4% |
| Wide scans | 4 | 0.352718 | 0.204993 | 0.147725 | 6.2% |
| Top-K | 9 | 0.323326 | 0.263112 | 0.060214 | 2.5% |
| Sets | 2 | 0.052252 | 0.036130 | 0.016122 | 0.7% |
| Windows | 1 | 0.012617 | 0.004359 | 0.008258 | 0.3% |
| **All common answers** | 109 | 4.681808 | 2.293637 | 2.388170 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.99% | 0.003985 | 1.774985 | 0.019282 | 0.001854 | 1.800107 |
| Joins | 24 | 21.32% | 0.003330 | 0.923322 | 0.014284 | 0.001497 | 0.942433 |
| Grouping | 24 | 15.92% | 0.008100 | 0.689540 | 0.014765 | 0.050588 | 0.762993 |
| Top-K | 9 | 7.28% | 0.001108 | 0.315298 | 0.006174 | 0.000746 | 0.323326 |
| Wide scans | 4 | 6.92% | 0.005203 | 0.299429 | 0.005471 | 0.042616 | 0.352718 |
| Filters | 10 | 3.01% | 0.001462 | 0.130227 | 0.005469 | 0.000613 | 0.137770 |
| Lookups | 9 | 1.79% | 0.014411 | 0.077536 | 0.011727 | 0.133572 | 0.237246 |
| Distinct | 5 | 1.32% | 0.000586 | 0.056955 | 0.002508 | 0.000296 | 0.060345 |
| Sets | 2 | 1.17% | 0.000266 | 0.050758 | 0.001113 | 0.000115 | 0.052252 |
| Windows | 1 | 0.27% | 0.000148 | 0.011898 | 0.000523 | 0.000048 | 0.012617 |
| **All common answers** | 109 | 100.00% | 0.038599 | 4.329948 | 0.081317 | 0.231943 | 4.681808 |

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
| Standard (80) | 2.558109 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.800107 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.323592 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.800107 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.942433 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.762993 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.352718 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.323326 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237246 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137770 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060345 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052252 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012617 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.800107 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.844892 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.716262 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.520559 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.323592 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.264024 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.212372 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.060688 | 5.140900 | 0.080212 |
| Including session setup | 5.235614 | 5.318428 | 0.082814 |

**Drop** on the SQL-through-Arrow total.
