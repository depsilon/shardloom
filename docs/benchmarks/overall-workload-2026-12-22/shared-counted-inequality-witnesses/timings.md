## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017692 | 0.017645 | 0.017678 | 0.017462 |
| Context creation | 0.185588 | 0.184642 | 0.182433 | 0.185197 |
| Registration | 0.000904 | 0.000898 | 0.000908 | 0.000901 |
| Session setup | 0.204184 | 0.203185 | 0.201019 | 0.203559 |
| SQL declaration | 0.047256 | 0.048804 | 0.046765 | 0.047575 |
| Engine execution | 4.138733 | 7.212035 | 5.490441 | 3.916056 |
| Other work inside `collect()` | 0.135743 | 0.265693 | 0.146670 | 0.128558 |
| Public `collect()` | 4.274477 | 7.477728 | 5.637111 | 4.044614 |
| Arrow export | 0.341247 | 0.332970 | 0.348205 | 0.335920 |
| Execution through Arrow | 4.615723 | 7.810698 | 5.985316 | 4.380533 |
| **SQL through Arrow** | 4.662980 | 7.859501 | 6.032082 | 4.428108 |
| **With session setup** | 4.867164 | 8.062686 | 6.233101 | 4.631667 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.089543 | 0.541359 | 0.340741 | 0.305816 |
| Filters | 10 | 0.133808 | 0.292048 | 0.158430 | 0.081907 |
| Grouping | 25 | 0.753073 | 1.224159 | 1.035635 | 0.735815 |
| Distinct | 5 | 0.059378 | 0.086979 | 0.062259 | 0.038816 |
| Top-K | 9 | 0.327860 | 0.612543 | 0.851911 | 0.324278 |
| Joins | 24 | 0.802337 | 1.553509 | 0.943605 | 0.756982 |
| Sets | 2 | 0.050402 | 0.056143 | 0.047992 | 0.029011 |
| Windows | 1 | 0.011861 | 0.043911 | 0.013778 | 0.014322 |
| Wide scans | 4 | 0.334894 | 0.000703 | 0.000437 | 0.296881 |
| TPC-H | 22 | 1.575576 | 2.800681 | 2.035653 | 1.332226 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.275881 | 0.743381 | 0.533849 | 0.491808 |
| Filters | 10 | 0.142014 | 0.307630 | 0.165758 | 0.089048 |
| Grouping | 25 | 0.838153 | 1.324766 | 1.117561 | 0.815059 |
| Distinct | 5 | 0.062913 | 0.094321 | 0.065414 | 0.041850 |
| Top-K | 9 | 0.336183 | 0.638322 | 0.858973 | 0.330608 |
| Joins | 24 | 0.848081 | 1.612948 | 0.997884 | 0.807096 |
| Sets | 2 | 0.051972 | 0.059179 | 0.049394 | 0.030888 |
| Windows | 1 | 0.012615 | 0.045447 | 0.014475 | 0.014965 |
| Wide scans | 4 | 0.402858 | 0.081703 | 0.065834 | 0.361911 |
| TPC-H | 22 | 1.692310 | 2.951804 | 2.162940 | 1.444876 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.017692 | 0.017645 | 0.017678 | 0.017462 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.185588 | 0.184642 | 0.182433 | 0.185197 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000904 | 0.000898 | 0.000908 | 0.000901 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.204184 | 0.203185 | 0.201019 | 0.203559 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041773 | 0.043404 | 0.041386 | 0.042228 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.923399 | 6.865704 | 5.208863 | 3.691065 | — | — | — |
| Other work inside `collect()` | 0.132197 | 0.258121 | 0.143364 | 0.125383 | — | — | — |
| Public `collect()` | 4.055597 | 7.123825 | 5.352227 | 3.816447 | 2.318495 | — | — |
| Arrow export | 0.279761 | 0.274863 | 0.285174 | 0.276921 | 0.214507 | — | — |
| Execution through Arrow | 4.335358 | 7.398689 | 5.637401 | 4.093368 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.377131 | 7.442093 | 5.678787 | 4.135596 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.581315 | 7.645278 | 5.879806 | 4.339155 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017692 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.185588 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.204184 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041773 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.923399 | — | — | — |
| Other work inside `collect()` | 0.132197 | — | — | — |
| Public `collect()` | 4.055597 | 2.318495 | — | — |
| Arrow export | 0.279761 | 0.214507 | — | — |
| Execution through Arrow | 4.335358 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.377131 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.581315 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.859546 | 0.332927 | 0.526619 | 25.3% |
| Direct joins, outer joins and fanout | 22 | 0.772057 | 0.429731 | 0.342326 | 16.4% |
| Repeated inputs and subqueries | 9 | 0.478273 | 0.192092 | 0.286181 | 13.7% |
| Grouping and DISTINCT | 30 | 0.917706 | 0.638792 | 0.278915 | 13.4% |
| Lookups and filters | 19 | 0.417895 | 0.158682 | 0.259213 | 12.4% |
| Wide scans | 4 | 0.402858 | 0.204993 | 0.197865 | 9.5% |
| Decimal and conditional reductions | 2 | 0.128026 | 0.032820 | 0.095206 | 4.6% |
| Top-K | 9 | 0.336183 | 0.263112 | 0.073071 | 3.5% |
| Sets | 2 | 0.051972 | 0.036130 | 0.015842 | 0.8% |
| Windows | 1 | 0.012615 | 0.004359 | 0.008255 | 0.4% |
| **All common answers** | 109 | 4.377131 | 2.293637 | 2.083494 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.55% | 0.004106 | 1.394942 | 0.041000 | 0.001882 | 1.441931 |
| Joins | 24 | 20.45% | 0.003416 | 0.802337 | 0.040787 | 0.001540 | 0.848081 |
| Grouping | 24 | 18.31% | 0.008550 | 0.718373 | 0.015328 | 0.060432 | 0.802683 |
| Wide scans | 4 | 8.54% | 0.005733 | 0.334894 | 0.006009 | 0.056222 | 0.402858 |
| Top-K | 9 | 8.36% | 0.001223 | 0.327860 | 0.006328 | 0.000772 | 0.336183 |
| Filters | 10 | 3.41% | 0.001781 | 0.133808 | 0.005756 | 0.000669 | 0.142014 |
| Lookups | 9 | 2.28% | 0.015903 | 0.089543 | 0.012688 | 0.157747 | 0.275881 |
| Distinct | 5 | 1.51% | 0.000624 | 0.059378 | 0.002595 | 0.000316 | 0.062913 |
| Sets | 2 | 1.28% | 0.000290 | 0.050402 | 0.001153 | 0.000126 | 0.051972 |
| Windows | 1 | 0.30% | 0.000147 | 0.011861 | 0.000553 | 0.000054 | 0.012615 |
| **All common answers** | 109 | 100.00% | 0.041773 | 3.923399 | 0.132197 | 0.279761 | 4.377131 |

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
| Standard (80) | 2.583129 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.441931 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.352071 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.441931 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.848081 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.802683 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.402858 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.336183 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.275881 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.142014 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062913 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051972 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012615 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.441931 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.911509 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.605177 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.576394 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.352071 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.270567 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.219482 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.662980 | 0.321317 |
| Including session setup | 4.511398 | 4.867164 | 0.355765 |

**Drop** on the SQL-through-Arrow total.
