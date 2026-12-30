## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014879 | 0.014749 | 0.014710 | 0.014616 |
| Context creation | 0.158461 | 0.159839 | 0.157352 | 0.157677 |
| Registration | 0.000915 | 0.000913 | 0.000889 | 0.000927 |
| Session setup | 0.174255 | 0.175500 | 0.172952 | 0.173220 |
| SQL declaration | 0.043156 | 0.044713 | 0.042940 | 0.042945 |
| Engine execution | 4.089096 | 6.930300 | 5.550438 | 3.535133 |
| Other work inside `collect()` | 0.084556 | 0.205797 | 0.074710 | 0.069492 |
| Public `collect()` | 4.173652 | 7.136097 | 5.625148 | 3.604625 |
| Arrow export | 0.272528 | 0.279366 | 0.270231 | 0.284703 |
| Execution through Arrow | 4.446179 | 7.415464 | 5.895379 | 3.889328 |
| **SQL through Arrow** | 4.489335 | 7.460177 | 5.938319 | 3.932273 |
| **With session setup** | 4.663591 | 7.635677 | 6.111271 | 4.105493 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077445 | 0.495714 | 0.324040 | 0.200853 |
| Filters | 10 | 0.130590 | 0.265528 | 0.159370 | 0.083676 |
| Grouping | 25 | 0.733790 | 1.164531 | 1.027210 | 0.690712 |
| Distinct | 5 | 0.059021 | 0.087582 | 0.061850 | 0.039329 |
| Top-K | 9 | 0.316164 | 0.578052 | 0.806659 | 0.299161 |
| Joins | 24 | 0.864043 | 1.565712 | 1.082415 | 0.801334 |
| Sets | 2 | 0.050505 | 0.056435 | 0.048999 | 0.029713 |
| Windows | 1 | 0.011991 | 0.043798 | 0.013711 | 0.014552 |
| Wide scans | 4 | 0.297661 | 0.000715 | 0.000423 | 0.131937 |
| TPC-H | 22 | 1.547885 | 2.672232 | 2.025760 | 1.243866 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233219 | 0.671903 | 0.479456 | 0.364910 |
| Filters | 10 | 0.138072 | 0.280434 | 0.166214 | 0.090265 |
| Grouping | 25 | 0.803974 | 1.253967 | 1.093161 | 0.757840 |
| Distinct | 5 | 0.062459 | 0.094755 | 0.064953 | 0.042241 |
| Top-K | 9 | 0.324226 | 0.603238 | 0.813378 | 0.305262 |
| Joins | 24 | 0.883142 | 1.601333 | 1.099651 | 0.818107 |
| Sets | 2 | 0.052054 | 0.059376 | 0.050313 | 0.031532 |
| Windows | 1 | 0.012750 | 0.045242 | 0.014379 | 0.015195 |
| Wide scans | 4 | 0.351401 | 0.067639 | 0.052025 | 0.186284 |
| TPC-H | 22 | 1.628038 | 2.782290 | 2.104789 | 1.320637 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014879 | 0.014749 | 0.014710 | 0.014616 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158461 | 0.159839 | 0.157352 | 0.157677 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000915 | 0.000913 | 0.000889 | 0.000927 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174255 | 0.175500 | 0.172952 | 0.173220 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038205 | 0.039915 | 0.038172 | 0.038101 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.881570 | 6.628901 | 5.276947 | 3.342469 | — | — | — |
| Other work inside `collect()` | 0.081380 | 0.200421 | 0.071780 | 0.066629 | — | — | — |
| Public `collect()` | 3.962950 | 6.829322 | 5.348727 | 3.409099 | 2.318495 | — | — |
| Arrow export | 0.224985 | 0.230598 | 0.222399 | 0.236966 | 0.214507 | — | — |
| Execution through Arrow | 4.187935 | 7.059919 | 5.571126 | 3.646065 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.226140 | 7.099834 | 5.609298 | 3.684165 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.400396 | 7.275335 | 5.782251 | 3.857385 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014879 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158461 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000915 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174255 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038205 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.881570 | — | — | — |
| Other work inside `collect()` | 0.081380 | — | — | — |
| Public `collect()` | 3.962950 | 2.318495 | — | — |
| Arrow export | 0.224985 | 0.214507 | — | — |
| Execution through Arrow | 4.187935 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.226140 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.400396 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.912358 | 0.332927 | 0.579431 | 30.0% |
| Direct joins, outer joins and fanout | 22 | 0.732718 | 0.429731 | 0.302987 | 15.7% |
| Repeated inputs and subqueries | 9 | 0.464007 | 0.192092 | 0.271914 | 14.1% |
| Grouping and DISTINCT | 30 | 0.878736 | 0.638792 | 0.239944 | 12.4% |
| Lookups and filters | 19 | 0.371291 | 0.158682 | 0.212609 | 11.0% |
| Wide scans | 4 | 0.351401 | 0.204993 | 0.146408 | 7.6% |
| Decimal and conditional reductions | 2 | 0.126599 | 0.032820 | 0.093780 | 4.9% |
| Top-K | 9 | 0.324226 | 0.263112 | 0.061115 | 3.2% |
| Sets | 2 | 0.052054 | 0.036130 | 0.015924 | 0.8% |
| Windows | 1 | 0.012750 | 0.004359 | 0.008391 | 0.4% |
| **All common answers** | 109 | 4.226140 | 2.293637 | 1.932503 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.44% | 0.003989 | 1.375453 | 0.019368 | 0.001824 | 1.400634 |
| Joins | 24 | 22.26% | 0.003295 | 0.864043 | 0.014277 | 0.001528 | 0.883142 |
| Grouping | 24 | 18.00% | 0.007701 | 0.698696 | 0.014673 | 0.047112 | 0.768183 |
| Top-K | 9 | 8.15% | 0.001129 | 0.316164 | 0.006187 | 0.000746 | 0.324226 |
| Wide scans | 4 | 7.67% | 0.005075 | 0.297661 | 0.005464 | 0.043202 | 0.351401 |
| Filters | 10 | 3.36% | 0.001446 | 0.130590 | 0.005415 | 0.000621 | 0.138072 |
| Lookups | 9 | 2.00% | 0.014542 | 0.077445 | 0.011762 | 0.129470 | 0.233219 |
| Distinct | 5 | 1.52% | 0.000603 | 0.059021 | 0.002535 | 0.000300 | 0.062459 |
| Sets | 2 | 1.30% | 0.000272 | 0.050505 | 0.001147 | 0.000130 | 0.052054 |
| Windows | 1 | 0.31% | 0.000153 | 0.011991 | 0.000551 | 0.000054 | 0.012750 |
| **All common answers** | 109 | 100.00% | 0.038205 | 3.881570 | 0.081380 | 0.224985 | 4.226140 |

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
| Standard (80) | 2.501763 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.400634 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.323744 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.400634 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.883142 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.768183 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.351401 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.324226 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233219 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138072 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062459 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052054 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012750 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.400634 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.852897 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.650117 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.518067 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.323744 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.267209 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213473 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.485699 | 4.489335 | 0.003637 |
| Including session setup | 4.659819 | 4.663591 | 0.003772 |

**Drop** on the SQL-through-Arrow total.
