## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014428 | 0.014473 | 0.014315 | 0.014385 |
| Context creation | 0.155899 | 0.155589 | 0.155911 | 0.156513 |
| Registration | 0.000894 | 0.000896 | 0.000892 | 0.000902 |
| Session setup | 0.171221 | 0.170959 | 0.171118 | 0.171801 |
| SQL declaration | 0.043171 | 0.045002 | 0.043043 | 0.042632 |
| Engine execution | 4.053979 | 6.891611 | 5.528202 | 3.541357 |
| Other work inside `collect()` | 0.084254 | 0.205152 | 0.074621 | 0.069396 |
| Public `collect()` | 4.138233 | 7.096764 | 5.602823 | 3.610753 |
| Arrow export | 0.269754 | 0.269534 | 0.267833 | 0.276567 |
| Execution through Arrow | 4.407988 | 7.366297 | 5.870657 | 3.887320 |
| **SQL through Arrow** | 4.451159 | 7.411299 | 5.913700 | 3.929952 |
| **With session setup** | 4.622379 | 7.582257 | 6.084818 | 4.101753 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077586 | 0.481893 | 0.319572 | 0.207519 |
| Filters | 10 | 0.128795 | 0.267647 | 0.158507 | 0.080864 |
| Grouping | 25 | 0.723236 | 1.161963 | 1.025074 | 0.679779 |
| Distinct | 5 | 0.058169 | 0.087925 | 0.062011 | 0.038528 |
| Top-K | 9 | 0.313735 | 0.576647 | 0.806442 | 0.306770 |
| Joins | 24 | 0.823306 | 1.533854 | 1.032773 | 0.762146 |
| Sets | 2 | 0.050287 | 0.056744 | 0.048020 | 0.028836 |
| Windows | 1 | 0.011806 | 0.043605 | 0.013536 | 0.014027 |
| Wide scans | 4 | 0.300229 | 0.000731 | 0.000444 | 0.142984 |
| TPC-H | 22 | 1.566829 | 2.680603 | 2.061822 | 1.279904 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.231633 | 0.652246 | 0.471706 | 0.366996 |
| Filters | 10 | 0.136269 | 0.282646 | 0.165405 | 0.087390 |
| Grouping | 25 | 0.793219 | 1.249810 | 1.092516 | 0.746892 |
| Distinct | 5 | 0.061622 | 0.094956 | 0.065049 | 0.041405 |
| Top-K | 9 | 0.321887 | 0.601595 | 0.813127 | 0.312830 |
| Joins | 24 | 0.842401 | 1.569434 | 1.049857 | 0.778700 |
| Sets | 2 | 0.051814 | 0.059707 | 0.049323 | 0.030724 |
| Windows | 1 | 0.012548 | 0.045095 | 0.014210 | 0.014659 |
| Wide scans | 4 | 0.353541 | 0.067273 | 0.052003 | 0.194309 |
| TPC-H | 22 | 1.646224 | 2.788535 | 2.140504 | 1.356049 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014428 | 0.014473 | 0.014315 | 0.014385 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155899 | 0.155589 | 0.155911 | 0.156513 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000894 | 0.000896 | 0.000892 | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171221 | 0.170959 | 0.171118 | 0.171801 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038417 | 0.040002 | 0.038232 | 0.037870 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.847735 | 6.589370 | 5.255445 | 3.349830 | — | — | — |
| Other work inside `collect()` | 0.081123 | 0.199743 | 0.071636 | 0.066554 | — | — | — |
| Public `collect()` | 3.928858 | 6.789113 | 5.327081 | 3.416384 | 2.318495 | — | — |
| Arrow export | 0.222639 | 0.223473 | 0.220261 | 0.229430 | 0.214507 | — | — |
| Execution through Arrow | 4.151498 | 7.012586 | 5.547342 | 3.645814 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.189914 | 7.052588 | 5.585574 | 3.683684 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.361135 | 7.223547 | 5.756692 | 3.855484 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014428 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155899 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171221 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038417 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.847735 | — | — | — |
| Other work inside `collect()` | 0.081123 | — | — | — |
| Public `collect()` | 3.928858 | 2.318495 | — | — |
| Arrow export | 0.222639 | 0.214507 | — | — |
| Execution through Arrow | 4.151498 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.189914 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.361135 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.864729 | 0.332927 | 0.531803 | 28.0% |
| Direct joins, outer joins and fanout | 22 | 0.731625 | 0.429731 | 0.301894 | 15.9% |
| Repeated inputs and subqueries | 9 | 0.458610 | 0.192092 | 0.266518 | 14.1% |
| Grouping and DISTINCT | 30 | 0.867853 | 0.638792 | 0.229062 | 12.1% |
| Lookups and filters | 19 | 0.367902 | 0.158682 | 0.209220 | 11.0% |
| Wide scans | 4 | 0.353541 | 0.204993 | 0.148548 | 7.8% |
| Decimal and conditional reductions | 2 | 0.159404 | 0.032820 | 0.126584 | 6.7% |
| Top-K | 9 | 0.321887 | 0.263112 | 0.058776 | 3.1% |
| Sets | 2 | 0.051814 | 0.036130 | 0.015684 | 0.8% |
| Windows | 1 | 0.012548 | 0.004359 | 0.008189 | 0.4% |
| **All common answers** | 109 | 4.189914 | 2.293637 | 1.896277 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.24% | 0.003974 | 1.394549 | 0.019298 | 0.001820 | 1.419640 |
| Joins | 24 | 21.40% | 0.003364 | 0.823306 | 0.014214 | 0.001518 | 0.842401 |
| Grouping | 24 | 17.91% | 0.007813 | 0.689272 | 0.014610 | 0.046863 | 0.758558 |
| Top-K | 9 | 8.15% | 0.001166 | 0.313735 | 0.006234 | 0.000752 | 0.321887 |
| Wide scans | 4 | 7.80% | 0.005086 | 0.300229 | 0.005524 | 0.042702 | 0.353541 |
| Filters | 10 | 3.35% | 0.001458 | 0.128795 | 0.005372 | 0.000644 | 0.136269 |
| Lookups | 9 | 2.02% | 0.014531 | 0.077586 | 0.011663 | 0.127853 | 0.231633 |
| Distinct | 5 | 1.51% | 0.000597 | 0.058169 | 0.002542 | 0.000313 | 0.061622 |
| Sets | 2 | 1.31% | 0.000284 | 0.050287 | 0.001127 | 0.000117 | 0.051814 |
| Windows | 1 | 0.31% | 0.000145 | 0.011806 | 0.000540 | 0.000057 | 0.012548 |
| **All common answers** | 109 | 100.00% | 0.038417 | 3.847735 | 0.081123 | 0.222639 | 4.189914 |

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
| Standard (80) | 2.443606 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.419640 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.326668 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.419640 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.842401 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.758558 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353541 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.321887 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.231633 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.136269 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061622 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051814 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012548 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.419640 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.839586 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.606866 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.519421 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.326668 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263342 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214392 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.485699 | 4.451159 | -0.034540 |
| Including session setup | 4.659819 | 4.622379 | -0.037440 |

**Retain** on the SQL-through-Arrow total.
