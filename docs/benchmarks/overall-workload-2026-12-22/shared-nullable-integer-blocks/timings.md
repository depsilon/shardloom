## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014383 | 0.014665 | 0.014577 | 0.014474 |
| Context creation | 0.157433 | 0.156823 | 0.157063 | 0.156415 |
| Registration | 0.000900 | 0.000894 | 0.000903 | 0.000897 |
| Session setup | 0.172715 | 0.172382 | 0.172543 | 0.171787 |
| SQL declaration | 0.042936 | 0.044971 | 0.042773 | 0.043027 |
| Engine execution | 4.518753 | 7.906880 | 6.394769 | 3.944959 |
| Other work inside `collect()` | 0.084508 | 0.206468 | 0.074989 | 0.068727 |
| Public `collect()` | 4.603260 | 8.113348 | 6.469758 | 4.013685 |
| Arrow export | 0.284634 | 0.274238 | 0.277009 | 0.282827 |
| Execution through Arrow | 4.887894 | 8.387586 | 6.746767 | 4.296512 |
| **SQL through Arrow** | 4.930830 | 8.432557 | 6.789540 | 4.339539 |
| **With session setup** | 5.103545 | 8.604939 | 6.962084 | 4.511326 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077999 | 0.492750 | 0.321224 | 0.200654 |
| Filters | 10 | 0.128936 | 0.268372 | 0.158546 | 0.082744 |
| Grouping | 25 | 0.724721 | 1.161916 | 1.026556 | 0.683257 |
| Distinct | 5 | 0.058626 | 0.088023 | 0.061397 | 0.038970 |
| Top-K | 9 | 0.313528 | 0.581734 | 0.809321 | 0.305721 |
| Joins | 24 | 0.926325 | 2.115756 | 1.119663 | 0.821793 |
| Sets | 2 | 0.050055 | 0.058077 | 0.048256 | 0.029092 |
| Windows | 1 | 0.011865 | 0.043507 | 0.013637 | 0.013999 |
| Wide scans | 4 | 0.274815 | 0.000713 | 0.423847 | 0.113693 |
| TPC-H | 22 | 1.951883 | 3.096031 | 2.412322 | 1.655035 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.239391 | 0.666380 | 0.477037 | 0.363100 |
| Filters | 10 | 0.136522 | 0.283417 | 0.165302 | 0.089281 |
| Grouping | 25 | 0.796232 | 1.250843 | 1.097358 | 0.752208 |
| Distinct | 5 | 0.062085 | 0.095259 | 0.064506 | 0.041827 |
| Top-K | 9 | 0.321605 | 0.606635 | 0.816075 | 0.311731 |
| Joins | 24 | 0.945592 | 2.151731 | 1.136907 | 0.838285 |
| Sets | 2 | 0.051601 | 0.061083 | 0.049566 | 0.031011 |
| Windows | 1 | 0.012609 | 0.044990 | 0.014303 | 0.014635 |
| Wide scans | 4 | 0.330977 | 0.067047 | 0.476576 | 0.165093 |
| TPC-H | 22 | 2.034216 | 3.205173 | 2.491910 | 1.732368 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014383 | 0.014665 | 0.014577 | 0.014474 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157433 | 0.156823 | 0.157063 | 0.156415 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000900 | 0.000894 | 0.000903 | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172715 | 0.172382 | 0.172543 | 0.171787 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038038 | 0.039913 | 0.038010 | 0.038268 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.207504 | 7.456669 | 6.015272 | 3.650727 | — | — | — |
| Other work inside `collect()` | 0.081435 | 0.200974 | 0.072079 | 0.065977 | — | — | — |
| Public `collect()` | 4.288939 | 7.657642 | 6.087351 | 3.716704 | 2.318495 | — | — |
| Arrow export | 0.234428 | 0.227722 | 0.228512 | 0.234357 | 0.214507 | — | — |
| Execution through Arrow | 4.523366 | 7.885364 | 6.315863 | 3.951061 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.561405 | 7.925277 | 6.353873 | 3.989329 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.734120 | 8.097659 | 6.526417 | 4.161116 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014383 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157433 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172715 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038038 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.207504 | — | — | — |
| Other work inside `collect()` | 0.081435 | — | — | — |
| Public `collect()` | 4.288939 | 2.318495 | — | — |
| Arrow export | 0.234428 | 0.214507 | — | — |
| Execution through Arrow | 4.523366 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.561405 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.734120 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.175877 | 0.332927 | 0.842950 | 37.2% |
| Repeated inputs and subqueries | 9 | 0.515105 | 0.192092 | 0.323013 | 14.2% |
| Direct joins, outer joins and fanout | 22 | 0.748978 | 0.429731 | 0.319247 | 14.1% |
| Grouping and DISTINCT | 30 | 0.871843 | 0.638792 | 0.233051 | 10.3% |
| Lookups and filters | 19 | 0.375913 | 0.158682 | 0.217231 | 9.6% |
| Wide scans | 4 | 0.330977 | 0.204993 | 0.125984 | 5.6% |
| Decimal and conditional reductions | 2 | 0.156896 | 0.032820 | 0.124077 | 5.5% |
| Top-K | 9 | 0.321605 | 0.263112 | 0.058494 | 2.6% |
| Sets | 2 | 0.051601 | 0.036130 | 0.015470 | 0.7% |
| Windows | 1 | 0.012609 | 0.004359 | 0.008250 | 0.4% |
| **All common answers** | 109 | 4.561405 | 2.293637 | 2.267768 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.79% | 0.003964 | 1.674091 | 0.019121 | 0.001796 | 1.698973 |
| Joins | 24 | 22.02% | 0.003265 | 0.926325 | 0.014469 | 0.001533 | 0.945592 |
| Grouping | 24 | 16.43% | 0.007669 | 0.691264 | 0.014769 | 0.048348 | 0.762050 |
| Top-K | 9 | 7.45% | 0.001125 | 0.313528 | 0.006222 | 0.000731 | 0.321605 |
| Wide scans | 4 | 6.53% | 0.005053 | 0.274815 | 0.005466 | 0.045643 | 0.330977 |
| Filters | 10 | 3.06% | 0.001472 | 0.128936 | 0.005500 | 0.000614 | 0.136522 |
| Lookups | 9 | 1.85% | 0.014477 | 0.077999 | 0.011644 | 0.135270 | 0.239391 |
| Distinct | 5 | 1.39% | 0.000592 | 0.058626 | 0.002556 | 0.000310 | 0.062085 |
| Sets | 2 | 1.19% | 0.000276 | 0.050055 | 0.001145 | 0.000125 | 0.051601 |
| Windows | 1 | 0.28% | 0.000145 | 0.011865 | 0.000541 | 0.000058 | 0.012609 |
| **All common answers** | 109 | 100.00% | 0.038038 | 4.207504 | 0.081435 | 0.234428 | 4.561405 |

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
| Standard (80) | 2.540270 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.698973 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.322162 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.698973 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.945592 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.762050 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.330977 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.321605 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.239391 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.136522 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062085 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051601 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012609 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.698973 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.848961 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.719032 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.496427 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.322162 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262093 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213757 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.902397 | 4.930830 | 0.028432 |
| Including session setup | 5.072651 | 5.103545 | 0.030893 |

**Drop** on the SQL-through-Arrow total.
