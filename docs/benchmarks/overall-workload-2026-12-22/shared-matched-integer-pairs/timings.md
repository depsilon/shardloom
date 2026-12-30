## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014484 | 0.014495 | 0.014516 | 0.014532 |
| Context creation | 0.156600 | 0.156848 | 0.157032 | 0.156679 |
| Registration | 0.000893 | 0.000893 | 0.000903 | 0.000895 |
| Session setup | 0.171977 | 0.172237 | 0.172451 | 0.172106 |
| SQL declaration | 0.042759 | 0.044414 | 0.043055 | 0.042812 |
| Engine execution | 4.191155 | 6.956755 | 5.576431 | 3.578471 |
| Other work inside `collect()` | 0.082897 | 0.204850 | 0.074419 | 0.068791 |
| Public `collect()` | 4.274052 | 7.161605 | 5.650850 | 3.647262 |
| Arrow export | 0.269972 | 0.271095 | 0.275960 | 0.281650 |
| Execution through Arrow | 4.544024 | 7.432700 | 5.926810 | 3.928912 |
| **SQL through Arrow** | 4.586783 | 7.477114 | 5.969865 | 3.971724 |
| **With session setup** | 4.758760 | 7.649351 | 6.142316 | 4.143830 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077121 | 0.491539 | 0.320409 | 0.201179 |
| Filters | 10 | 0.127385 | 0.267449 | 0.159302 | 0.082720 |
| Grouping | 25 | 0.722597 | 1.162936 | 1.028588 | 0.682768 |
| Distinct | 5 | 0.057603 | 0.088713 | 0.060943 | 0.038774 |
| Top-K | 9 | 0.315931 | 0.583344 | 0.808298 | 0.303530 |
| Joins | 24 | 0.873862 | 1.569181 | 1.052320 | 0.764947 |
| Sets | 2 | 0.050335 | 0.057535 | 0.048561 | 0.029175 |
| Windows | 1 | 0.011748 | 0.043112 | 0.013578 | 0.014424 |
| Wide scans | 4 | 0.311936 | 0.000719 | 0.000412 | 0.133499 |
| TPC-H | 22 | 1.642638 | 2.692227 | 2.084020 | 1.327456 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.230731 | 0.667457 | 0.475483 | 0.361741 |
| Filters | 10 | 0.134830 | 0.282187 | 0.166001 | 0.089234 |
| Grouping | 25 | 0.793336 | 1.247845 | 1.097316 | 0.753572 |
| Distinct | 5 | 0.060983 | 0.095864 | 0.063966 | 0.041702 |
| Top-K | 9 | 0.323855 | 0.608115 | 0.815124 | 0.309395 |
| Joins | 24 | 0.892599 | 1.604984 | 1.069458 | 0.781369 |
| Sets | 2 | 0.051837 | 0.060622 | 0.049913 | 0.031005 |
| Windows | 1 | 0.012498 | 0.044590 | 0.014279 | 0.015052 |
| Wide scans | 4 | 0.365087 | 0.066786 | 0.055324 | 0.185369 |
| TPC-H | 22 | 1.721028 | 2.798665 | 2.163001 | 1.403285 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014484 | 0.014495 | 0.014516 | 0.014532 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156600 | 0.156848 | 0.157032 | 0.156679 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000893 | 0.000893 | 0.000903 | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171977 | 0.172237 | 0.172451 | 0.172106 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037952 | 0.039652 | 0.038305 | 0.038027 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.986966 | 6.656009 | 5.304230 | 3.387263 | — | — | — |
| Other work inside `collect()` | 0.079803 | 0.199398 | 0.071458 | 0.065910 | — | — | — |
| Public `collect()` | 4.066770 | 6.855407 | 5.375688 | 3.453173 | 2.318495 | — | — |
| Arrow export | 0.223579 | 0.226618 | 0.227976 | 0.234728 | 0.214507 | — | — |
| Execution through Arrow | 4.290349 | 7.082025 | 5.603663 | 3.687901 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.328301 | 7.121676 | 5.641968 | 3.725928 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.500278 | 7.293913 | 5.814419 | 3.898034 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014484 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156600 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000893 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171977 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037952 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.986966 | — | — | — |
| Other work inside `collect()` | 0.079803 | — | — | — |
| Public `collect()` | 4.066770 | 2.318495 | — | — |
| Arrow export | 0.223579 | 0.214507 | — | — |
| Execution through Arrow | 4.290349 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.328301 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.500278 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.978045 | 0.332927 | 0.645118 | 31.7% |
| Direct joins, outer joins and fanout | 22 | 0.745776 | 0.429731 | 0.316045 | 15.5% |
| Repeated inputs and subqueries | 9 | 0.460425 | 0.192092 | 0.268333 | 13.2% |
| Grouping and DISTINCT | 30 | 0.866507 | 0.638792 | 0.227715 | 11.2% |
| Lookups and filters | 19 | 0.365562 | 0.158682 | 0.206879 | 10.2% |
| Wide scans | 4 | 0.365087 | 0.204993 | 0.160094 | 7.9% |
| Decimal and conditional reductions | 2 | 0.158711 | 0.032820 | 0.125891 | 6.2% |
| Top-K | 9 | 0.323855 | 0.263112 | 0.060743 | 3.0% |
| Sets | 2 | 0.051837 | 0.036130 | 0.015706 | 0.8% |
| Windows | 1 | 0.012498 | 0.004359 | 0.008138 | 0.4% |
| **All common answers** | 109 | 4.328301 | 2.293637 | 2.034664 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.96% | 0.003966 | 1.473492 | 0.019045 | 0.001810 | 1.498313 |
| Joins | 24 | 21.92% | 0.003295 | 0.873862 | 0.013968 | 0.001473 | 0.892599 |
| Grouping | 24 | 17.25% | 0.007828 | 0.687554 | 0.014348 | 0.047839 | 0.757568 |
| Top-K | 9 | 7.92% | 0.001105 | 0.315931 | 0.006065 | 0.000754 | 0.323855 |
| Wide scans | 4 | 7.82% | 0.005013 | 0.311936 | 0.005469 | 0.042669 | 0.365087 |
| Filters | 10 | 3.20% | 0.001465 | 0.127385 | 0.005382 | 0.000598 | 0.134830 |
| Lookups | 9 | 1.93% | 0.014247 | 0.077121 | 0.011394 | 0.127969 | 0.230731 |
| Distinct | 5 | 1.44% | 0.000595 | 0.057603 | 0.002495 | 0.000290 | 0.060983 |
| Sets | 2 | 1.26% | 0.000280 | 0.050335 | 0.001100 | 0.000122 | 0.051837 |
| Windows | 1 | 0.29% | 0.000157 | 0.011748 | 0.000538 | 0.000055 | 0.012498 |
| **All common answers** | 109 | 100.00% | 0.037952 | 3.986966 | 0.079803 | 0.223579 | 4.328301 |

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
| Standard (80) | 2.511077 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.498313 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.318911 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.498313 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.892599 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.757568 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.365087 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.323855 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.230731 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.134830 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060983 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051837 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012498 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.498313 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.836422 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.667349 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.531545 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.318911 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.261048 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214711 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.589339 | 4.586783 | -0.002555 |
| Including session setup | 4.757814 | 4.758760 | 0.000947 |

**Retain** on the SQL-through-Arrow total.
