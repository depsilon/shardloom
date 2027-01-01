## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015676 | 0.015326 | 0.015152 | 0.015607 |
| Context creation | 0.168692 | 0.164459 | 0.163970 | 0.166204 |
| Registration | 0.000905 | 0.000905 | 0.000894 | 0.000894 |
| Session setup | 0.185273 | 0.180689 | 0.180016 | 0.182705 |
| SQL declaration | 0.044925 | 0.046332 | 0.043937 | 0.044283 |
| Engine execution | 4.009173 | 7.138567 | 5.198552 | 3.818493 |
| Other work inside `collect()` | 0.097304 | 0.229951 | 0.100394 | 0.088439 |
| Public `collect()` | 4.106477 | 7.368518 | 5.298945 | 3.906932 |
| Arrow export | 0.305893 | 0.289408 | 0.283840 | 0.291171 |
| Execution through Arrow | 4.412369 | 7.657925 | 5.582785 | 4.198103 |
| **SQL through Arrow** | 4.457294 | 7.704257 | 5.626722 | 4.242387 |
| **With session setup** | 4.642567 | 7.884947 | 5.806738 | 4.425092 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.089586 | 0.545468 | 0.303926 | 0.294209 |
| Filters | 10 | 0.131139 | 0.289152 | 0.143057 | 0.082071 |
| Grouping | 25 | 0.741577 | 1.172488 | 0.982825 | 0.699970 |
| Distinct | 5 | 0.059204 | 0.087637 | 0.057005 | 0.038345 |
| Top-K | 9 | 0.333371 | 0.604958 | 0.760965 | 0.308559 |
| Joins | 24 | 0.801965 | 1.549667 | 0.898960 | 0.743497 |
| Sets | 2 | 0.050682 | 0.056364 | 0.043757 | 0.028248 |
| Windows | 1 | 0.011748 | 0.042824 | 0.013228 | 0.014254 |
| Wide scans | 4 | 0.229281 | 0.000715 | 0.000449 | 0.288184 |
| TPC-H | 22 | 1.560621 | 2.789295 | 1.994380 | 1.321155 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.268080 | 0.739530 | 0.473724 | 0.468790 |
| Filters | 10 | 0.139100 | 0.303581 | 0.149865 | 0.088957 |
| Grouping | 25 | 0.811285 | 1.256980 | 1.050583 | 0.768291 |
| Distinct | 5 | 0.062660 | 0.094530 | 0.060090 | 0.041291 |
| Top-K | 9 | 0.341506 | 0.628760 | 0.767793 | 0.314619 |
| Joins | 24 | 0.824684 | 1.598802 | 0.928423 | 0.769231 |
| Sets | 2 | 0.052233 | 0.059288 | 0.045115 | 0.030118 |
| Windows | 1 | 0.012496 | 0.044241 | 0.013919 | 0.014918 |
| Wide scans | 4 | 0.298304 | 0.069701 | 0.052887 | 0.341804 |
| TPC-H | 22 | 1.646945 | 2.908844 | 2.084324 | 1.404367 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015676 | 0.015326 | 0.015152 | 0.015607 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.168692 | 0.164459 | 0.163970 | 0.166204 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000905 | 0.000905 | 0.000894 | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.185273 | 0.180689 | 0.180016 | 0.182705 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040179 | 0.041370 | 0.038973 | 0.039501 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.801397 | 6.793362 | 4.930324 | 3.597029 | — | — | — |
| Other work inside `collect()` | 0.091846 | 0.220615 | 0.093464 | 0.085256 | — | — | — |
| Public `collect()` | 3.893243 | 7.013977 | 5.023788 | 3.682284 | 2.318495 | — | — |
| Arrow export | 0.259198 | 0.243855 | 0.237513 | 0.243809 | 0.214507 | — | — |
| Execution through Arrow | 4.152441 | 7.257832 | 5.261301 | 3.926093 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.192620 | 7.299201 | 5.300274 | 3.965594 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.377892 | 7.479891 | 5.480291 | 4.148299 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015676 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.168692 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.185273 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040179 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.801397 | — | — | — |
| Other work inside `collect()` | 0.091846 | — | — | — |
| Public `collect()` | 3.893243 | 2.318495 | — | — |
| Arrow export | 0.259198 | 0.214507 | — | — |
| Execution through Arrow | 4.152441 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.192620 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.377892 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.843828 | 0.332927 | 0.510902 | 26.9% |
| Direct joins, outer joins and fanout | 22 | 0.754392 | 0.429731 | 0.324661 | 17.1% |
| Repeated inputs and subqueries | 9 | 0.473301 | 0.192092 | 0.281208 | 14.8% |
| Lookups and filters | 19 | 0.407180 | 0.158682 | 0.248498 | 13.1% |
| Grouping and DISTINCT | 30 | 0.884664 | 0.638792 | 0.245872 | 12.9% |
| Wide scans | 4 | 0.298304 | 0.204993 | 0.093311 | 4.9% |
| Decimal and conditional reductions | 2 | 0.124714 | 0.032820 | 0.091895 | 4.8% |
| Top-K | 9 | 0.341506 | 0.263112 | 0.078395 | 4.1% |
| Sets | 2 | 0.052233 | 0.036130 | 0.016103 | 0.8% |
| Windows | 1 | 0.012496 | 0.004359 | 0.008137 | 0.4% |
| **All common answers** | 109 | 4.192620 | 2.293637 | 1.898982 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.50% | 0.003995 | 1.387525 | 0.024412 | 0.001809 | 1.417740 |
| Joins | 24 | 21.10% | 0.003382 | 0.801965 | 0.017794 | 0.001543 | 0.824684 |
| Grouping | 24 | 18.60% | 0.007758 | 0.706897 | 0.014932 | 0.046229 | 0.775815 |
| Top-K | 9 | 8.77% | 0.001130 | 0.333371 | 0.006240 | 0.000765 | 0.341506 |
| Wide scans | 4 | 6.03% | 0.005475 | 0.229281 | 0.006066 | 0.057483 | 0.298304 |
| Filters | 10 | 3.45% | 0.001626 | 0.131139 | 0.005677 | 0.000659 | 0.139100 |
| Lookups | 9 | 2.36% | 0.015762 | 0.089586 | 0.012488 | 0.150243 | 0.268080 |
| Distinct | 5 | 1.56% | 0.000611 | 0.059204 | 0.002554 | 0.000291 | 0.062660 |
| Sets | 2 | 1.33% | 0.000290 | 0.050682 | 0.001139 | 0.000122 | 0.052233 |
| Windows | 1 | 0.31% | 0.000150 | 0.011748 | 0.000544 | 0.000055 | 0.012496 |
| **All common answers** | 109 | 100.00% | 0.040179 | 3.801397 | 0.091846 | 0.259198 | 4.192620 |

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
| Standard (80) | 2.439255 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.417740 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.335624 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.417740 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.824684 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.775815 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 0.341506 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.298304 | 0.245560 | 0.386887 | 0.254965 |
| Lookups (9) | 0.268080 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139100 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062660 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052233 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012496 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.417740 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.891030 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.591125 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.471685 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.335624 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.270363 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.215051 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.457294 | 0.115631 |
| Including session setup | 4.511398 | 4.642567 | 0.131169 |

**Drop** on the SQL-through-Arrow total.
