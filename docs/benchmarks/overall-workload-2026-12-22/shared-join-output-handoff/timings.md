## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014781 | 0.014480 | 0.014683 | 0.014615 |
| Context creation | 0.157978 | 0.155262 | 0.156943 | 0.157117 |
| Registration | 0.000902 | 0.000902 | 0.000888 | 0.000898 |
| Session setup | 0.173661 | 0.170644 | 0.172514 | 0.172630 |
| SQL declaration | 0.042913 | 0.044863 | 0.043829 | 0.043076 |
| Engine execution | 3.964848 | 6.785182 | 5.365238 | 3.372324 |
| Other work inside `collect()` | 0.085273 | 0.206187 | 0.076533 | 0.070181 |
| Public `collect()` | 4.050122 | 6.991370 | 5.441771 | 3.442505 |
| Arrow export | 0.274363 | 0.265873 | 0.271078 | 0.284897 |
| Execution through Arrow | 4.324485 | 7.257243 | 5.712849 | 3.727402 |
| **SQL through Arrow** | 4.367397 | 7.302106 | 5.756679 | 3.770478 |
| **With session setup** | 4.541058 | 7.472750 | 5.929193 | 3.943109 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079162 | 0.476531 | 0.321543 | 0.196193 |
| Filters | 10 | 0.131960 | 0.259761 | 0.160434 | 0.082693 |
| Grouping | 25 | 0.731340 | 1.147869 | 1.032046 | 0.682760 |
| Distinct | 5 | 0.059144 | 0.090005 | 0.061423 | 0.037902 |
| Top-K | 9 | 0.317537 | 0.569369 | 0.809393 | 0.297564 |
| Joins | 24 | 0.796167 | 1.511785 | 0.954687 | 0.710991 |
| Sets | 2 | 0.050129 | 0.056755 | 0.048379 | 0.028200 |
| Windows | 1 | 0.011873 | 0.042851 | 0.013553 | 0.013999 |
| Wide scans | 4 | 0.300044 | 0.000710 | 0.000424 | 0.134418 |
| TPC-H | 22 | 1.487492 | 2.629545 | 1.963354 | 1.187604 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237951 | 0.646474 | 0.475846 | 0.360656 |
| Filters | 10 | 0.139499 | 0.274795 | 0.167457 | 0.089437 |
| Grouping | 25 | 0.801214 | 1.234446 | 1.100115 | 0.752847 |
| Distinct | 5 | 0.062625 | 0.097203 | 0.064591 | 0.040810 |
| Top-K | 9 | 0.325557 | 0.594083 | 0.816403 | 0.303603 |
| Joins | 24 | 0.815563 | 1.547662 | 0.972801 | 0.728312 |
| Sets | 2 | 0.051654 | 0.059780 | 0.049805 | 0.030039 |
| Windows | 1 | 0.012601 | 0.044343 | 0.014240 | 0.014674 |
| Wide scans | 4 | 0.353355 | 0.067284 | 0.052722 | 0.186426 |
| TPC-H | 22 | 1.567379 | 2.736035 | 2.042699 | 1.263674 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014781 | 0.014480 | 0.014683 | 0.014615 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157978 | 0.155262 | 0.156943 | 0.157117 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000902 | 0.000902 | 0.000888 | 0.000898 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173661 | 0.170644 | 0.172514 | 0.172630 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038140 | 0.040050 | 0.039020 | 0.038336 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.758711 | 6.484544 | 5.091633 | 3.180357 | — | — | — |
| Other work inside `collect()` | 0.082126 | 0.200766 | 0.073435 | 0.067350 | — | — | — |
| Public `collect()` | 3.840836 | 6.685310 | 5.165068 | 3.247707 | 2.318495 | — | — |
| Arrow export | 0.227087 | 0.221226 | 0.222970 | 0.237904 | 0.214507 | — | — |
| Execution through Arrow | 4.067923 | 6.906536 | 5.388038 | 3.485611 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.106063 | 6.946586 | 5.427059 | 3.523947 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.279724 | 7.117230 | 5.599573 | 3.696577 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014781 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157978 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173661 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038140 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.758711 | — | — | — |
| Other work inside `collect()` | 0.082126 | — | — | — |
| Public `collect()` | 3.840836 | 2.318495 | — | — |
| Arrow export | 0.227087 | 0.214507 | — | — |
| Execution through Arrow | 4.067923 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.106063 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.279724 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.788355 | 0.332927 | 0.455428 | 25.1% |
| Direct joins, outer joins and fanout | 22 | 0.744302 | 0.429731 | 0.314571 | 17.4% |
| Repeated inputs and subqueries | 9 | 0.450874 | 0.192092 | 0.258782 | 14.3% |
| Grouping and DISTINCT | 30 | 0.877063 | 0.638792 | 0.238271 | 13.1% |
| Lookups and filters | 19 | 0.377449 | 0.158682 | 0.218767 | 12.1% |
| Wide scans | 4 | 0.353355 | 0.204993 | 0.148362 | 8.2% |
| Decimal and conditional reductions | 2 | 0.124852 | 0.032820 | 0.092033 | 5.1% |
| Top-K | 9 | 0.325557 | 0.263112 | 0.062445 | 3.4% |
| Sets | 2 | 0.051654 | 0.036130 | 0.015523 | 0.9% |
| Windows | 1 | 0.012601 | 0.004359 | 0.008242 | 0.5% |
| **All common answers** | 109 | 4.106063 | 2.293637 | 1.812426 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.00% | 0.003973 | 1.315629 | 0.019623 | 0.001818 | 1.341043 |
| Joins | 24 | 21.18% | 0.003360 | 0.796167 | 0.014481 | 0.001555 | 0.815563 |
| Grouping | 24 | 18.55% | 0.007629 | 0.697065 | 0.014728 | 0.046794 | 0.766216 |
| Top-K | 9 | 8.45% | 0.001109 | 0.317537 | 0.006174 | 0.000736 | 0.325557 |
| Wide scans | 4 | 7.98% | 0.004976 | 0.300044 | 0.005528 | 0.042807 | 0.353355 |
| Filters | 10 | 3.51% | 0.001459 | 0.131960 | 0.005474 | 0.000606 | 0.139499 |
| Lookups | 9 | 2.11% | 0.014612 | 0.079162 | 0.011900 | 0.132276 | 0.237951 |
| Distinct | 5 | 1.57% | 0.000605 | 0.059144 | 0.002563 | 0.000313 | 0.062625 |
| Sets | 2 | 1.33% | 0.000275 | 0.050129 | 0.001126 | 0.000124 | 0.051654 |
| Windows | 1 | 0.32% | 0.000141 | 0.011873 | 0.000528 | 0.000058 | 0.012601 |
| **All common answers** | 109 | 100.00% | 0.038140 | 3.758711 | 0.082126 | 0.227087 | 4.106063 |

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
| Standard (80) | 2.441517 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.341043 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.323503 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.341043 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.815563 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.766216 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353355 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.325557 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237951 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139499 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062625 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051654 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012601 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.341043 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.860930 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.581873 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.520961 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.323503 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263876 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213877 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.367397 | 0.025735 |
| Including session setup | 4.511398 | 4.541058 | 0.029660 |

**Drop** on the SQL-through-Arrow total.
