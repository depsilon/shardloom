## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014592 | 0.014664 | 0.014692 | 0.014841 |
| Context creation | 0.157530 | 0.157440 | 0.157212 | 0.159676 |
| Registration | 0.000896 | 0.000892 | 0.000901 | 0.000910 |
| Session setup | 0.173018 | 0.172995 | 0.172805 | 0.175426 |
| SQL declaration | 0.043728 | 0.045196 | 0.043350 | 0.043248 |
| Engine execution | 4.866686 | 8.206519 | 6.986564 | 4.466985 |
| Other work inside `collect()` | 0.084988 | 0.207477 | 0.075833 | 0.069472 |
| Public `collect()` | 4.951674 | 8.413996 | 7.062397 | 4.536457 |
| Arrow export | 0.275951 | 0.271346 | 0.276823 | 0.282294 |
| Execution through Arrow | 5.227625 | 8.685342 | 7.339220 | 4.818751 |
| **SQL through Arrow** | 5.271353 | 8.730538 | 7.382570 | 4.861999 |
| **With session setup** | 5.444371 | 8.903533 | 7.555375 | 5.037425 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078580 | 0.475359 | 0.319315 | 0.207480 |
| Filters | 10 | 0.131660 | 0.268844 | 0.159727 | 0.081338 |
| Grouping | 25 | 0.758217 | 1.195419 | 1.164111 | 0.771057 |
| Distinct | 5 | 0.059082 | 0.088324 | 0.061712 | 0.038911 |
| Top-K | 9 | 0.331798 | 0.587994 | 0.954808 | 0.449512 |
| Joins | 24 | 0.997619 | 2.152910 | 1.187465 | 0.887209 |
| Sets | 2 | 0.050551 | 0.056241 | 0.048491 | 0.029756 |
| Windows | 1 | 0.011870 | 0.043752 | 0.013547 | 0.014045 |
| Wide scans | 4 | 0.300508 | 0.000734 | 0.456634 | 0.134074 |
| TPC-H | 22 | 2.146801 | 3.336941 | 2.620754 | 1.853604 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237241 | 0.646670 | 0.476035 | 0.368797 |
| Filters | 10 | 0.139296 | 0.284003 | 0.166599 | 0.087986 |
| Grouping | 25 | 0.828024 | 1.282513 | 1.233924 | 0.841087 |
| Distinct | 5 | 0.062632 | 0.095494 | 0.064806 | 0.041810 |
| Top-K | 9 | 0.340029 | 0.612789 | 0.961630 | 0.455465 |
| Joins | 24 | 1.017069 | 2.188983 | 1.205056 | 0.903848 |
| Sets | 2 | 0.052037 | 0.059240 | 0.049837 | 0.031611 |
| Windows | 1 | 0.012621 | 0.045220 | 0.014195 | 0.014692 |
| Wide scans | 4 | 0.354757 | 0.067906 | 0.509225 | 0.185910 |
| TPC-H | 22 | 2.227647 | 3.447721 | 2.701263 | 1.930794 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014592 | 0.014664 | 0.014692 | 0.014841 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157530 | 0.157440 | 0.157212 | 0.159676 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000896 | 0.000892 | 0.000901 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173018 | 0.172995 | 0.172805 | 0.175426 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038992 | 0.040392 | 0.038579 | 0.038441 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.478690 | 7.676766 | 6.514784 | 4.093626 | — | — | — |
| Other work inside `collect()` | 0.081919 | 0.201924 | 0.072878 | 0.066648 | — | — | — |
| Public `collect()` | 4.560608 | 7.878690 | 6.587662 | 4.160274 | 2.318495 | — | — |
| Arrow export | 0.227593 | 0.223258 | 0.227776 | 0.234412 | 0.214507 | — | — |
| Execution through Arrow | 4.788202 | 8.101947 | 6.815438 | 4.394686 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.827194 | 8.142339 | 6.854017 | 4.433127 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.000212 | 8.315335 | 7.026822 | 4.608553 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014592 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157530 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173018 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038992 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.478690 | — | — | — |
| Other work inside `collect()` | 0.081919 | — | — | — |
| Public `collect()` | 4.560608 | 2.318495 | — | — |
| Arrow export | 0.227593 | 0.214507 | — | — |
| Execution through Arrow | 4.788202 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.827194 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.000212 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.221313 | 0.332927 | 0.888387 | 35.1% |
| Direct joins, outer joins and fanout | 22 | 0.815075 | 0.429731 | 0.385344 | 15.2% |
| Repeated inputs and subqueries | 9 | 0.531841 | 0.192092 | 0.339749 | 13.4% |
| Grouping and DISTINCT | 30 | 0.914597 | 0.638792 | 0.275805 | 10.9% |
| Lookups and filters | 19 | 0.376537 | 0.158682 | 0.217855 | 8.6% |
| Decimal and conditional reductions | 2 | 0.208386 | 0.032820 | 0.175567 | 6.9% |
| Wide scans | 4 | 0.354757 | 0.204993 | 0.149763 | 5.9% |
| Top-K | 9 | 0.340029 | 0.263112 | 0.076917 | 3.0% |
| Sets | 2 | 0.052037 | 0.036130 | 0.015907 | 0.6% |
| Windows | 1 | 0.012621 | 0.004359 | 0.008262 | 0.3% |
| **All common answers** | 109 | 4.827194 | 2.293637 | 2.533557 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.02% | 0.004098 | 1.792171 | 0.019453 | 0.001857 | 1.817580 |
| Joins | 24 | 22.27% | 0.003441 | 0.997619 | 0.014477 | 0.001532 | 1.017069 |
| Grouping | 24 | 16.18% | 0.007784 | 0.724851 | 0.014668 | 0.046630 | 0.793933 |
| Top-K | 9 | 7.41% | 0.001161 | 0.331798 | 0.006309 | 0.000760 | 0.340029 |
| Wide scans | 4 | 6.71% | 0.005242 | 0.300508 | 0.005552 | 0.043456 | 0.354757 |
| Filters | 10 | 2.94% | 0.001508 | 0.131660 | 0.005503 | 0.000625 | 0.139296 |
| Lookups | 9 | 1.75% | 0.014707 | 0.078580 | 0.011707 | 0.132247 | 0.237241 |
| Distinct | 5 | 1.32% | 0.000638 | 0.059082 | 0.002603 | 0.000308 | 0.062632 |
| Sets | 2 | 1.13% | 0.000265 | 0.050551 | 0.001103 | 0.000119 | 0.052037 |
| Windows | 1 | 0.27% | 0.000149 | 0.011870 | 0.000542 | 0.000060 | 0.012621 |
| **All common answers** | 109 | 100.00% | 0.038992 | 4.478690 | 0.081919 | 0.227593 | 4.827194 |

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
| Standard (80) | 2.673212 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.817580 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.336403 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.817580 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.017069 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.793933 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.354757 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.340029 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237241 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139296 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062632 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052037 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012621 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.817580 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.885120 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.776186 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.532350 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.336403 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.259519 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.220036 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.368258 | 5.271353 | -0.096906 |
| Including session setup | 5.540454 | 5.444371 | -0.096083 |

**Retain** on the SQL-through-Arrow total.
