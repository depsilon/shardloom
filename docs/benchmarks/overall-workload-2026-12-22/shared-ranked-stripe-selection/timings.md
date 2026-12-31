## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014825 | 0.014595 | 0.014706 | 0.014665 |
| Context creation | 0.157289 | 0.156284 | 0.156984 | 0.157907 |
| Registration | 0.000893 | 0.000893 | 0.000899 | 0.000908 |
| Session setup | 0.173007 | 0.171772 | 0.172589 | 0.173480 |
| SQL declaration | 0.043390 | 0.045289 | 0.042884 | 0.042709 |
| Engine execution | 4.548268 | 7.870874 | 6.145627 | 3.953350 |
| Other work inside `collect()` | 0.084466 | 0.206183 | 0.074543 | 0.069019 |
| Public `collect()` | 4.632733 | 8.077057 | 6.220170 | 4.022368 |
| Arrow export | 0.270574 | 0.269584 | 0.269025 | 0.276498 |
| Execution through Arrow | 4.903308 | 8.346641 | 6.489195 | 4.298867 |
| **SQL through Arrow** | 4.946698 | 8.391931 | 6.532079 | 4.341576 |
| **With session setup** | 5.119705 | 8.563703 | 6.704668 | 4.515056 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077818 | 0.484589 | 0.320856 | 0.210883 |
| Filters | 10 | 0.130099 | 0.268194 | 0.158420 | 0.081935 |
| Grouping | 25 | 0.725352 | 1.167419 | 1.025639 | 0.681909 |
| Distinct | 5 | 0.058248 | 0.088818 | 0.061357 | 0.039506 |
| Top-K | 9 | 0.314357 | 0.582730 | 0.577035 | 0.305290 |
| Joins | 24 | 0.965004 | 2.105294 | 1.123191 | 0.857359 |
| Sets | 2 | 0.050640 | 0.057696 | 0.048231 | 0.029191 |
| Windows | 1 | 0.012138 | 0.043689 | 0.013620 | 0.014463 |
| Wide scans | 4 | 0.298167 | 0.000710 | 0.452640 | 0.141455 |
| TPC-H | 22 | 1.916443 | 3.071736 | 2.364638 | 1.591360 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233896 | 0.655670 | 0.474561 | 0.369714 |
| Filters | 10 | 0.137632 | 0.283201 | 0.165131 | 0.088492 |
| Grouping | 25 | 0.794431 | 1.254551 | 1.092325 | 0.749080 |
| Distinct | 5 | 0.061696 | 0.095903 | 0.064449 | 0.042401 |
| Top-K | 9 | 0.322423 | 0.607818 | 0.583764 | 0.311303 |
| Joins | 24 | 0.984094 | 2.141303 | 1.140440 | 0.873918 |
| Sets | 2 | 0.052164 | 0.060614 | 0.049576 | 0.031033 |
| Windows | 1 | 0.012902 | 0.045156 | 0.014266 | 0.015116 |
| Wide scans | 4 | 0.351551 | 0.067428 | 0.505121 | 0.192821 |
| TPC-H | 22 | 1.995909 | 3.180286 | 2.442447 | 1.667698 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014825 | 0.014595 | 0.014706 | 0.014665 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157289 | 0.156284 | 0.156984 | 0.157907 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000893 | 0.000893 | 0.000899 | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173007 | 0.171772 | 0.172589 | 0.173480 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038401 | 0.040343 | 0.038086 | 0.037878 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.280643 | 7.467350 | 5.809852 | 3.705384 | — | — | — |
| Other work inside `collect()` | 0.081326 | 0.200842 | 0.071648 | 0.066140 | — | — | — |
| Public `collect()` | 4.361969 | 7.668192 | 5.881500 | 3.771524 | 2.318495 | — | — |
| Arrow export | 0.223712 | 0.223198 | 0.222138 | 0.229347 | 0.214507 | — | — |
| Execution through Arrow | 4.585681 | 7.891390 | 6.103638 | 4.000871 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.624082 | 7.931734 | 6.141724 | 4.038749 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.797088 | 8.103506 | 6.314313 | 4.212229 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014825 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157289 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000893 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173007 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038401 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.280643 | — | — | — |
| Other work inside `collect()` | 0.081326 | — | — | — |
| Public `collect()` | 4.361969 | 2.318495 | — | — |
| Arrow export | 0.223712 | 0.214507 | — | — |
| Execution through Arrow | 4.585681 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.624082 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.797088 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.218402 | 0.332927 | 0.885475 | 38.0% |
| Repeated inputs and subqueries | 9 | 0.515987 | 0.192092 | 0.323895 | 13.9% |
| Direct joins, outer joins and fanout | 22 | 0.751829 | 0.429731 | 0.322098 | 13.8% |
| Grouping and DISTINCT | 30 | 0.869088 | 0.638792 | 0.230297 | 9.9% |
| Lookups and filters | 19 | 0.371529 | 0.158682 | 0.212847 | 9.1% |
| Wide scans | 4 | 0.351551 | 0.204993 | 0.146558 | 6.3% |
| Decimal and conditional reductions | 2 | 0.158208 | 0.032820 | 0.125388 | 5.4% |
| Top-K | 9 | 0.322423 | 0.263112 | 0.059312 | 2.5% |
| Sets | 2 | 0.052164 | 0.036130 | 0.016033 | 0.7% |
| Windows | 1 | 0.012902 | 0.004359 | 0.008543 | 0.4% |
| **All common answers** | 109 | 4.624082 | 2.293637 | 2.330444 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.32% | 0.004018 | 1.683254 | 0.019326 | 0.001846 | 1.708444 |
| Joins | 24 | 22.54% | 0.003319 | 0.965004 | 0.014276 | 0.001495 | 0.984094 |
| Grouping | 24 | 16.14% | 0.007840 | 0.690916 | 0.014634 | 0.045890 | 0.759280 |
| Top-K | 9 | 7.34% | 0.001125 | 0.314357 | 0.006190 | 0.000751 | 0.322423 |
| Wide scans | 4 | 6.97% | 0.004973 | 0.298167 | 0.005519 | 0.042891 | 0.351551 |
| Filters | 10 | 3.04% | 0.001468 | 0.130099 | 0.005449 | 0.000617 | 0.137632 |
| Lookups | 9 | 1.82% | 0.014640 | 0.077818 | 0.011697 | 0.129741 | 0.233896 |
| Distinct | 5 | 1.36% | 0.000601 | 0.058248 | 0.002543 | 0.000304 | 0.061696 |
| Sets | 2 | 1.18% | 0.000263 | 0.050640 | 0.001138 | 0.000123 | 0.052164 |
| Windows | 1 | 0.28% | 0.000154 | 0.012138 | 0.000554 | 0.000055 | 0.012902 |
| **All common answers** | 109 | 100.00% | 0.038401 | 4.280643 | 0.081326 | 0.223712 | 4.624082 |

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
| Standard (80) | 2.597673 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.708444 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.317964 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.708444 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.984094 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.759280 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.351551 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.322423 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233896 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137632 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061696 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052164 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012902 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.708444 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.845023 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.757229 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.517770 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.317964 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263311 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214339 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.927960 | 4.946698 | 0.018738 |
| Including session setup | 5.102056 | 5.119705 | 0.017649 |

**Drop** on the SQL-through-Arrow total.
