## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014616 | 0.014548 | 0.014530 | 0.014490 |
| Context creation | 0.155691 | 0.156561 | 0.155892 | 0.155943 |
| Registration | 0.000891 | 0.000898 | 0.000896 | 0.000895 |
| Session setup | 0.171198 | 0.172007 | 0.171319 | 0.171328 |
| SQL declaration | 0.043650 | 0.044891 | 0.043091 | 0.042979 |
| Engine execution | 4.082475 | 7.007396 | 5.538974 | 3.512300 |
| Other work inside `collect()` | 0.084821 | 0.204243 | 0.074475 | 0.069281 |
| Public `collect()` | 4.167296 | 7.211639 | 5.613449 | 3.581581 |
| Arrow export | 0.272199 | 0.269421 | 0.269265 | 0.279060 |
| Execution through Arrow | 4.439496 | 7.481060 | 5.882714 | 3.860641 |
| **SQL through Arrow** | 4.483146 | 7.525951 | 5.925806 | 3.903620 |
| **With session setup** | 4.654343 | 7.697958 | 6.097124 | 4.074948 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077380 | 0.485110 | 0.323316 | 0.206733 |
| Filters | 10 | 0.130411 | 0.267133 | 0.159125 | 0.082472 |
| Grouping | 25 | 0.733260 | 1.170442 | 1.032200 | 0.680358 |
| Distinct | 5 | 0.058622 | 0.088949 | 0.061203 | 0.038884 |
| Top-K | 9 | 0.314368 | 0.576272 | 0.808541 | 0.303034 |
| Joins | 24 | 0.829455 | 1.549306 | 1.036625 | 0.761062 |
| Sets | 2 | 0.050799 | 0.057052 | 0.048104 | 0.027790 |
| Windows | 1 | 0.011964 | 0.043684 | 0.013637 | 0.014276 |
| Wide scans | 4 | 0.300271 | 0.000714 | 0.000420 | 0.136347 |
| TPC-H | 22 | 1.575945 | 2.768735 | 2.055804 | 1.261344 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233749 | 0.656109 | 0.475817 | 0.367026 |
| Filters | 10 | 0.138180 | 0.281865 | 0.165842 | 0.089019 |
| Grouping | 25 | 0.803524 | 1.258014 | 1.100337 | 0.747977 |
| Distinct | 5 | 0.062166 | 0.095989 | 0.064237 | 0.041796 |
| Top-K | 9 | 0.322481 | 0.601270 | 0.815274 | 0.309179 |
| Joins | 24 | 0.848857 | 1.585198 | 1.053736 | 0.777528 |
| Sets | 2 | 0.052290 | 0.059955 | 0.049453 | 0.029696 |
| Windows | 1 | 0.012714 | 0.045046 | 0.014291 | 0.014911 |
| Wide scans | 4 | 0.353914 | 0.066815 | 0.051954 | 0.188073 |
| TPC-H | 22 | 1.655271 | 2.875690 | 2.134864 | 1.338415 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014616 | 0.014548 | 0.014530 | 0.014490 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155691 | 0.156561 | 0.155892 | 0.155943 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000891 | 0.000898 | 0.000896 | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171198 | 0.172007 | 0.171319 | 0.171328 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038877 | 0.040115 | 0.038046 | 0.037965 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.875341 | 6.702420 | 5.266456 | 3.320618 | — | — | — |
| Other work inside `collect()` | 0.081743 | 0.198904 | 0.071500 | 0.066455 | — | — | — |
| Public `collect()` | 3.957084 | 6.901324 | 5.337957 | 3.387073 | 2.318495 | — | — |
| Arrow export | 0.225037 | 0.224374 | 0.221593 | 0.231195 | 0.214507 | — | — |
| Execution through Arrow | 4.182121 | 7.125698 | 5.559550 | 3.618269 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.220998 | 7.165813 | 5.597596 | 3.656234 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.392196 | 7.337820 | 5.768914 | 3.827562 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014616 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155691 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000891 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171198 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038877 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.875341 | — | — | — |
| Other work inside `collect()` | 0.081743 | — | — | — |
| Public `collect()` | 3.957084 | 2.318495 | — | — |
| Arrow export | 0.225037 | 0.214507 | — | — |
| Execution through Arrow | 4.182121 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.220998 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.392196 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.871778 | 0.332927 | 0.538851 | 28.0% |
| Direct joins, outer joins and fanout | 22 | 0.736449 | 0.429731 | 0.306718 | 15.9% |
| Repeated inputs and subqueries | 9 | 0.462514 | 0.192092 | 0.270422 | 14.0% |
| Grouping and DISTINCT | 30 | 0.878247 | 0.638792 | 0.239455 | 12.4% |
| Lookups and filters | 19 | 0.371929 | 0.158682 | 0.213247 | 11.1% |
| Wide scans | 4 | 0.353914 | 0.204993 | 0.148921 | 7.7% |
| Decimal and conditional reductions | 2 | 0.158682 | 0.032820 | 0.125862 | 6.5% |
| Top-K | 9 | 0.322481 | 0.263112 | 0.059369 | 3.1% |
| Sets | 2 | 0.052290 | 0.036130 | 0.016160 | 0.8% |
| Windows | 1 | 0.012714 | 0.004359 | 0.008355 | 0.4% |
| **All common answers** | 109 | 4.220998 | 2.293637 | 1.927361 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.21% | 0.003934 | 1.403123 | 0.019269 | 0.001802 | 1.428129 |
| Joins | 24 | 21.40% | 0.003407 | 0.829455 | 0.014446 | 0.001550 | 0.848857 |
| Grouping | 24 | 18.04% | 0.007733 | 0.698948 | 0.014733 | 0.047104 | 0.768518 |
| Top-K | 9 | 8.11% | 0.001135 | 0.314368 | 0.006218 | 0.000760 | 0.322481 |
| Wide scans | 4 | 7.75% | 0.005332 | 0.300271 | 0.005455 | 0.042855 | 0.353914 |
| Filters | 10 | 3.37% | 0.001541 | 0.130411 | 0.005578 | 0.000650 | 0.138180 |
| Lookups | 9 | 2.00% | 0.014758 | 0.077380 | 0.011776 | 0.129835 | 0.233749 |
| Distinct | 5 | 1.51% | 0.000623 | 0.058622 | 0.002613 | 0.000308 | 0.062166 |
| Sets | 2 | 1.31% | 0.000266 | 0.050799 | 0.001108 | 0.000117 | 0.052290 |
| Windows | 1 | 0.31% | 0.000148 | 0.011964 | 0.000547 | 0.000056 | 0.012714 |
| **All common answers** | 109 | 100.00% | 0.038877 | 3.875341 | 0.081743 | 0.225037 | 4.220998 |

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
| Standard (80) | 2.467850 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.428129 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.325019 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.428129 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.848857 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.768518 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353914 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.322481 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233749 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138180 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062166 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052290 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012714 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.428129 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.852221 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.613490 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.521049 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.325019 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.266146 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214944 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.451159 | 4.483146 | 0.031987 |
| Including session setup | 4.622379 | 4.654343 | 0.031964 |

**Drop** on the SQL-through-Arrow total.
