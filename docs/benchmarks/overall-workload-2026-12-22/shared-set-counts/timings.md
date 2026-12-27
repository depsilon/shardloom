## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014576 | 0.014607 | 0.014702 | 0.014735 |
| Context creation | 0.158408 | 0.156429 | 0.156469 | 0.158592 |
| Registration | 0.000914 | 0.000888 | 0.000903 | 0.000909 |
| Session setup | 0.173898 | 0.171924 | 0.172074 | 0.174236 |
| SQL declaration | 0.042789 | 0.043767 | 0.042626 | 0.042431 |
| Engine execution | 6.469429 | 11.351562 | 9.463213 | 6.092083 |
| Other work inside `collect()` | 0.078083 | 0.192981 | 0.068141 | 0.063321 |
| Public `collect()` | 6.547512 | 11.544543 | 9.531354 | 6.155405 |
| Arrow export | 0.280370 | 0.270115 | 0.273838 | 0.277421 |
| Execution through Arrow | 6.827882 | 11.814658 | 9.805191 | 6.432826 |
| **SQL through Arrow** | 6.870670 | 11.858425 | 9.847817 | 6.475256 |
| **With session setup** | 7.044568 | 12.030349 | 10.019892 | 6.649493 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077648 | 0.451054 | 0.320398 | 0.207578 |
| Filters | 10 | 0.135078 | 0.242665 | 0.184690 | 0.088725 |
| Grouping | 25 | 0.911001 | 1.699915 | 1.474771 | 0.940400 |
| Distinct | 5 | 0.168432 | 0.182484 | 0.203124 | 0.156211 |
| Top-K | 9 | 0.352448 | 1.214247 | 1.140906 | 0.632427 |
| Joins | 24 | 1.330834 | 3.313411 | 1.851219 | 1.248405 |
| Sets | 2 | 0.160132 | 0.202427 | 0.184773 | 0.149317 |
| Windows | 1 | 0.039519 | 0.094344 | 0.040201 | 0.041531 |
| Wide scans | 4 | 0.601445 | 0.000740 | 0.780821 | 0.454197 |
| TPC-H | 22 | 2.692892 | 3.950277 | 3.282309 | 2.173291 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233607 | 0.617768 | 0.469442 | 0.360406 |
| Filters | 10 | 0.142542 | 0.257526 | 0.191461 | 0.095157 |
| Grouping | 25 | 0.979054 | 1.782551 | 1.541503 | 1.006067 |
| Distinct | 5 | 0.171905 | 0.189577 | 0.206173 | 0.159242 |
| Top-K | 9 | 0.360487 | 1.237759 | 1.147624 | 0.638439 |
| Joins | 24 | 1.349801 | 3.349204 | 1.868136 | 1.265035 |
| Sets | 2 | 0.161713 | 0.205305 | 0.186245 | 0.151318 |
| Windows | 1 | 0.040239 | 0.095728 | 0.040829 | 0.042152 |
| Wide scans | 4 | 0.658840 | 0.064700 | 0.836165 | 0.508852 |
| TPC-H | 22 | 2.772482 | 4.058308 | 3.360240 | 2.248588 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014576 | 0.014607 | 0.014702 | 0.014735 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158408 | 0.156429 | 0.156469 | 0.158592 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000914 | 0.000888 | 0.000903 | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173898 | 0.171924 | 0.172074 | 0.174236 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037754 | 0.039039 | 0.038015 | 0.037552 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.067452 | 10.821519 | 8.980330 | 5.691843 | — | — | — |
| Other work inside `collect()` | 0.075942 | 0.188695 | 0.066259 | 0.061470 | — | — | — |
| Public `collect()` | 6.143394 | 11.010214 | 9.046589 | 5.753313 | 2.318495 | — | — |
| Arrow export | 0.232116 | 0.222140 | 0.225642 | 0.230100 | 0.214507 | — | — |
| Execution through Arrow | 6.375511 | 11.232354 | 9.272231 | 5.983413 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.413264 | 11.271393 | 9.310246 | 6.020964 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.587162 | 11.443317 | 9.482320 | 6.195201 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014576 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158408 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173898 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037754 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.067452 | — | — | — |
| Other work inside `collect()` | 0.075942 | — | — | — |
| Public `collect()` | 6.143394 | 2.318495 | — | — |
| Arrow export | 0.232116 | 0.214507 | — | — |
| Execution through Arrow | 6.375511 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.413264 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.587162 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.601699 | 0.332927 | 1.268773 | 30.8% |
| Direct joins, outer joins and fanout | 22 | 1.035248 | 0.429731 | 0.605517 | 14.7% |
| Repeated inputs and subqueries | 9 | 0.767565 | 0.192092 | 0.575473 | 14.0% |
| Grouping and DISTINCT | 30 | 1.201353 | 0.638792 | 0.562561 | 13.7% |
| Wide scans | 4 | 0.658840 | 0.204993 | 0.453847 | 11.0% |
| Lookups and filters | 19 | 0.376149 | 0.158682 | 0.217467 | 5.3% |
| Decimal and conditional reductions | 2 | 0.209971 | 0.032820 | 0.177152 | 4.3% |
| Sets | 2 | 0.161713 | 0.036130 | 0.125583 | 3.0% |
| Top-K | 9 | 0.360487 | 0.263112 | 0.097375 | 2.4% |
| Windows | 1 | 0.040239 | 0.004359 | 0.035880 | 0.9% |
| **All common answers** | 109 | 6.413264 | 2.293637 | 4.119627 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 38.29% | 0.003915 | 2.323508 | 0.019197 | 0.001782 | 2.348403 |
| Joins | 24 | 21.93% | 0.003297 | 1.330834 | 0.014165 | 0.001506 | 1.349801 |
| Grouping | 24 | 14.48% | 0.007580 | 0.878408 | 0.013562 | 0.046176 | 0.945727 |
| Wide scans | 4 | 9.91% | 0.004914 | 0.601445 | 0.004526 | 0.047955 | 0.658840 |
| Top-K | 9 | 5.81% | 0.001118 | 0.352448 | 0.006173 | 0.000747 | 0.360487 |
| Distinct | 5 | 2.78% | 0.000613 | 0.168432 | 0.002545 | 0.000314 | 0.171905 |
| Sets | 2 | 2.64% | 0.000279 | 0.160132 | 0.001190 | 0.000112 | 0.161713 |
| Filters | 10 | 2.23% | 0.001454 | 0.135078 | 0.005384 | 0.000626 | 0.142542 |
| Lookups | 9 | 1.28% | 0.014440 | 0.077648 | 0.008674 | 0.132845 | 0.233607 |
| Windows | 1 | 0.65% | 0.000141 | 0.039519 | 0.000525 | 0.000054 | 0.040239 |
| **All common answers** | 109 | 100.00% | 0.037754 | 6.067452 | 0.075942 | 0.232116 | 6.413264 |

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
| Standard (80) | 3.671583 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.348403 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.393278 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.348403 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.349801 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.945727 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.658840 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.360487 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233607 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.171905 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.161713 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142542 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040239 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.348403 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.096978 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.067238 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.835422 | 0.436603 | 0.714045 | 0.591200 |
| Event analytics mix (11) | 0.402891 | 0.102966 | 0.135910 | 0.143847 |
| Constrained memory (8) | 0.393278 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.269053 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.835060 | 6.870670 | 0.035610 |
| Including session setup | 7.006934 | 7.044568 | 0.037634 |

**Drop** on the SQL-through-Arrow total.
