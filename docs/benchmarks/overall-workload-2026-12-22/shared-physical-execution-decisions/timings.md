## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015033 | 0.014972 | 0.014836 | 0.015401 |
| Context creation | 0.162603 | 0.161521 | 0.160688 | 0.166280 |
| Registration | 0.000922 | 0.000911 | 0.000927 | 0.000915 |
| Session setup | 0.178559 | 0.177404 | 0.176451 | 0.182596 |
| SQL declaration | 0.045565 | 0.047658 | 0.045591 | 0.046253 |
| Engine execution | 4.008301 | 7.053283 | 5.152693 | 3.572493 |
| Other work inside `collect()` | 0.090325 | 0.228296 | 0.081847 | 0.075274 |
| Public `collect()` | 4.098626 | 7.281579 | 5.234540 | 3.647767 |
| Arrow export | 0.289056 | 0.279277 | 0.277292 | 0.299238 |
| Execution through Arrow | 4.387682 | 7.560856 | 5.511832 | 3.947004 |
| **SQL through Arrow** | 4.433248 | 7.608514 | 5.557423 | 3.993258 |
| **With session setup** | 4.611806 | 7.785918 | 5.733875 | 4.175854 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.081309 | 0.493912 | 0.288931 | 0.228117 |
| Filters | 10 | 0.132810 | 0.268850 | 0.148692 | 0.084267 |
| Grouping | 25 | 0.750159 | 1.193628 | 0.990053 | 0.701568 |
| Distinct | 5 | 0.060857 | 0.091728 | 0.058039 | 0.040056 |
| Top-K | 9 | 0.325814 | 0.591150 | 0.738594 | 0.321712 |
| Joins | 24 | 0.811319 | 1.551413 | 0.924028 | 0.744749 |
| Sets | 2 | 0.051317 | 0.059029 | 0.046952 | 0.030206 |
| Windows | 1 | 0.011999 | 0.043115 | 0.013540 | 0.014832 |
| Wide scans | 4 | 0.230104 | 0.000743 | 0.000450 | 0.146239 |
| TPC-H | 22 | 1.552614 | 2.759714 | 1.943414 | 1.260746 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251115 | 0.673918 | 0.446024 | 0.404537 |
| Filters | 10 | 0.141178 | 0.284642 | 0.156466 | 0.091522 |
| Grouping | 25 | 0.823265 | 1.283531 | 1.060937 | 0.771423 |
| Distinct | 5 | 0.064550 | 0.099693 | 0.061710 | 0.043415 |
| Top-K | 9 | 0.334536 | 0.617549 | 0.746080 | 0.328301 |
| Joins | 24 | 0.832325 | 1.599750 | 0.943469 | 0.763192 |
| Sets | 2 | 0.053054 | 0.062247 | 0.048515 | 0.032199 |
| Windows | 1 | 0.012771 | 0.044810 | 0.014299 | 0.015537 |
| Wide scans | 4 | 0.284882 | 0.069324 | 0.054353 | 0.202758 |
| TPC-H | 22 | 1.635572 | 2.873051 | 2.025570 | 1.340375 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015033 | 0.014972 | 0.014836 | 0.015401 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.162603 | 0.161521 | 0.160688 | 0.166280 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000922 | 0.000911 | 0.000927 | 0.000915 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.178559 | 0.177404 | 0.176451 | 0.182596 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040413 | 0.042703 | 0.040564 | 0.041250 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.800007 | 6.747832 | 4.891189 | 3.373759 | — | — | — |
| Other work inside `collect()` | 0.087087 | 0.222787 | 0.078761 | 0.072315 | — | — | — |
| Public `collect()` | 3.887094 | 6.970620 | 4.969950 | 3.446073 | 2.318495 | — | — |
| Arrow export | 0.240067 | 0.233191 | 0.228488 | 0.250802 | 0.214507 | — | — |
| Execution through Arrow | 4.127160 | 7.203810 | 5.198438 | 3.696875 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.167573 | 7.246514 | 5.239003 | 3.738125 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.346132 | 7.423917 | 5.415454 | 3.920721 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015033 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.162603 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000922 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.178559 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040413 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.800007 | — | — | — |
| Other work inside `collect()` | 0.087087 | — | — | — |
| Public `collect()` | 3.887094 | 2.318495 | — | — |
| Arrow export | 0.240067 | 0.214507 | — | — |
| Execution through Arrow | 4.127160 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.167573 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.346132 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.843249 | 0.332927 | 0.510322 | 27.2% |
| Direct joins, outer joins and fanout | 22 | 0.753704 | 0.429731 | 0.323973 | 17.3% |
| Repeated inputs and subqueries | 9 | 0.465167 | 0.192092 | 0.273075 | 14.6% |
| Grouping and DISTINCT | 30 | 0.899894 | 0.638792 | 0.261102 | 13.9% |
| Lookups and filters | 19 | 0.392293 | 0.158682 | 0.233610 | 12.5% |
| Decimal and conditional reductions | 2 | 0.128024 | 0.032820 | 0.095204 | 5.1% |
| Wide scans | 4 | 0.284882 | 0.204993 | 0.079888 | 4.3% |
| Top-K | 9 | 0.334536 | 0.263112 | 0.071424 | 3.8% |
| Sets | 2 | 0.053054 | 0.036130 | 0.016924 | 0.9% |
| Windows | 1 | 0.012771 | 0.004359 | 0.008412 | 0.4% |
| **All common answers** | 109 | 4.167573 | 2.293637 | 1.873936 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.32% | 0.004225 | 1.380087 | 0.020314 | 0.001964 | 1.406591 |
| Joins | 24 | 21.35% | 0.003677 | 0.811319 | 0.015630 | 0.001699 | 0.832325 |
| Grouping | 24 | 18.80% | 0.008246 | 0.714392 | 0.015798 | 0.048136 | 0.786571 |
| Top-K | 9 | 8.57% | 0.001245 | 0.325814 | 0.006673 | 0.000803 | 0.334536 |
| Wide scans | 4 | 6.06% | 0.005313 | 0.230104 | 0.005851 | 0.043614 | 0.284882 |
| Filters | 10 | 3.49% | 0.001664 | 0.132810 | 0.006000 | 0.000703 | 0.141178 |
| Lookups | 9 | 2.14% | 0.014916 | 0.081309 | 0.012263 | 0.142627 | 0.251115 |
| Distinct | 5 | 1.60% | 0.000676 | 0.060857 | 0.002695 | 0.000323 | 0.064550 |
| Sets | 2 | 1.35% | 0.000297 | 0.051317 | 0.001303 | 0.000137 | 0.053054 |
| Windows | 1 | 0.32% | 0.000153 | 0.011999 | 0.000558 | 0.000060 | 0.012771 |
| **All common answers** | 109 | 100.00% | 0.040413 | 3.800007 | 0.087087 | 0.240067 | 4.167573 |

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
| Standard (80) | 2.430043 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.406591 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.330939 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.406591 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.832325 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.786571 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 0.334536 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.284882 | 0.245560 | 0.386887 | 0.254965 |
| Lookups (9) | 0.251115 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.141178 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.064550 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.053054 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012771 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.406591 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.884673 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.596975 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.457693 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.330939 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.273210 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217493 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.433248 | 0.091585 |
| Including session setup | 4.511398 | 4.611806 | 0.100408 |

**Drop** on the SQL-through-Arrow total.
