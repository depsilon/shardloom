## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014599 | 0.014585 | 0.014583 | 0.014531 |
| Context creation | 0.156452 | 0.156203 | 0.156628 | 0.156092 |
| Registration | 0.000906 | 0.000891 | 0.000893 | 0.000889 |
| Session setup | 0.171957 | 0.171679 | 0.172104 | 0.171512 |
| SQL declaration | 0.043200 | 0.045475 | 0.043166 | 0.043122 |
| Engine execution | 4.026775 | 6.947337 | 5.485007 | 3.490785 |
| Other work inside `collect()` | 0.084965 | 0.206574 | 0.075825 | 0.069953 |
| Public `collect()` | 4.111741 | 7.153912 | 5.560831 | 3.560738 |
| Arrow export | 0.272808 | 0.272001 | 0.276263 | 0.278438 |
| Execution through Arrow | 4.384549 | 7.425913 | 5.837095 | 3.839176 |
| **SQL through Arrow** | 4.427749 | 7.471388 | 5.880261 | 3.882299 |
| **With session setup** | 4.599706 | 7.643067 | 6.052364 | 4.053811 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079710 | 0.486540 | 0.319342 | 0.196824 |
| Filters | 10 | 0.130759 | 0.267391 | 0.158729 | 0.082230 |
| Grouping | 25 | 0.734222 | 1.174328 | 1.026857 | 0.678506 |
| Distinct | 5 | 0.059213 | 0.087981 | 0.061043 | 0.038589 |
| Top-K | 9 | 0.318360 | 0.573969 | 0.805064 | 0.300831 |
| Joins | 24 | 0.787488 | 1.511818 | 0.954891 | 0.712443 |
| Sets | 2 | 0.050426 | 0.057760 | 0.047791 | 0.028378 |
| Windows | 1 | 0.011832 | 0.043874 | 0.013670 | 0.014083 |
| Wide scans | 4 | 0.297938 | 0.000724 | 0.000430 | 0.128421 |
| TPC-H | 22 | 1.556825 | 2.742951 | 2.097190 | 1.310480 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235802 | 0.660190 | 0.476491 | 0.358150 |
| Filters | 10 | 0.138491 | 0.282458 | 0.165542 | 0.088897 |
| Grouping | 25 | 0.804719 | 1.262600 | 1.095126 | 0.744824 |
| Distinct | 5 | 0.062691 | 0.095130 | 0.064141 | 0.041544 |
| Top-K | 9 | 0.326323 | 0.598979 | 0.811757 | 0.306778 |
| Joins | 24 | 0.806818 | 1.548146 | 0.972466 | 0.729219 |
| Sets | 2 | 0.051932 | 0.060775 | 0.049169 | 0.030226 |
| Windows | 1 | 0.012540 | 0.045363 | 0.014327 | 0.014748 |
| Wide scans | 4 | 0.352038 | 0.067490 | 0.054689 | 0.180425 |
| TPC-H | 22 | 1.636394 | 2.850256 | 2.176553 | 1.387488 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014599 | 0.014585 | 0.014583 | 0.014531 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156452 | 0.156203 | 0.156628 | 0.156092 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000906 | 0.000891 | 0.000893 | 0.000889 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171957 | 0.171679 | 0.172104 | 0.171512 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038357 | 0.040573 | 0.038330 | 0.038182 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.821110 | 6.643762 | 5.213750 | 3.297383 | — | — | — |
| Other work inside `collect()` | 0.081802 | 0.201060 | 0.072798 | 0.067090 | — | — | — |
| Public `collect()` | 3.902911 | 6.844822 | 5.286548 | 3.364473 | 2.318495 | — | — |
| Arrow export | 0.225642 | 0.226729 | 0.228608 | 0.230939 | 0.214507 | — | — |
| Execution through Arrow | 4.128553 | 7.071551 | 5.515155 | 3.595412 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.166910 | 7.112124 | 5.553485 | 3.633594 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.338867 | 7.283803 | 5.725589 | 3.805106 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014599 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156452 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171957 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038357 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.821110 | — | — | — |
| Other work inside `collect()` | 0.081802 | — | — | — |
| Public `collect()` | 3.902911 | 2.318495 | — | — |
| Arrow export | 0.225642 | 0.214507 | — | — |
| Execution through Arrow | 4.128553 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.166910 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.338867 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.816808 | 0.332927 | 0.483881 | 25.8% |
| Direct joins, outer joins and fanout | 22 | 0.735324 | 0.429731 | 0.305593 | 16.3% |
| Repeated inputs and subqueries | 9 | 0.456808 | 0.192092 | 0.264716 | 14.1% |
| Grouping and DISTINCT | 30 | 0.880143 | 0.638792 | 0.241351 | 12.9% |
| Lookups and filters | 19 | 0.374293 | 0.158682 | 0.215611 | 11.5% |
| Wide scans | 4 | 0.352038 | 0.204993 | 0.147045 | 7.8% |
| Decimal and conditional reductions | 2 | 0.160700 | 0.032820 | 0.127880 | 6.8% |
| Top-K | 9 | 0.326323 | 0.263112 | 0.063212 | 3.4% |
| Sets | 2 | 0.051932 | 0.036130 | 0.015801 | 0.8% |
| Windows | 1 | 0.012540 | 0.004359 | 0.008181 | 0.4% |
| **All common answers** | 109 | 4.166910 | 2.293637 | 1.873272 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.25% | 0.003993 | 1.385286 | 0.019311 | 0.001820 | 1.410409 |
| Joins | 24 | 20.61% | 0.003354 | 0.787488 | 0.014423 | 0.001553 | 0.806818 |
| Grouping | 24 | 18.32% | 0.007742 | 0.700096 | 0.014732 | 0.047295 | 0.769865 |
| Top-K | 9 | 8.33% | 0.001077 | 0.318360 | 0.006135 | 0.000751 | 0.326323 |
| Wide scans | 4 | 7.80% | 0.005144 | 0.297938 | 0.005569 | 0.043386 | 0.352038 |
| Filters | 10 | 3.42% | 0.001532 | 0.130759 | 0.005578 | 0.000622 | 0.138491 |
| Lookups | 9 | 2.09% | 0.014483 | 0.079710 | 0.011865 | 0.129744 | 0.235802 |
| Distinct | 5 | 1.55% | 0.000623 | 0.059213 | 0.002556 | 0.000300 | 0.062691 |
| Sets | 2 | 1.32% | 0.000273 | 0.050426 | 0.001116 | 0.000117 | 0.051932 |
| Windows | 1 | 0.31% | 0.000135 | 0.011832 | 0.000518 | 0.000055 | 0.012540 |
| **All common answers** | 109 | 100.00% | 0.038357 | 3.821110 | 0.081802 | 0.225642 | 4.166910 |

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
| Standard (80) | 2.433854 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.410409 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.322647 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.410409 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.806818 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.769865 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.352038 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.326323 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235802 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138491 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062691 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051932 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012540 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.410409 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.854701 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.579124 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.520544 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.322647 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.266030 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213455 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.427749 | 0.086086 |
| Including session setup | 4.511398 | 4.599706 | 0.088308 |

**Drop** on the SQL-through-Arrow total.
