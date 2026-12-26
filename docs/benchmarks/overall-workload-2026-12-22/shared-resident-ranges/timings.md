## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015105 | 0.014503 | 0.014934 | 0.014842 |
| Context creation | 0.158552 | 0.157540 | 0.159575 | 0.158602 |
| Registration | 0.000912 | 0.000900 | 0.000926 | 0.000907 |
| Session setup | 0.174569 | 0.172943 | 0.175435 | 0.174351 |
| SQL declaration | 0.042628 | 0.044734 | 0.042660 | 0.043134 |
| Engine execution | 7.897156 | 13.567452 | 12.293003 | 7.379726 |
| Other work inside `collect()` | 0.077643 | 0.193385 | 0.067777 | 0.062222 |
| Public `collect()` | 7.974799 | 13.760837 | 12.360780 | 7.441948 |
| Arrow export | 0.272887 | 0.270596 | 0.276611 | 0.275179 |
| Execution through Arrow | 8.247686 | 14.031433 | 12.637391 | 7.717127 |
| **SQL through Arrow** | 8.290313 | 14.076166 | 12.680052 | 7.760261 |
| **With session setup** | 8.464882 | 14.249109 | 12.855486 | 7.934612 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098550 | 0.563197 | 0.671209 | 0.257513 |
| Filters | 10 | 0.133968 | 0.244834 | 0.187239 | 0.087164 |
| Grouping | 25 | 1.175541 | 1.969644 | 1.651481 | 1.144443 |
| Distinct | 5 | 0.170220 | 0.184983 | 0.207627 | 0.155405 |
| Top-K | 9 | 0.560034 | 1.397646 | 1.828916 | 0.796944 |
| Joins | 24 | 1.334417 | 3.343180 | 1.850173 | 1.272980 |
| Sets | 2 | 0.143219 | 0.155923 | 0.140778 | 0.091199 |
| Windows | 1 | 0.040555 | 0.095372 | 0.042119 | 0.042191 |
| Wide scans | 4 | 0.604053 | 0.001071 | 0.791172 | 0.435108 |
| TPC-H | 22 | 3.636599 | 5.611601 | 4.922288 | 3.096778 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251376 | 0.732126 | 0.824383 | 0.409396 |
| Filters | 10 | 0.141386 | 0.259768 | 0.193933 | 0.093636 |
| Grouping | 25 | 1.242496 | 2.051885 | 1.716546 | 1.210401 |
| Distinct | 5 | 0.173697 | 0.192384 | 0.210780 | 0.158377 |
| Top-K | 9 | 0.567938 | 1.421176 | 1.835627 | 0.802882 |
| Joins | 24 | 1.353568 | 3.378860 | 1.867127 | 1.289568 |
| Sets | 2 | 0.144688 | 0.158747 | 0.142109 | 0.092481 |
| Windows | 1 | 0.041324 | 0.096773 | 0.042761 | 0.042827 |
| Wide scans | 4 | 0.658985 | 0.064928 | 0.846398 | 0.488185 |
| TPC-H | 22 | 3.714856 | 5.719519 | 5.000388 | 3.172508 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015105 | 0.014503 | 0.014934 | 0.014842 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158552 | 0.157540 | 0.159575 | 0.158602 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000912 | 0.000900 | 0.000926 | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174569 | 0.172943 | 0.175435 | 0.174351 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037766 | 0.039916 | 0.038000 | 0.038073 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.482293 | 13.043890 | 11.800041 | 6.971904 | — | — | — |
| Other work inside `collect()` | 0.075564 | 0.189133 | 0.065843 | 0.060347 | — | — | — |
| Public `collect()` | 7.557857 | 13.233023 | 11.865884 | 7.032251 | 2.318495 | — | — |
| Arrow export | 0.225339 | 0.223405 | 0.228085 | 0.227504 | 0.214507 | — | — |
| Execution through Arrow | 7.783196 | 13.456428 | 12.093969 | 7.259755 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.820962 | 13.496343 | 12.131969 | 7.297828 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.995531 | 13.669286 | 12.307404 | 7.472179 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015105 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158552 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174569 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037766 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.482293 | — | — | — |
| Other work inside `collect()` | 0.075564 | — | — | — |
| Public `collect()` | 7.557857 | 2.318495 | — | — |
| Arrow export | 0.225339 | 0.214507 | — | — |
| Execution through Arrow | 7.783196 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.820962 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.995531 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.224590 | 0.332927 | 1.891664 | 34.2% |
| Grouping and DISTINCT | 30 | 1.464821 | 0.638792 | 0.826029 | 14.9% |
| Repeated inputs and subqueries | 9 | 0.968303 | 0.192092 | 0.776210 | 14.0% |
| Direct joins, outer joins and fanout | 22 | 1.058500 | 0.429731 | 0.628769 | 11.4% |
| Wide scans | 4 | 0.658985 | 0.204993 | 0.453992 | 8.2% |
| Top-K | 9 | 0.567938 | 0.263112 | 0.304826 | 5.5% |
| Decimal and conditional reductions | 2 | 0.299051 | 0.032820 | 0.266231 | 4.8% |
| Lookups and filters | 19 | 0.392762 | 0.158682 | 0.234080 | 4.2% |
| Sets | 2 | 0.144688 | 0.036130 | 0.108557 | 2.0% |
| Windows | 1 | 0.041324 | 0.004359 | 0.036965 | 0.7% |
| **All common answers** | 109 | 7.820962 | 2.293637 | 5.527325 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 43.51% | 0.003917 | 3.255319 | 0.018861 | 0.001739 | 3.279836 |
| Joins | 24 | 17.83% | 0.003331 | 1.334417 | 0.014289 | 0.001531 | 1.353568 |
| Grouping | 24 | 15.26% | 0.007743 | 1.141960 | 0.013476 | 0.044986 | 1.208165 |
| Wide scans | 4 | 8.07% | 0.004945 | 0.604053 | 0.004523 | 0.045464 | 0.658985 |
| Top-K | 9 | 7.48% | 0.001106 | 0.560034 | 0.006059 | 0.000739 | 0.567938 |
| Distinct | 5 | 2.27% | 0.000602 | 0.170220 | 0.002562 | 0.000312 | 0.173697 |
| Sets | 2 | 1.91% | 0.000271 | 0.143219 | 0.001088 | 0.000110 | 0.144688 |
| Filters | 10 | 1.79% | 0.001452 | 0.133968 | 0.005346 | 0.000621 | 0.141386 |
| Lookups | 9 | 1.32% | 0.014247 | 0.098550 | 0.008802 | 0.129776 | 0.251376 |
| Windows | 1 | 0.54% | 0.000151 | 0.040555 | 0.000558 | 0.000061 | 0.041324 |
| **All common answers** | 109 | 100.00% | 0.037766 | 7.482293 | 0.075564 | 0.225339 | 7.820962 |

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
| Standard (80) | 4.053006 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 3.279836 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.488120 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 3.279836 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.353568 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.208165 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.658985 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.567938 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.251376 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.173697 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.144688 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.141386 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041324 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 3.279836 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.311490 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.097435 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.966444 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488120 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.356884 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.320754 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 8.337198 | 8.290313 | -0.046885 |
| Including session setup | 8.511770 | 8.464882 | -0.046888 |

**Retain** on the SQL-through-Arrow total.
