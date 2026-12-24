## ShardLoom by input on the same build

Direct Vortex uses persisted native files. Preparation is separate.
Only the full Parquet workflow determines whether to retain a change.

**Incomplete direct Vortex control.** 1 of 111 calls lack a verified result. No full timing is reported.
- tpch / 2048 MiB / q21 (timeout)

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014953 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158528 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000916 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174397 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039184 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 18.167690 | — | — | — |
| Other work inside `collect()` | 0.076548 | — | — | — |
| Public `collect()` | 18.244238 | 2.318495 | — | — |
| Arrow export | 0.223906 | 0.214507 | — | — |
| Execution through Arrow | 18.468145 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 18.507329 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 18.681726 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 53.96% | 0.004209 | 9.803924 | 0.019438 | 0.001770 | 9.829340 |
| Joins | 24 | 18.96% | 0.003277 | 3.444141 | 0.014205 | 0.001448 | 3.463072 |
| Grouping | 24 | 11.01% | 0.007821 | 2.001093 | 0.013675 | 0.045824 | 2.068412 |
| Top-K | 9 | 6.22% | 0.001201 | 1.130217 | 0.006197 | 0.000730 | 1.138345 |
| Wide scans | 4 | 3.35% | 0.005214 | 0.609363 | 0.004525 | 0.045394 | 0.664497 |
| Distinct | 5 | 3.06% | 0.000659 | 0.555614 | 0.002646 | 0.000314 | 0.559233 |
| Sets | 2 | 1.92% | 0.000273 | 0.349159 | 0.001093 | 0.000127 | 0.350651 |
| Filters | 10 | 0.74% | 0.001503 | 0.134465 | 0.005359 | 0.000596 | 0.141923 |
| Lookups | 9 | 0.54% | 0.014890 | 0.098227 | 0.008871 | 0.127650 | 0.249638 |
| Windows | 1 | 0.23% | 0.000138 | 0.041487 | 0.000540 | 0.000053 | 0.042218 |
| **All common answers** | 109 | 100.00% | 0.039184 | 18.167690 | 0.076548 | 0.223906 | 18.507329 |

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
| TPC-H (21) | 9.829340 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.718915 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.959075 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 9.829340 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.463072 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.068412 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.138345 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.664497 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.559233 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.350651 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.249638 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.141923 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042218 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 9.829340 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 2.959904 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.342906 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.535234 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.959075 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.445753 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.435118 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 19.796647 | 19.392202 | -0.404445 |
| Including session setup | 19.972518 | 19.566599 | -0.405919 |

**Retain** on the SQL-through-Arrow total.
