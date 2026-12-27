## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014723 | 0.014782 | 0.014741 | 0.014734 |
| Context creation | 0.157449 | 0.158709 | 0.156292 | 0.158980 |
| Registration | 0.000902 | 0.000900 | 0.000897 | 0.000922 |
| Session setup | 0.173074 | 0.174391 | 0.171930 | 0.174637 |
| SQL declaration | 0.042413 | 0.044527 | 0.042842 | 0.042810 |
| Engine execution | 6.361249 | 11.298203 | 9.289753 | 5.971542 |
| Other work inside `collect()` | 0.078073 | 0.194123 | 0.068690 | 0.063204 |
| Public `collect()` | 6.439322 | 11.492326 | 9.358443 | 6.034746 |
| Arrow export | 0.281487 | 0.274713 | 0.270228 | 0.283216 |
| Execution through Arrow | 6.720809 | 11.767040 | 9.628671 | 6.317962 |
| **SQL through Arrow** | 6.763222 | 11.811567 | 9.671513 | 6.360772 |
| **With session setup** | 6.936296 | 11.985958 | 9.843443 | 6.535409 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077355 | 0.451579 | 0.321277 | 0.211570 |
| Filters | 10 | 0.134376 | 0.244361 | 0.184766 | 0.086808 |
| Grouping | 25 | 0.909710 | 1.687735 | 1.480663 | 0.948783 |
| Distinct | 5 | 0.168818 | 0.182714 | 0.203255 | 0.154497 |
| Top-K | 9 | 0.348428 | 1.196612 | 1.137587 | 0.636031 |
| Joins | 24 | 1.314479 | 3.300148 | 1.818807 | 1.246320 |
| Sets | 2 | 0.146342 | 0.155477 | 0.139101 | 0.091523 |
| Windows | 1 | 0.039751 | 0.096482 | 0.041242 | 0.040741 |
| Wide scans | 4 | 0.599168 | 0.000727 | 0.776908 | 0.443017 |
| TPC-H | 22 | 2.622823 | 3.982367 | 3.186146 | 2.112251 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233413 | 0.621274 | 0.472737 | 0.369188 |
| Filters | 10 | 0.141914 | 0.259220 | 0.191545 | 0.093331 |
| Grouping | 25 | 0.978535 | 1.770657 | 1.544688 | 1.015839 |
| Distinct | 5 | 0.172312 | 0.189994 | 0.206393 | 0.157477 |
| Top-K | 9 | 0.356464 | 1.220184 | 1.144399 | 0.642062 |
| Joins | 24 | 1.333675 | 3.336238 | 1.836131 | 1.263030 |
| Sets | 2 | 0.147855 | 0.158327 | 0.140539 | 0.092844 |
| Windows | 1 | 0.040481 | 0.097882 | 0.041912 | 0.041398 |
| Wide scans | 4 | 0.657270 | 0.064797 | 0.829172 | 0.496750 |
| TPC-H | 22 | 2.701303 | 4.092995 | 3.263997 | 2.188855 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014723 | 0.014782 | 0.014741 | 0.014734 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157449 | 0.158709 | 0.156292 | 0.158980 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000902 | 0.000900 | 0.000897 | 0.000922 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173074 | 0.174391 | 0.171930 | 0.174637 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037709 | 0.039674 | 0.038116 | 0.037826 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.955013 | 10.763828 | 8.803481 | 5.574152 | — | — | — |
| Other work inside `collect()` | 0.075972 | 0.189759 | 0.066775 | 0.061251 | — | — | — |
| Public `collect()` | 6.030985 | 10.953587 | 8.870257 | 5.635403 | 2.318495 | — | — |
| Arrow export | 0.233838 | 0.224840 | 0.222359 | 0.234983 | 0.214507 | — | — |
| Execution through Arrow | 6.264823 | 11.178427 | 9.092615 | 5.870386 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.302532 | 11.218101 | 9.130731 | 5.908212 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.475606 | 11.392492 | 9.302661 | 6.082849 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014723 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157449 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173074 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037709 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.955013 | — | — | — |
| Other work inside `collect()` | 0.075972 | — | — | — |
| Public `collect()` | 6.030985 | 2.318495 | — | — |
| Arrow export | 0.233838 | 0.214507 | — | — |
| Execution through Arrow | 6.264823 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.302532 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.475606 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.587859 | 0.332927 | 1.254932 | 31.3% |
| Direct joins, outer joins and fanout | 22 | 1.018410 | 0.429731 | 0.588679 | 14.7% |
| Grouping and DISTINCT | 30 | 1.200648 | 0.638792 | 0.561857 | 14.0% |
| Repeated inputs and subqueries | 9 | 0.709341 | 0.192092 | 0.517249 | 12.9% |
| Wide scans | 4 | 0.657270 | 0.204993 | 0.452277 | 11.3% |
| Lookups and filters | 19 | 0.375328 | 0.158682 | 0.216645 | 5.4% |
| Decimal and conditional reductions | 2 | 0.208877 | 0.032820 | 0.176057 | 4.4% |
| Sets | 2 | 0.147855 | 0.036130 | 0.111725 | 2.8% |
| Top-K | 9 | 0.356464 | 0.263112 | 0.093352 | 2.3% |
| Windows | 1 | 0.040481 | 0.004359 | 0.036122 | 0.9% |
| **All common answers** | 109 | 6.302532 | 2.293637 | 4.008895 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.78% | 0.003916 | 2.249534 | 0.019033 | 0.001818 | 2.274301 |
| Joins | 24 | 22.07% | 0.003322 | 1.314479 | 0.014323 | 0.001552 | 1.333675 |
| Grouping | 24 | 14.72% | 0.007613 | 0.876763 | 0.013522 | 0.046949 | 0.944848 |
| Wide scans | 4 | 10.06% | 0.005011 | 0.599168 | 0.004563 | 0.048528 | 0.657270 |
| Top-K | 9 | 5.85% | 0.001130 | 0.348428 | 0.006147 | 0.000759 | 0.356464 |
| Distinct | 5 | 2.83% | 0.000619 | 0.168818 | 0.002558 | 0.000317 | 0.172312 |
| Sets | 2 | 2.46% | 0.000279 | 0.146342 | 0.001113 | 0.000122 | 0.147855 |
| Filters | 10 | 2.26% | 0.001494 | 0.134376 | 0.005431 | 0.000612 | 0.141914 |
| Lookups | 9 | 1.30% | 0.014178 | 0.077355 | 0.008757 | 0.133123 | 0.233413 |
| Windows | 1 | 0.67% | 0.000147 | 0.039751 | 0.000526 | 0.000057 | 0.040481 |
| **All common answers** | 109 | 100.00% | 0.037709 | 5.955013 | 0.075972 | 0.233838 | 6.302532 |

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
| Standard (80) | 3.632710 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.274301 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.395522 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.274301 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.333675 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.944848 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.657270 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.356464 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233413 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172312 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.147855 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.141914 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040481 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.274301 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.082233 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.058525 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.832773 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.395522 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.349145 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.310036 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.835060 | 6.763222 | -0.071838 |
| Including session setup | 7.006934 | 6.936296 | -0.070639 |

**Retain** on the SQL-through-Arrow total.
