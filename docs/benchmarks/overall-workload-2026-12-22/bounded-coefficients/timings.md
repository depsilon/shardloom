## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014935 | 0.014668 | 0.014468 | 0.015027 |
| Context creation | 0.158501 | 0.156339 | 0.156563 | 0.161608 |
| Registration | 0.000914 | 0.000899 | 0.000905 | 0.000924 |
| Session setup | 0.174350 | 0.171906 | 0.171937 | 0.177560 |
| SQL declaration | 0.042783 | 0.044157 | 0.042570 | 0.042951 |
| Engine execution | 9.796709 | 18.040212 | 14.027635 | 9.216770 |
| Other work inside `collect()` | 0.077659 | 0.191693 | 0.067901 | 0.062004 |
| Public `collect()` | 9.874368 | 18.231905 | 14.095537 | 9.278773 |
| Arrow export | 0.275924 | 0.275298 | 0.269299 | 0.271733 |
| Execution through Arrow | 10.150292 | 18.507203 | 14.364835 | 9.550506 |
| **SQL through Arrow** | 10.193075 | 18.551360 | 14.407405 | 9.593458 |
| **With session setup** | 10.367424 | 18.723266 | 14.579342 | 9.771018 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098428 | 0.555457 | 0.655792 | 0.257466 |
| Filters | 10 | 0.134388 | 0.244479 | 0.184568 | 0.086479 |
| Grouping | 25 | 1.173932 | 1.961403 | 1.644203 | 1.153870 |
| Distinct | 5 | 0.173128 | 0.184499 | 0.208736 | 0.154728 |
| Top-K | 9 | 0.560482 | 1.385507 | 1.798415 | 0.798211 |
| Joins | 24 | 1.325958 | 3.343023 | 1.843621 | 1.264496 |
| Sets | 2 | 0.148221 | 0.154936 | 0.137605 | 0.090331 |
| Windows | 1 | 0.041741 | 0.093546 | 0.040982 | 0.043762 |
| Wide scans | 4 | 0.596622 | 0.001048 | 0.777659 | 0.445461 |
| TPC-H | 22 | 5.543808 | 10.116314 | 6.736053 | 4.921965 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.248957 | 0.720771 | 0.804568 | 0.405923 |
| Filters | 10 | 0.141812 | 0.259165 | 0.191246 | 0.092974 |
| Grouping | 25 | 1.240158 | 2.043705 | 1.708855 | 1.218237 |
| Distinct | 5 | 0.176589 | 0.191747 | 0.211868 | 0.157718 |
| Top-K | 9 | 0.568262 | 1.408969 | 1.805021 | 0.804083 |
| Joins | 24 | 1.345089 | 3.378895 | 1.860523 | 1.280959 |
| Sets | 2 | 0.149723 | 0.157704 | 0.138980 | 0.091594 |
| Windows | 1 | 0.042482 | 0.094900 | 0.041636 | 0.044419 |
| Wide scans | 4 | 0.651310 | 0.064698 | 0.831015 | 0.500046 |
| TPC-H | 22 | 5.628691 | 10.230806 | 6.813692 | 4.997505 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014935 | 0.014668 | 0.014468 | 0.015027 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158501 | 0.156339 | 0.156563 | 0.161608 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000914 | 0.000899 | 0.000905 | 0.000924 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174350 | 0.171906 | 0.171937 | 0.177560 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037698 | 0.039357 | 0.037956 | 0.037882 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.262458 | 17.385546 | 13.418744 | 8.698200 | — | — | — |
| Other work inside `collect()` | 0.075462 | 0.187482 | 0.065973 | 0.060168 | — | — | — |
| Public `collect()` | 9.337921 | 17.573028 | 13.484717 | 8.758368 | 2.318495 | — | — |
| Arrow export | 0.222254 | 0.220542 | 0.221551 | 0.224290 | 0.214507 | — | — |
| Execution through Arrow | 9.560175 | 17.793570 | 13.706268 | 8.982659 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.597873 | 17.832928 | 13.744224 | 9.020541 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.772223 | 18.004834 | 13.916160 | 9.198101 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014935 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158501 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174350 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037698 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.262458 | — | — | — |
| Other work inside `collect()` | 0.075462 | — | — | — |
| Public `collect()` | 9.337921 | 2.318495 | — | — |
| Arrow export | 0.222254 | 0.214507 | — | — |
| Execution through Arrow | 9.560175 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.597873 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.772223 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.522274 | 0.332927 | 2.189347 | 30.0% |
| Repeated inputs and subqueries | 9 | 2.202453 | 0.192092 | 2.010361 | 27.5% |
| Direct joins, outer joins and fanout | 22 | 1.308094 | 0.429731 | 0.878363 | 12.0% |
| Grouping and DISTINCT | 30 | 1.465198 | 0.638792 | 0.826407 | 11.3% |
| Wide scans | 4 | 0.651310 | 0.204993 | 0.446317 | 6.1% |
| Top-K | 9 | 0.568262 | 0.263112 | 0.305151 | 4.2% |
| Decimal and conditional reductions | 2 | 0.297307 | 0.032820 | 0.264487 | 3.6% |
| Lookups and filters | 19 | 0.390769 | 0.158682 | 0.232087 | 3.2% |
| Sets | 2 | 0.149723 | 0.036130 | 0.113593 | 1.6% |
| Windows | 1 | 0.042482 | 0.004359 | 0.038123 | 0.5% |
| **All common answers** | 109 | 9.597873 | 2.293637 | 7.304236 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 54.45% | 0.003972 | 5.042996 | 0.018916 | 0.001783 | 5.067668 |
| Joins | 24 | 14.32% | 0.003324 | 1.325958 | 0.014312 | 0.001494 | 1.345089 |
| Grouping | 24 | 12.31% | 0.007584 | 1.140493 | 0.013564 | 0.044339 | 1.205980 |
| Wide scans | 4 | 6.44% | 0.004943 | 0.596622 | 0.004398 | 0.045347 | 0.651310 |
| Top-K | 9 | 6.05% | 0.001068 | 0.560482 | 0.005979 | 0.000733 | 0.568262 |
| Distinct | 5 | 1.87% | 0.000595 | 0.173128 | 0.002559 | 0.000306 | 0.176589 |
| Sets | 2 | 1.60% | 0.000272 | 0.148221 | 0.001102 | 0.000127 | 0.149723 |
| Filters | 10 | 1.45% | 0.001439 | 0.134388 | 0.005368 | 0.000617 | 0.141812 |
| Lookups | 9 | 1.06% | 0.014361 | 0.098428 | 0.008720 | 0.127449 | 0.248957 |
| Windows | 1 | 0.45% | 0.000140 | 0.041741 | 0.000543 | 0.000058 | 0.042482 |
| **All common answers** | 109 | 100.00% | 0.037698 | 9.262458 | 0.075462 | 0.222254 | 9.597873 |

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
| TPC-H (21) | 5.067668 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.041837 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.488368 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.067668 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.345089 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.205980 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.651310 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.568262 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.248957 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.176589 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149723 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.141812 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042482 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.067668 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.311798 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.088923 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.958301 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488368 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.357832 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.324983 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 10.183822 | 10.193075 | 0.009252 |
| Including session setup | 10.357624 | 10.367424 | 0.009801 |

**Drop** on the SQL-through-Arrow total.
