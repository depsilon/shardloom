## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014700 | 0.014554 | 0.014592 | 0.014680 |
| Context creation | 0.157577 | 0.156000 | 0.156958 | 0.157225 |
| Registration | 0.000905 | 0.000909 | 0.000897 | 0.000890 |
| Session setup | 0.173182 | 0.171463 | 0.172447 | 0.172795 |
| SQL declaration | 0.043910 | 0.044979 | 0.042961 | 0.043232 |
| Engine execution | 5.422098 | 8.447355 | 7.663132 | 5.028984 |
| Other work inside `collect()` | 0.085362 | 0.206357 | 0.075258 | 0.069649 |
| Public `collect()` | 5.507460 | 8.653713 | 7.738390 | 5.098633 |
| Arrow export | 0.281336 | 0.274346 | 0.279377 | 0.285866 |
| Execution through Arrow | 5.788796 | 8.928059 | 8.017767 | 5.384500 |
| **SQL through Arrow** | 5.832706 | 8.973037 | 8.060728 | 5.427731 |
| **With session setup** | 6.005887 | 9.144500 | 8.233175 | 5.600527 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077002 | 0.483476 | 0.320167 | 0.205205 |
| Filters | 10 | 0.141205 | 0.276838 | 0.172325 | 0.090601 |
| Grouping | 25 | 0.761021 | 1.200422 | 1.160659 | 0.767956 |
| Distinct | 5 | 0.056961 | 0.088346 | 0.060797 | 0.037971 |
| Top-K | 9 | 0.329671 | 0.587462 | 0.976527 | 0.463860 |
| Joins | 24 | 1.264463 | 2.367688 | 1.517263 | 1.185550 |
| Sets | 2 | 0.050263 | 0.058172 | 0.048602 | 0.029221 |
| Windows | 1 | 0.012507 | 0.068211 | 0.013675 | 0.014443 |
| Wide scans | 4 | 0.517925 | 0.000769 | 0.688839 | 0.341101 |
| TPC-H | 22 | 2.211081 | 3.315971 | 2.704279 | 1.893076 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.238077 | 0.658133 | 0.475731 | 0.366891 |
| Filters | 10 | 0.148770 | 0.291611 | 0.179089 | 0.097116 |
| Grouping | 25 | 0.832108 | 1.286542 | 1.231542 | 0.834908 |
| Distinct | 5 | 0.060423 | 0.095478 | 0.063835 | 0.040883 |
| Top-K | 9 | 0.337860 | 0.612557 | 0.983274 | 0.469854 |
| Joins | 24 | 1.283623 | 2.403887 | 1.534553 | 1.202090 |
| Sets | 2 | 0.051784 | 0.061145 | 0.049983 | 0.031088 |
| Windows | 1 | 0.013263 | 0.069660 | 0.014320 | 0.015112 |
| Wide scans | 4 | 0.574981 | 0.066805 | 0.744443 | 0.399678 |
| TPC-H | 22 | 2.291817 | 3.427221 | 2.783958 | 1.970111 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014700 | 0.014554 | 0.014592 | 0.014680 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157577 | 0.156000 | 0.156958 | 0.157225 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000905 | 0.000909 | 0.000897 | 0.000890 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173182 | 0.171463 | 0.172447 | 0.172795 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039051 | 0.040156 | 0.038167 | 0.038429 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.041503 | 7.912473 | 7.194531 | 4.658324 | — | — | — |
| Other work inside `collect()` | 0.082148 | 0.200810 | 0.072257 | 0.066738 | — | — | — |
| Public `collect()` | 5.123651 | 8.113283 | 7.266788 | 4.725062 | 2.318495 | — | — |
| Arrow export | 0.233003 | 0.225037 | 0.230880 | 0.237893 | 0.214507 | — | — |
| Execution through Arrow | 5.356654 | 8.338320 | 7.497668 | 4.962955 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.395705 | 8.378476 | 7.535835 | 5.001384 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.568886 | 8.549939 | 7.708283 | 5.174179 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014700 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157577 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173182 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039051 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.041503 | — | — | — |
| Other work inside `collect()` | 0.082148 | — | — | — |
| Public `collect()` | 5.123651 | 2.318495 | — | — |
| Arrow export | 0.233003 | 0.214507 | — | — |
| Execution through Arrow | 5.356654 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.395705 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.568886 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.333796 | 0.332927 | 1.000870 | 32.3% |
| Direct joins, outer joins and fanout | 22 | 0.985858 | 0.429731 | 0.556127 | 17.9% |
| Repeated inputs and subqueries | 9 | 0.577652 | 0.192092 | 0.385559 | 12.4% |
| Wide scans | 4 | 0.574981 | 0.204993 | 0.369988 | 11.9% |
| Grouping and DISTINCT | 30 | 0.926596 | 0.638792 | 0.287804 | 9.3% |
| Lookups and filters | 19 | 0.386847 | 0.158682 | 0.228165 | 7.4% |
| Decimal and conditional reductions | 2 | 0.207069 | 0.032820 | 0.174249 | 5.6% |
| Top-K | 9 | 0.337860 | 0.263112 | 0.074748 | 2.4% |
| Sets | 2 | 0.051784 | 0.036130 | 0.015653 | 0.5% |
| Windows | 1 | 0.013263 | 0.004359 | 0.008904 | 0.3% |
| **All common answers** | 109 | 5.395705 | 2.293637 | 3.102068 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.98% | 0.004037 | 1.864281 | 0.019186 | 0.001844 | 1.889348 |
| Joins | 24 | 25.08% | 0.003337 | 1.264463 | 0.014287 | 0.001535 | 1.283623 |
| Grouping | 24 | 14.42% | 0.007844 | 0.727227 | 0.014819 | 0.047687 | 0.797577 |
| Wide scans | 4 | 10.27% | 0.005427 | 0.517925 | 0.005651 | 0.045977 | 0.574981 |
| Top-K | 9 | 6.54% | 0.001165 | 0.329671 | 0.006285 | 0.000739 | 0.337860 |
| Filters | 10 | 2.80% | 0.001477 | 0.141205 | 0.005457 | 0.000632 | 0.148770 |
| Lookups | 9 | 1.53% | 0.014730 | 0.077002 | 0.012232 | 0.134114 | 0.238077 |
| Distinct | 5 | 1.13% | 0.000616 | 0.056961 | 0.002545 | 0.000302 | 0.060423 |
| Sets | 2 | 1.00% | 0.000273 | 0.050263 | 0.001135 | 0.000114 | 0.051784 |
| Windows | 1 | 0.25% | 0.000145 | 0.012507 | 0.000551 | 0.000059 | 0.013263 |
| **All common answers** | 109 | 100.00% | 0.039051 | 5.041503 | 0.082148 | 0.233003 | 5.395705 |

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
| Standard (80) | 3.160259 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.889348 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.346097 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.889348 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.283623 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.797577 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.574981 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.337860 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.238077 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148770 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060423 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051784 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013263 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.889348 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.027991 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.902615 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.750845 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.346097 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.260870 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217938 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.814803 | 5.832706 | 0.017902 |
| Including session setup | 5.986262 | 6.005887 | 0.019625 |

**Drop** on the SQL-through-Arrow total.
