## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014830 | 0.014512 | 0.014700 | 0.014721 |
| Context creation | 0.156169 | 0.157224 | 0.156692 | 0.157390 |
| Registration | 0.000896 | 0.000899 | 0.000891 | 0.000895 |
| Session setup | 0.171895 | 0.172635 | 0.172282 | 0.173007 |
| SQL declaration | 0.043205 | 0.045227 | 0.043195 | 0.042913 |
| Engine execution | 3.998038 | 6.912844 | 5.395747 | 3.479867 |
| Other work inside `collect()` | 0.084717 | 0.208057 | 0.075581 | 0.069481 |
| Public `collect()` | 4.082754 | 7.120901 | 5.471328 | 3.549349 |
| Arrow export | 0.272691 | 0.272270 | 0.274012 | 0.284730 |
| Execution through Arrow | 4.355445 | 7.393171 | 5.745339 | 3.834079 |
| **SQL through Arrow** | 4.398650 | 7.438398 | 5.788534 | 3.876992 |
| **With session setup** | 4.570545 | 7.611034 | 5.960816 | 4.049998 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078735 | 0.477019 | 0.320749 | 0.219543 |
| Filters | 10 | 0.130267 | 0.264687 | 0.158520 | 0.081236 |
| Grouping | 25 | 0.731117 | 1.164840 | 1.032035 | 0.685993 |
| Distinct | 5 | 0.059395 | 0.088401 | 0.062860 | 0.038702 |
| Top-K | 9 | 0.317294 | 0.574771 | 0.805642 | 0.311003 |
| Joins | 24 | 0.790322 | 1.528313 | 0.953325 | 0.724733 |
| Sets | 2 | 0.050461 | 0.057476 | 0.047931 | 0.029112 |
| Windows | 1 | 0.011889 | 0.044454 | 0.013504 | 0.014151 |
| Wide scans | 4 | 0.301822 | 0.000729 | 0.000421 | 0.142391 |
| TPC-H | 22 | 1.526738 | 2.712152 | 2.000758 | 1.233003 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235763 | 0.651270 | 0.476343 | 0.384033 |
| Filters | 10 | 0.137916 | 0.279942 | 0.165342 | 0.087797 |
| Grouping | 25 | 0.801161 | 1.252096 | 1.100341 | 0.753232 |
| Distinct | 5 | 0.062885 | 0.095669 | 0.066030 | 0.041598 |
| Top-K | 9 | 0.325369 | 0.600105 | 0.812365 | 0.317039 |
| Joins | 24 | 0.809494 | 1.564745 | 0.970809 | 0.741339 |
| Sets | 2 | 0.051996 | 0.060556 | 0.049287 | 0.030959 |
| Windows | 1 | 0.012585 | 0.045962 | 0.014164 | 0.014775 |
| Wide scans | 4 | 0.355020 | 0.067395 | 0.053190 | 0.196745 |
| TPC-H | 22 | 1.606460 | 2.820658 | 2.080664 | 1.309475 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014830 | 0.014512 | 0.014700 | 0.014721 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156169 | 0.157224 | 0.156692 | 0.157390 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000896 | 0.000899 | 0.000891 | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171895 | 0.172635 | 0.172282 | 0.173007 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038386 | 0.040447 | 0.038253 | 0.038109 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.790866 | 6.610048 | 5.121309 | 3.285441 | — | — | — |
| Other work inside `collect()` | 0.081624 | 0.202608 | 0.072592 | 0.066669 | — | — | — |
| Public `collect()` | 3.872490 | 6.812656 | 5.193901 | 3.352111 | 2.318495 | — | — |
| Arrow export | 0.225473 | 0.226122 | 0.225886 | 0.237526 | 0.214507 | — | — |
| Execution through Arrow | 4.097963 | 7.038778 | 5.419787 | 3.589636 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.136348 | 7.079225 | 5.458040 | 3.627745 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.308243 | 7.251860 | 5.630322 | 3.800751 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014830 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156169 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171895 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038386 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.790866 | — | — | — |
| Other work inside `collect()` | 0.081624 | — | — | — |
| Public `collect()` | 3.872490 | 2.318495 | — | — |
| Arrow export | 0.225473 | 0.214507 | — | — |
| Execution through Arrow | 4.097963 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.136348 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.308243 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.817779 | 0.332927 | 0.484853 | 26.3% |
| Direct joins, outer joins and fanout | 22 | 0.737922 | 0.429731 | 0.308191 | 16.7% |
| Repeated inputs and subqueries | 9 | 0.459300 | 0.192092 | 0.267208 | 14.5% |
| Grouping and DISTINCT | 30 | 0.877244 | 0.638792 | 0.238452 | 12.9% |
| Lookups and filters | 19 | 0.373679 | 0.158682 | 0.214997 | 11.7% |
| Wide scans | 4 | 0.355020 | 0.204993 | 0.150027 | 8.1% |
| Decimal and conditional reductions | 2 | 0.125455 | 0.032820 | 0.092636 | 5.0% |
| Top-K | 9 | 0.325369 | 0.263112 | 0.062257 | 3.4% |
| Sets | 2 | 0.051996 | 0.036130 | 0.015866 | 0.9% |
| Windows | 1 | 0.012585 | 0.004359 | 0.008226 | 0.4% |
| **All common answers** | 109 | 4.136348 | 2.293637 | 1.842711 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.71% | 0.003955 | 1.353780 | 0.019488 | 0.001859 | 1.379082 |
| Joins | 24 | 20.85% | 0.003345 | 0.790322 | 0.014305 | 0.001523 | 0.809494 |
| Grouping | 24 | 18.38% | 0.007754 | 0.696902 | 0.014649 | 0.046932 | 0.766238 |
| Top-K | 9 | 8.37% | 0.001118 | 0.317294 | 0.006203 | 0.000754 | 0.325369 |
| Wide scans | 4 | 7.96% | 0.005100 | 0.301822 | 0.005526 | 0.042571 | 0.355020 |
| Filters | 10 | 3.44% | 0.001494 | 0.130267 | 0.005533 | 0.000623 | 0.137916 |
| Lookups | 9 | 2.08% | 0.014583 | 0.078735 | 0.011690 | 0.130755 | 0.235763 |
| Distinct | 5 | 1.57% | 0.000623 | 0.059395 | 0.002575 | 0.000293 | 0.062885 |
| Sets | 2 | 1.33% | 0.000275 | 0.050461 | 0.001142 | 0.000119 | 0.051996 |
| Windows | 1 | 0.31% | 0.000138 | 0.011889 | 0.000513 | 0.000044 | 0.012585 |
| **All common answers** | 109 | 100.00% | 0.038386 | 3.790866 | 0.081624 | 0.225473 | 4.136348 |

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
| Standard (80) | 2.432309 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.379082 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.324957 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.379082 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.809494 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.766238 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.355020 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.325369 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235763 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137916 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062885 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051996 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012585 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.379082 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.854222 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.577864 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.522023 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.324957 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263336 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214864 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.398650 | 0.056987 |
| Including session setup | 4.511398 | 4.570545 | 0.059147 |

**Drop** on the SQL-through-Arrow total.
