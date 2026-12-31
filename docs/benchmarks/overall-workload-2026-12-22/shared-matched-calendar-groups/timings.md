## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014865 | 0.014622 | 0.014576 | 0.014668 |
| Context creation | 0.156767 | 0.155737 | 0.156316 | 0.156486 |
| Registration | 0.000895 | 0.000892 | 0.000893 | 0.000905 |
| Session setup | 0.172527 | 0.171251 | 0.171784 | 0.172059 |
| SQL declaration | 0.043283 | 0.044964 | 0.043032 | 0.042597 |
| Engine execution | 4.186059 | 7.104245 | 5.670345 | 3.639048 |
| Other work inside `collect()` | 0.084424 | 0.206764 | 0.074738 | 0.069366 |
| Public `collect()` | 4.270483 | 7.311009 | 5.745083 | 3.708414 |
| Arrow export | 0.272246 | 0.271233 | 0.271068 | 0.279331 |
| Execution through Arrow | 4.542728 | 7.582242 | 6.016151 | 3.987745 |
| **SQL through Arrow** | 4.586012 | 7.627205 | 6.059182 | 4.030342 |
| **With session setup** | 4.758539 | 7.798456 | 6.230967 | 4.202401 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077324 | 0.484403 | 0.321485 | 0.197954 |
| Filters | 10 | 0.129666 | 0.268343 | 0.158870 | 0.082461 |
| Grouping | 25 | 0.729485 | 1.157012 | 1.029564 | 0.686073 |
| Distinct | 5 | 0.059131 | 0.087811 | 0.061071 | 0.038931 |
| Top-K | 9 | 0.314060 | 0.571367 | 0.811377 | 0.301196 |
| Joins | 24 | 0.821115 | 1.526185 | 1.033849 | 0.763087 |
| Sets | 2 | 0.050008 | 0.057452 | 0.048268 | 0.029561 |
| Windows | 1 | 0.011843 | 0.042814 | 0.013571 | 0.014121 |
| Wide scans | 4 | 0.300685 | 0.000716 | 0.000426 | 0.130508 |
| TPC-H | 22 | 1.692742 | 2.908142 | 2.191863 | 1.395156 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234412 | 0.658896 | 0.474048 | 0.357504 |
| Filters | 10 | 0.137239 | 0.283403 | 0.165667 | 0.089070 |
| Grouping | 25 | 0.799454 | 1.242976 | 1.099244 | 0.755561 |
| Distinct | 5 | 0.062620 | 0.095053 | 0.064102 | 0.041832 |
| Top-K | 9 | 0.322067 | 0.596403 | 0.818125 | 0.307200 |
| Joins | 24 | 0.840277 | 1.562277 | 1.051032 | 0.779390 |
| Sets | 2 | 0.051558 | 0.060482 | 0.049601 | 0.031480 |
| Windows | 1 | 0.012585 | 0.044298 | 0.014233 | 0.014768 |
| Wide scans | 4 | 0.353707 | 0.066903 | 0.052314 | 0.181966 |
| TPC-H | 22 | 1.772093 | 3.016514 | 2.270816 | 1.471572 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014865 | 0.014622 | 0.014576 | 0.014668 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156767 | 0.155737 | 0.156316 | 0.156486 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000895 | 0.000892 | 0.000893 | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172527 | 0.171251 | 0.171784 | 0.172059 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038484 | 0.040107 | 0.037943 | 0.037795 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.981638 | 6.804426 | 5.397345 | 3.446690 | — | — | — |
| Other work inside `collect()` | 0.081312 | 0.201346 | 0.071793 | 0.066496 | — | — | — |
| Public `collect()` | 4.062951 | 7.005771 | 5.469138 | 3.513185 | 2.318495 | — | — |
| Arrow export | 0.225097 | 0.225160 | 0.223593 | 0.232027 | 0.214507 | — | — |
| Execution through Arrow | 4.288048 | 7.230931 | 5.692731 | 3.745212 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.326532 | 7.271038 | 5.730674 | 3.783007 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.499059 | 7.442288 | 5.902459 | 3.955066 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014865 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156767 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172527 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038484 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.981638 | — | — | — |
| Other work inside `collect()` | 0.081312 | — | — | — |
| Public `collect()` | 4.062951 | 2.318495 | — | — |
| Arrow export | 0.225097 | 0.214507 | — | — |
| Execution through Arrow | 4.288048 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.326532 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.499059 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.989063 | 0.332927 | 0.656137 | 32.3% |
| Direct joins, outer joins and fanout | 22 | 0.728737 | 0.429731 | 0.299006 | 14.7% |
| Repeated inputs and subqueries | 9 | 0.461889 | 0.192092 | 0.269797 | 13.3% |
| Grouping and DISTINCT | 30 | 0.875626 | 0.638792 | 0.236834 | 11.7% |
| Lookups and filters | 19 | 0.371650 | 0.158682 | 0.212968 | 10.5% |
| Wide scans | 4 | 0.353707 | 0.204993 | 0.148714 | 7.3% |
| Decimal and conditional reductions | 2 | 0.159649 | 0.032820 | 0.126830 | 6.2% |
| Top-K | 9 | 0.322067 | 0.263112 | 0.058956 | 2.9% |
| Sets | 2 | 0.051558 | 0.036130 | 0.015427 | 0.8% |
| Windows | 1 | 0.012585 | 0.004359 | 0.008226 | 0.4% |
| **All common answers** | 109 | 4.326532 | 2.293637 | 2.032895 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 38.23% | 0.003934 | 1.522232 | 0.019279 | 0.001807 | 1.547253 |
| Joins | 24 | 20.62% | 0.003333 | 0.821115 | 0.014292 | 0.001538 | 0.840277 |
| Grouping | 24 | 17.47% | 0.007684 | 0.695575 | 0.014616 | 0.046940 | 0.764815 |
| Top-K | 9 | 7.89% | 0.001098 | 0.314060 | 0.006163 | 0.000746 | 0.322067 |
| Wide scans | 4 | 7.55% | 0.005036 | 0.300685 | 0.005490 | 0.042496 | 0.353707 |
| Filters | 10 | 3.26% | 0.001469 | 0.129666 | 0.005469 | 0.000635 | 0.137239 |
| Lookups | 9 | 1.94% | 0.014874 | 0.077324 | 0.011742 | 0.130471 | 0.234412 |
| Distinct | 5 | 1.49% | 0.000629 | 0.059131 | 0.002568 | 0.000292 | 0.062620 |
| Sets | 2 | 1.26% | 0.000277 | 0.050008 | 0.001152 | 0.000121 | 0.051558 |
| Windows | 1 | 0.30% | 0.000149 | 0.011843 | 0.000541 | 0.000051 | 0.012585 |
| **All common answers** | 109 | 100.00% | 0.038484 | 3.981638 | 0.081312 | 0.225097 | 4.326532 |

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
| Standard (80) | 2.455401 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.547253 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.323879 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.547253 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.840277 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.764815 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353707 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.322067 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234412 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137239 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062620 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051558 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012585 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.547253 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.846323 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.608153 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.519840 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.323879 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263172 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217912 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.483146 | 4.586012 | 0.102866 |
| Including session setup | 4.654343 | 4.758539 | 0.104195 |

**Drop** on the SQL-through-Arrow total.
