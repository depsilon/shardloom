## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014755 | 0.014648 | 0.014606 | 0.014640 |
| Context creation | 0.158050 | 0.156359 | 0.156634 | 0.158164 |
| Registration | 0.000902 | 0.000896 | 0.000901 | 0.000909 |
| Session setup | 0.173707 | 0.171904 | 0.172141 | 0.173713 |
| SQL declaration | 0.042641 | 0.044254 | 0.042307 | 0.042934 |
| Engine execution | 7.512482 | 13.021574 | 11.458734 | 7.007699 |
| Other work inside `collect()` | 0.077718 | 0.191627 | 0.067869 | 0.062022 |
| Public `collect()` | 7.590201 | 13.213201 | 11.526603 | 7.069721 |
| Arrow export | 0.272058 | 0.269928 | 0.274428 | 0.270413 |
| Execution through Arrow | 7.862258 | 13.483129 | 11.801032 | 7.340134 |
| **SQL through Arrow** | 7.904900 | 13.527382 | 11.843339 | 7.383069 |
| **With session setup** | 8.078607 | 13.699286 | 12.015480 | 7.556782 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098038 | 0.552309 | 0.650511 | 0.251632 |
| Filters | 10 | 0.134907 | 0.238408 | 0.185442 | 0.087623 |
| Grouping | 25 | 1.181323 | 1.990214 | 1.643942 | 1.145811 |
| Distinct | 5 | 0.169008 | 0.184036 | 0.204351 | 0.154829 |
| Top-K | 9 | 0.559208 | 1.392091 | 1.800998 | 0.794459 |
| Joins | 24 | 1.335091 | 3.391520 | 1.837555 | 1.267392 |
| Sets | 2 | 0.144230 | 0.153305 | 0.137481 | 0.089879 |
| Windows | 1 | 0.040462 | 0.094434 | 0.040948 | 0.042613 |
| Wide scans | 4 | 0.600463 | 0.001055 | 0.777357 | 0.444574 |
| TPC-H | 22 | 3.249752 | 5.024203 | 4.180149 | 2.728886 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.248146 | 0.717345 | 0.798930 | 0.399818 |
| Filters | 10 | 0.142475 | 0.253192 | 0.192226 | 0.094046 |
| Grouping | 25 | 1.248415 | 2.072623 | 1.708221 | 1.209418 |
| Distinct | 5 | 0.172491 | 0.191378 | 0.207445 | 0.157860 |
| Top-K | 9 | 0.567156 | 1.415610 | 1.807683 | 0.800347 |
| Joins | 24 | 1.354132 | 3.427020 | 1.854396 | 1.283803 |
| Sets | 2 | 0.145704 | 0.156072 | 0.138840 | 0.091163 |
| Windows | 1 | 0.041196 | 0.095819 | 0.041621 | 0.043275 |
| Wide scans | 4 | 0.655346 | 0.065083 | 0.831363 | 0.498181 |
| TPC-H | 22 | 3.329840 | 5.133241 | 4.262612 | 2.805159 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014755 | 0.014648 | 0.014606 | 0.014640 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158050 | 0.156359 | 0.156634 | 0.158164 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000902 | 0.000896 | 0.000901 | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173707 | 0.171904 | 0.172141 | 0.173713 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037804 | 0.039316 | 0.037678 | 0.037934 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.110060 | 12.491301 | 10.970677 | 6.604440 | — | — | — |
| Other work inside `collect()` | 0.075642 | 0.187403 | 0.065961 | 0.060204 | — | — | — |
| Public `collect()` | 7.185702 | 12.678704 | 11.036638 | 6.664644 | 2.318495 | — | — |
| Arrow export | 0.223071 | 0.220810 | 0.221850 | 0.222270 | 0.214507 | — | — |
| Execution through Arrow | 7.408773 | 12.899514 | 11.258488 | 6.886915 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.446577 | 12.938830 | 11.296166 | 6.924849 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.620284 | 13.110734 | 11.468307 | 7.098562 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014755 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158050 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173707 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037804 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.110060 | — | — | — |
| Other work inside `collect()` | 0.075642 | — | — | — |
| Public `collect()` | 7.185702 | 2.318495 | — | — |
| Arrow export | 0.223071 | 0.214507 | — | — |
| Execution through Arrow | 7.408773 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.446577 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.620284 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.989430 | 0.332927 | 1.656504 | 32.1% |
| Grouping and DISTINCT | 30 | 1.469528 | 0.638792 | 0.830736 | 16.1% |
| Repeated inputs and subqueries | 9 | 0.903705 | 0.192092 | 0.711613 | 13.8% |
| Direct joins, outer joins and fanout | 22 | 1.059051 | 0.429731 | 0.629320 | 12.2% |
| Wide scans | 4 | 0.655346 | 0.204993 | 0.450353 | 8.7% |
| Top-K | 9 | 0.567156 | 0.263112 | 0.304045 | 5.9% |
| Lookups and filters | 19 | 0.390621 | 0.158682 | 0.231938 | 4.5% |
| Decimal and conditional reductions | 2 | 0.224839 | 0.032820 | 0.192020 | 3.7% |
| Sets | 2 | 0.145704 | 0.036130 | 0.109574 | 2.1% |
| Windows | 1 | 0.041196 | 0.004359 | 0.036837 | 0.7% |
| **All common answers** | 109 | 7.446577 | 2.293637 | 5.152940 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.52% | 0.004009 | 2.880666 | 0.019064 | 0.001808 | 2.905548 |
| Joins | 24 | 18.78% | 0.003304 | 1.335091 | 0.014221 | 0.001516 | 1.354132 |
| Grouping | 24 | 16.15% | 0.007656 | 1.147987 | 0.013522 | 0.045219 | 1.214384 |
| Wide scans | 4 | 8.45% | 0.004950 | 0.600463 | 0.004456 | 0.045477 | 0.655346 |
| Top-K | 9 | 7.87% | 0.001135 | 0.559208 | 0.006075 | 0.000739 | 0.567156 |
| Distinct | 5 | 2.38% | 0.000611 | 0.169008 | 0.002562 | 0.000310 | 0.172491 |
| Sets | 2 | 2.03% | 0.000274 | 0.144230 | 0.001078 | 0.000122 | 0.145704 |
| Filters | 10 | 1.90% | 0.001511 | 0.134907 | 0.005436 | 0.000621 | 0.142475 |
| Lookups | 9 | 1.38% | 0.014214 | 0.098038 | 0.008690 | 0.127204 | 0.248146 |
| Windows | 1 | 0.57% | 0.000141 | 0.040462 | 0.000538 | 0.000055 | 0.041196 |
| **All common answers** | 109 | 100.00% | 0.037804 | 7.110060 | 0.075642 | 0.223071 | 7.446577 |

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
| Standard (80) | 4.051220 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.905548 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.489810 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.905548 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.354132 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.214384 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.655346 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.567156 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.248146 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172491 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.145704 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142475 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041196 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.905548 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.311997 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.100163 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.962719 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.489810 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.355653 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.320687 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 7.908729 | 7.904900 | -0.003829 |
| Including session setup | 8.083570 | 8.078607 | -0.004963 |

**Retain** on the SQL-through-Arrow total.
