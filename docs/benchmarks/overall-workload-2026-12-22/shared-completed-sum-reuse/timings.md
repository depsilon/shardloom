## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014610 | 0.014648 | 0.015139 | 0.015133 |
| Context creation | 0.159944 | 0.160540 | 0.161156 | 0.163629 |
| Registration | 0.000913 | 0.000918 | 0.000909 | 0.000941 |
| Session setup | 0.175467 | 0.176107 | 0.177204 | 0.179703 |
| SQL declaration | 0.045030 | 0.046722 | 0.045502 | 0.045958 |
| Engine execution | 4.051059 | 6.936746 | 5.461598 | 3.565845 |
| Other work inside `collect()` | 0.089030 | 0.212448 | 0.080768 | 0.075246 |
| Public `collect()` | 4.140089 | 7.149194 | 5.542366 | 3.641091 |
| Arrow export | 0.281226 | 0.279018 | 0.280843 | 0.291291 |
| Execution through Arrow | 4.421315 | 7.428213 | 5.823209 | 3.932383 |
| **SQL through Arrow** | 4.466345 | 7.474935 | 5.868712 | 3.978341 |
| **With session setup** | 4.641812 | 7.651042 | 6.045916 | 4.158044 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.080186 | 0.495395 | 0.324257 | 0.229933 |
| Filters | 10 | 0.130654 | 0.267089 | 0.164551 | 0.086146 |
| Grouping | 25 | 0.738165 | 1.177706 | 1.038334 | 0.698531 |
| Distinct | 5 | 0.060231 | 0.090147 | 0.061694 | 0.039297 |
| Top-K | 9 | 0.322226 | 0.586175 | 0.821198 | 0.318978 |
| Joins | 24 | 0.799574 | 1.538638 | 0.970858 | 0.741425 |
| Sets | 2 | 0.051260 | 0.057796 | 0.048858 | 0.029228 |
| Windows | 1 | 0.011938 | 0.043447 | 0.013919 | 0.015011 |
| Wide scans | 4 | 0.310544 | 0.000750 | 0.000437 | 0.147688 |
| TPC-H | 22 | 1.546281 | 2.679601 | 2.017492 | 1.259608 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.240834 | 0.673325 | 0.486259 | 0.399226 |
| Filters | 10 | 0.138766 | 0.282535 | 0.172157 | 0.093544 |
| Grouping | 25 | 0.812614 | 1.267629 | 1.107792 | 0.770566 |
| Distinct | 5 | 0.063877 | 0.097611 | 0.065042 | 0.042577 |
| Top-K | 9 | 0.330711 | 0.612027 | 0.828353 | 0.325428 |
| Joins | 24 | 0.820057 | 1.576509 | 0.990222 | 0.759591 |
| Sets | 2 | 0.052856 | 0.060931 | 0.050361 | 0.031195 |
| Windows | 1 | 0.012736 | 0.044979 | 0.014658 | 0.015741 |
| Wide scans | 4 | 0.365655 | 0.069031 | 0.054191 | 0.201478 |
| TPC-H | 22 | 1.628240 | 2.790358 | 2.099678 | 1.338996 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014610 | 0.014648 | 0.015139 | 0.015133 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159944 | 0.160540 | 0.161156 | 0.163629 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000913 | 0.000918 | 0.000909 | 0.000941 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175467 | 0.176107 | 0.177204 | 0.179703 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040036 | 0.041700 | 0.040583 | 0.041047 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.842371 | 6.631354 | 5.183964 | 3.369083 | — | — | — |
| Other work inside `collect()` | 0.085777 | 0.206830 | 0.077565 | 0.072322 | — | — | — |
| Public `collect()` | 3.928148 | 6.838185 | 5.261529 | 3.441405 | 2.318495 | — | — |
| Arrow export | 0.233356 | 0.232061 | 0.232012 | 0.243071 | 0.214507 | — | — |
| Execution through Arrow | 4.161504 | 7.070246 | 5.493541 | 3.684476 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.201540 | 7.111946 | 5.534124 | 3.725523 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.377007 | 7.288053 | 5.711328 | 3.905226 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014610 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159944 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000913 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175467 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040036 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.842371 | — | — | — |
| Other work inside `collect()` | 0.085777 | — | — | — |
| Public `collect()` | 3.928148 | 2.318495 | — | — |
| Arrow export | 0.233356 | 0.214507 | — | — |
| Execution through Arrow | 4.161504 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.201540 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.377007 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.840067 | 0.332927 | 0.507141 | 26.6% |
| Direct joins, outer joins and fanout | 22 | 0.746938 | 0.429731 | 0.317207 | 16.6% |
| Repeated inputs and subqueries | 9 | 0.455678 | 0.192092 | 0.263586 | 13.8% |
| Grouping and DISTINCT | 30 | 0.890608 | 0.638792 | 0.251817 | 13.2% |
| Lookups and filters | 19 | 0.379600 | 0.158682 | 0.220918 | 11.6% |
| Wide scans | 4 | 0.365655 | 0.204993 | 0.160662 | 8.4% |
| Decimal and conditional reductions | 2 | 0.126691 | 0.032820 | 0.093872 | 4.9% |
| Top-K | 9 | 0.330711 | 0.263112 | 0.067600 | 3.5% |
| Sets | 2 | 0.052856 | 0.036130 | 0.016725 | 0.9% |
| Windows | 1 | 0.012736 | 0.004359 | 0.008377 | 0.4% |
| **All common answers** | 109 | 4.201540 | 2.293637 | 1.907903 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.71% | 0.004141 | 1.372049 | 0.020506 | 0.002005 | 1.398701 |
| Joins | 24 | 20.81% | 0.003620 | 0.799574 | 0.015148 | 0.001716 | 0.820057 |
| Grouping | 24 | 18.31% | 0.008028 | 0.703710 | 0.015429 | 0.050182 | 0.777348 |
| Top-K | 9 | 8.39% | 0.001196 | 0.322226 | 0.006501 | 0.000788 | 0.330711 |
| Wide scans | 4 | 8.08% | 0.005309 | 0.310544 | 0.005717 | 0.044085 | 0.365655 |
| Filters | 10 | 3.40% | 0.001603 | 0.130654 | 0.005843 | 0.000665 | 0.138766 |
| Lookups | 9 | 2.09% | 0.015035 | 0.080186 | 0.012214 | 0.133400 | 0.240834 |
| Distinct | 5 | 1.57% | 0.000656 | 0.060231 | 0.002663 | 0.000325 | 0.063877 |
| Sets | 2 | 1.33% | 0.000293 | 0.051260 | 0.001173 | 0.000129 | 0.052856 |
| Windows | 1 | 0.31% | 0.000155 | 0.011938 | 0.000581 | 0.000062 | 0.012736 |
| **All common answers** | 109 | 100.00% | 0.040036 | 3.842371 | 0.085777 | 0.233356 | 4.201540 |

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
| Standard (80) | 2.473806 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.398701 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.329034 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.398701 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.820057 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.777348 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.365655 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.330711 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.240834 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138766 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063877 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052856 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012736 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.398701 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.863117 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.588514 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.536396 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.329034 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.269042 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.216736 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.466345 | 0.124683 |
| Including session setup | 4.511398 | 4.641812 | 0.130414 |

**Drop** on the SQL-through-Arrow total.
