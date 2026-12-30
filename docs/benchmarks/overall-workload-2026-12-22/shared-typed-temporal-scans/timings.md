## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014772 | 0.014610 | 0.014683 | 0.014639 |
| Context creation | 0.157368 | 0.156450 | 0.156581 | 0.156689 |
| Registration | 0.000902 | 0.000894 | 0.000901 | 0.000895 |
| Session setup | 0.173042 | 0.171954 | 0.172165 | 0.172223 |
| SQL declaration | 0.043009 | 0.045092 | 0.043315 | 0.042989 |
| Engine execution | 4.230018 | 7.121563 | 6.141984 | 3.651340 |
| Other work inside `collect()` | 0.084763 | 0.209866 | 0.074856 | 0.069026 |
| Public `collect()` | 4.314781 | 7.331429 | 6.216840 | 3.720367 |
| Arrow export | 0.272766 | 0.271604 | 0.268146 | 0.276696 |
| Execution through Arrow | 4.587547 | 7.603033 | 6.484986 | 3.997063 |
| **SQL through Arrow** | 4.630555 | 7.648125 | 6.528301 | 4.040052 |
| **With session setup** | 4.803598 | 7.820079 | 6.700465 | 4.212275 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078235 | 0.496095 | 0.320258 | 0.201568 |
| Filters | 10 | 0.130094 | 0.267293 | 0.158871 | 0.082941 |
| Grouping | 25 | 0.725752 | 1.166003 | 1.029768 | 0.682432 |
| Distinct | 5 | 0.058589 | 0.088251 | 0.061411 | 0.038449 |
| Top-K | 9 | 0.315366 | 0.579684 | 0.805063 | 0.303925 |
| Joins | 24 | 0.927688 | 1.616957 | 1.111828 | 0.821058 |
| Sets | 2 | 0.050322 | 0.058819 | 0.048617 | 0.028734 |
| Windows | 1 | 0.011989 | 0.042480 | 0.013606 | 0.014170 |
| Wide scans | 4 | 0.296559 | 0.000718 | 0.457242 | 0.129537 |
| TPC-H | 22 | 1.635423 | 2.805262 | 2.135320 | 1.348527 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235232 | 0.670274 | 0.473474 | 0.357674 |
| Filters | 10 | 0.137698 | 0.282282 | 0.165677 | 0.089502 |
| Grouping | 25 | 0.795143 | 1.252431 | 1.095848 | 0.752544 |
| Distinct | 5 | 0.062069 | 0.095471 | 0.064480 | 0.041338 |
| Top-K | 9 | 0.323364 | 0.604962 | 0.811860 | 0.309818 |
| Joins | 24 | 0.947023 | 1.652992 | 1.128899 | 0.837509 |
| Sets | 2 | 0.051816 | 0.061830 | 0.049986 | 0.030578 |
| Windows | 1 | 0.012713 | 0.043949 | 0.014256 | 0.014840 |
| Wide scans | 4 | 0.350006 | 0.067755 | 0.509252 | 0.181250 |
| TPC-H | 22 | 1.715492 | 2.916179 | 2.214568 | 1.424999 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014772 | 0.014610 | 0.014683 | 0.014639 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157368 | 0.156450 | 0.156581 | 0.156689 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000902 | 0.000894 | 0.000901 | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173042 | 0.171954 | 0.172165 | 0.172223 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038164 | 0.040157 | 0.038546 | 0.038186 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.025303 | 6.809490 | 5.866559 | 3.459634 | — | — | — |
| Other work inside `collect()` | 0.081629 | 0.204291 | 0.071893 | 0.066166 | — | — | — |
| Public `collect()` | 4.106932 | 7.013782 | 5.938452 | 3.525800 | 2.318495 | — | — |
| Arrow export | 0.225131 | 0.225267 | 0.220139 | 0.229285 | 0.214507 | — | — |
| Execution through Arrow | 4.332063 | 7.239049 | 6.158591 | 3.755084 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.370227 | 7.279205 | 6.197137 | 3.793271 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.543270 | 7.451160 | 6.369302 | 3.965494 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014772 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157368 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173042 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038164 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.025303 | — | — | — |
| Other work inside `collect()` | 0.081629 | — | — | — |
| Public `collect()` | 4.106932 | 2.318495 | — | — |
| Arrow export | 0.225131 | 0.214507 | — | — |
| Execution through Arrow | 4.332063 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.370227 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.543270 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.023797 | 0.332927 | 0.690870 | 33.3% |
| Direct joins, outer joins and fanout | 22 | 0.749473 | 0.429731 | 0.319742 | 15.4% |
| Repeated inputs and subqueries | 9 | 0.458142 | 0.192092 | 0.266050 | 12.8% |
| Grouping and DISTINCT | 30 | 0.870407 | 0.638792 | 0.231615 | 11.2% |
| Lookups and filters | 19 | 0.372930 | 0.158682 | 0.214248 | 10.3% |
| Wide scans | 4 | 0.350006 | 0.204993 | 0.145012 | 7.0% |
| Decimal and conditional reductions | 2 | 0.157579 | 0.032820 | 0.124759 | 6.0% |
| Top-K | 9 | 0.323364 | 0.263112 | 0.060253 | 2.9% |
| Sets | 2 | 0.051816 | 0.036130 | 0.015686 | 0.8% |
| Windows | 1 | 0.012713 | 0.004359 | 0.008353 | 0.4% |
| **All common answers** | 109 | 4.370227 | 2.293637 | 2.076590 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.38% | 0.003948 | 1.464575 | 0.019406 | 0.001834 | 1.489764 |
| Joins | 24 | 23.05% | 0.003399 | 0.927688 | 0.014437 | 0.001499 | 0.947023 |
| Grouping | 24 | 17.19% | 0.007726 | 0.691885 | 0.014616 | 0.046317 | 0.760543 |
| Top-K | 9 | 7.83% | 0.001097 | 0.315366 | 0.006162 | 0.000739 | 0.323364 |
| Wide scans | 4 | 7.37% | 0.005055 | 0.296559 | 0.005507 | 0.042885 | 0.350006 |
| Filters | 10 | 3.23% | 0.001487 | 0.130094 | 0.005491 | 0.000627 | 0.137698 |
| Lookups | 9 | 1.94% | 0.014425 | 0.078235 | 0.011809 | 0.130763 | 0.235232 |
| Distinct | 5 | 1.46% | 0.000616 | 0.058589 | 0.002557 | 0.000306 | 0.062069 |
| Sets | 2 | 1.25% | 0.000271 | 0.050322 | 0.001115 | 0.000108 | 0.051816 |
| Windows | 1 | 0.30% | 0.000141 | 0.011989 | 0.000530 | 0.000053 | 0.012713 |
| **All common answers** | 109 | 100.00% | 0.038164 | 4.025303 | 0.081629 | 0.225131 | 4.370227 |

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
| Standard (80) | 2.560959 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.489764 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.319504 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.489764 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.947023 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.760543 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.350006 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.323364 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235232 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.137698 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062069 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051816 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012713 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.489764 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.847529 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.719720 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.516545 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.319504 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262187 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214978 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.905698 | 4.630555 | -0.275143 |
| Including session setup | 5.079025 | 4.803598 | -0.275427 |

**Retain** on the SQL-through-Arrow total.
