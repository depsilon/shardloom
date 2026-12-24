## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014542 | 0.014491 | 0.014704 | 0.014620 |
| Context creation | 0.157337 | 0.155928 | 0.155899 | 0.156562 |
| Registration | 0.000899 | 0.000900 | 0.000889 | 0.000900 |
| Session setup | 0.172778 | 0.171319 | 0.171493 | 0.172082 |
| SQL declaration | 0.042495 | 0.043798 | 0.041995 | 0.042385 |
| Engine execution | 13.467865 | 19.589090 | 17.332577 | 12.306622 |
| Other work inside `collect()` | 0.077843 | 0.193584 | 0.068267 | 0.062229 |
| Public `collect()` | 13.545708 | 19.782674 | 17.400844 | 12.368851 |
| Arrow export | 0.276799 | 0.272726 | 0.275957 | 0.277059 |
| Execution through Arrow | 13.822507 | 20.055400 | 17.676800 | 12.645910 |
| **SQL through Arrow** | 13.865002 | 20.099199 | 17.718795 | 12.688295 |
| **With session setup** | 14.037781 | 20.270518 | 17.890288 | 12.860377 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097365 | 0.553065 | 0.655485 | 0.252203 |
| Filters | 10 | 0.135191 | 0.242926 | 0.187709 | 0.087735 |
| Grouping | 25 | 1.322011 | 2.106167 | 1.787184 | 1.322353 |
| Distinct | 5 | 0.546950 | 0.178384 | 0.675587 | 0.535554 |
| Top-K | 9 | 1.110330 | 1.404130 | 1.812454 | 0.813969 |
| Joins | 24 | 1.347366 | 3.370894 | 1.855023 | 1.280196 |
| Sets | 2 | 0.358090 | 0.156720 | 0.339904 | 0.285032 |
| Windows | 1 | 0.038507 | 0.094203 | 0.040873 | 0.040765 |
| Wide scans | 4 | 0.596743 | 0.001055 | 0.781555 | 0.443644 |
| TPC-H | 22 | 7.915312 | 11.481547 | 9.196802 | 7.245171 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250465 | 0.718387 | 0.803978 | 0.403620 |
| Filters | 10 | 0.142684 | 0.257826 | 0.194358 | 0.094240 |
| Grouping | 25 | 1.389126 | 2.189033 | 1.851695 | 1.386130 |
| Distinct | 5 | 0.550469 | 0.185736 | 0.678710 | 0.538565 |
| Top-K | 9 | 1.118259 | 1.427702 | 1.819143 | 0.819871 |
| Joins | 24 | 1.366349 | 3.406971 | 1.872157 | 1.296580 |
| Sets | 2 | 0.359621 | 0.159561 | 0.341332 | 0.286412 |
| Windows | 1 | 0.039228 | 0.095591 | 0.041588 | 0.041389 |
| Wide scans | 4 | 0.651632 | 0.064790 | 0.835159 | 0.496756 |
| TPC-H | 22 | 7.997169 | 11.593600 | 9.280675 | 7.324731 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014542 | 0.014491 | 0.014704 | 0.014620 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157337 | 0.155928 | 0.155899 | 0.156562 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000899 | 0.000900 | 0.000889 | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172778 | 0.171319 | 0.171493 | 0.172082 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037673 | 0.039159 | 0.037406 | 0.037679 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.855608 | 18.834152 | 16.626427 | 11.686669 | — | — | — |
| Other work inside `collect()` | 0.075740 | 0.189340 | 0.066383 | 0.060440 | — | — | — |
| Public `collect()` | 12.931349 | 19.023492 | 16.692810 | 11.747109 | 2.318495 | — | — |
| Arrow export | 0.226195 | 0.220725 | 0.222073 | 0.225538 | 0.214507 | — | — |
| Execution through Arrow | 13.157544 | 19.244216 | 16.914883 | 11.972647 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.195217 | 19.283376 | 16.952289 | 12.010326 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.367995 | 19.454695 | 17.123782 | 12.182408 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014542 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157337 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172778 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037673 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.855608 | — | — | — |
| Other work inside `collect()` | 0.075740 | — | — | — |
| Public `collect()` | 12.931349 | 2.318495 | — | — |
| Arrow export | 0.226195 | 0.214507 | — | — |
| Execution through Arrow | 13.157544 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.195217 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.367995 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 57.07% | 0.004153 | 7.337138 | 0.019090 | 0.001801 | 7.362182 |
| Joins | 24 | 10.48% | 0.003290 | 1.347366 | 0.014134 | 0.001559 | 1.366349 |
| Grouping | 24 | 10.02% | 0.007552 | 1.287928 | 0.013533 | 0.045316 | 1.354329 |
| Top-K | 9 | 8.64% | 0.001105 | 1.110330 | 0.006093 | 0.000731 | 1.118259 |
| Wide scans | 4 | 4.64% | 0.004923 | 0.596743 | 0.004510 | 0.045456 | 0.651632 |
| Distinct | 5 | 4.25% | 0.000618 | 0.546950 | 0.002599 | 0.000302 | 0.550469 |
| Sets | 2 | 2.79% | 0.000264 | 0.358090 | 0.001133 | 0.000134 | 0.359621 |
| Filters | 10 | 1.05% | 0.001437 | 0.135191 | 0.005437 | 0.000619 | 0.142684 |
| Lookups | 9 | 0.76% | 0.014193 | 0.097365 | 0.008683 | 0.130224 | 0.250465 |
| Windows | 1 | 0.30% | 0.000138 | 0.038507 | 0.000529 | 0.000053 | 0.039228 |
| **All common answers** | 109 | 100.00% | 0.037673 | 12.855608 | 0.075740 | 0.226195 | 13.195217 |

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
| TPC-H (21) | 7.362182 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.187879 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.645156 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.362182 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.366349 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.354329 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.118259 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.651632 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.550469 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.359621 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.250465 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.142684 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039228 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.362182 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.687368 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.505075 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.104652 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.645156 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.447517 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.443267 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 14.125529 | 13.865002 | -0.260527 |
| Including session setup | 14.300432 | 14.037781 | -0.262651 |

**Retain** on the SQL-through-Arrow total.
