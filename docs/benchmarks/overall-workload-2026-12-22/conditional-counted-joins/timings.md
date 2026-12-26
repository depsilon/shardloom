## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014570 | 0.014403 | 0.014791 | 0.014654 |
| Context creation | 0.157399 | 0.156574 | 0.156719 | 0.158316 |
| Registration | 0.000910 | 0.000900 | 0.000894 | 0.000902 |
| Session setup | 0.172879 | 0.171877 | 0.172405 | 0.173873 |
| SQL declaration | 0.042320 | 0.044272 | 0.042194 | 0.042548 |
| Engine execution | 8.292971 | 13.615203 | 12.569794 | 7.752610 |
| Other work inside `collect()` | 0.077277 | 0.191965 | 0.067537 | 0.061971 |
| Public `collect()` | 8.370248 | 13.807168 | 12.637331 | 7.814581 |
| Arrow export | 0.274785 | 0.269056 | 0.270119 | 0.273509 |
| Execution through Arrow | 8.645033 | 14.076224 | 12.907450 | 8.088091 |
| **SQL through Arrow** | 8.687353 | 14.120496 | 12.949644 | 8.130639 |
| **With session setup** | 8.860232 | 14.292373 | 13.122049 | 8.304511 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097826 | 0.553917 | 0.652384 | 0.250331 |
| Filters | 10 | 0.133100 | 0.243180 | 0.185275 | 0.087257 |
| Grouping | 25 | 1.173382 | 1.967762 | 1.630899 | 1.142217 |
| Distinct | 5 | 0.167964 | 0.183923 | 0.202329 | 0.154528 |
| Top-K | 9 | 0.560413 | 1.380682 | 1.787146 | 0.796370 |
| Joins | 24 | 1.331414 | 3.310449 | 1.817112 | 1.262873 |
| Sets | 2 | 0.148619 | 0.154862 | 0.137316 | 0.090946 |
| Windows | 1 | 0.038580 | 0.094184 | 0.040592 | 0.042374 |
| Wide scans | 4 | 0.602533 | 0.001070 | 0.773485 | 0.437966 |
| TPC-H | 22 | 4.039139 | 5.725174 | 5.343258 | 3.487749 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250772 | 0.719949 | 0.800880 | 0.401040 |
| Filters | 10 | 0.140592 | 0.258046 | 0.191896 | 0.093644 |
| Grouping | 25 | 1.240608 | 2.050397 | 1.694582 | 1.205642 |
| Distinct | 5 | 0.171353 | 0.191262 | 0.205416 | 0.157573 |
| Top-K | 9 | 0.568233 | 1.404096 | 1.793751 | 0.802265 |
| Joins | 24 | 1.350459 | 3.345970 | 1.833961 | 1.279409 |
| Sets | 2 | 0.150135 | 0.157639 | 0.138708 | 0.092256 |
| Windows | 1 | 0.039295 | 0.095526 | 0.041226 | 0.043019 |
| Wide scans | 4 | 0.658257 | 0.064747 | 0.826464 | 0.491373 |
| TPC-H | 22 | 4.117651 | 5.832863 | 5.422759 | 3.564418 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014570 | 0.014403 | 0.014791 | 0.014654 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157399 | 0.156574 | 0.156719 | 0.158316 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000910 | 0.000900 | 0.000894 | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172879 | 0.171877 | 0.172405 | 0.173873 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037644 | 0.039524 | 0.037519 | 0.037506 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.885827 | 13.083366 | 12.086736 | 7.346599 | — | — | — |
| Other work inside `collect()` | 0.075233 | 0.187704 | 0.065621 | 0.060132 | — | — | — |
| Public `collect()` | 7.961060 | 13.271070 | 12.152357 | 7.406731 | 2.318495 | — | — |
| Arrow export | 0.226929 | 0.221308 | 0.220537 | 0.224996 | 0.214507 | — | — |
| Execution through Arrow | 8.187989 | 13.492378 | 12.372894 | 7.631727 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.225633 | 13.531902 | 12.410413 | 7.669233 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.398512 | 13.703779 | 12.582818 | 7.843106 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014570 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157399 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172879 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037644 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.885827 | — | — | — |
| Other work inside `collect()` | 0.075233 | — | — | — |
| Public `collect()` | 7.961060 | 2.318495 | — | — |
| Arrow export | 0.226929 | 0.214507 | — | — |
| Execution through Arrow | 8.187989 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.225633 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.398512 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.273530 | 0.332927 | 1.940604 | 32.7% |
| Repeated inputs and subqueries | 9 | 1.329092 | 0.192092 | 1.137000 | 19.2% |
| Grouping and DISTINCT | 30 | 1.460973 | 0.638792 | 0.822181 | 13.9% |
| Direct joins, outer joins and fanout | 22 | 1.057206 | 0.429731 | 0.627475 | 10.6% |
| Wide scans | 4 | 0.658257 | 0.204993 | 0.453264 | 7.6% |
| Top-K | 9 | 0.568233 | 0.263112 | 0.305121 | 5.1% |
| Decimal and conditional reductions | 2 | 0.297549 | 0.032820 | 0.264729 | 4.5% |
| Lookups and filters | 19 | 0.391363 | 0.158682 | 0.232681 | 3.9% |
| Sets | 2 | 0.150135 | 0.036130 | 0.114005 | 1.9% |
| Windows | 1 | 0.039295 | 0.004359 | 0.034936 | 0.6% |
| **All common answers** | 109 | 8.225633 | 2.293637 | 5.931996 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 46.48% | 0.003996 | 3.665234 | 0.018862 | 0.001786 | 3.689879 |
| Joins | 24 | 16.88% | 0.003332 | 1.331414 | 0.014216 | 0.001497 | 1.350459 |
| Grouping | 24 | 14.46% | 0.007587 | 1.140143 | 0.013480 | 0.045450 | 1.206660 |
| Wide scans | 4 | 7.64% | 0.004994 | 0.602533 | 0.004430 | 0.046301 | 0.658257 |
| Top-K | 9 | 7.11% | 0.001089 | 0.560413 | 0.005985 | 0.000746 | 0.568233 |
| Distinct | 5 | 2.13% | 0.000590 | 0.167964 | 0.002503 | 0.000295 | 0.171353 |
| Sets | 2 | 1.88% | 0.000276 | 0.148619 | 0.001122 | 0.000119 | 0.150135 |
| Filters | 10 | 1.69% | 0.001450 | 0.133100 | 0.005406 | 0.000636 | 0.140592 |
| Lookups | 9 | 1.24% | 0.014181 | 0.097826 | 0.008711 | 0.130054 | 0.250772 |
| Windows | 1 | 0.49% | 0.000151 | 0.038580 | 0.000518 | 0.000046 | 0.039295 |
| **All common answers** | 109 | 100.00% | 0.037644 | 7.885827 | 0.075233 | 0.226929 | 8.225633 |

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
| Standard (80) | 4.046432 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 3.689879 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.489322 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 3.689879 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.350459 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.206660 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.658257 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.568233 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.250772 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.171353 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.150135 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.140592 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039295 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 3.689879 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.309084 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.095275 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.964378 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.489322 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.351138 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.326558 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 8.708758 | 8.687353 | -0.021405 |
| Including session setup | 8.880510 | 8.860232 | -0.020278 |

**Retain** on the SQL-through-Arrow total.
