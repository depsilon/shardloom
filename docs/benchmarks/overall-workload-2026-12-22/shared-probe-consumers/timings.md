## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014352 | 0.014485 | 0.014597 | 0.014453 |
| Context creation | 0.154401 | 0.156242 | 0.156071 | 0.157678 |
| Registration | 0.000884 | 0.000897 | 0.000898 | 0.000899 |
| Session setup | 0.169638 | 0.171623 | 0.171566 | 0.173030 |
| SQL declaration | 0.042323 | 0.044983 | 0.043100 | 0.043297 |
| Engine execution | 5.294290 | 8.288696 | 7.540739 | 4.977150 |
| Other work inside `collect()` | 0.082607 | 0.204419 | 0.074062 | 0.068341 |
| Public `collect()` | 5.376897 | 8.493115 | 7.614801 | 5.045491 |
| Arrow export | 0.275186 | 0.271125 | 0.271762 | 0.281668 |
| Execution through Arrow | 5.652083 | 8.764239 | 7.886563 | 5.327158 |
| **SQL through Arrow** | 5.694406 | 8.809223 | 7.929663 | 5.370456 |
| **With session setup** | 5.864044 | 8.980846 | 8.101229 | 5.543486 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076672 | 0.479473 | 0.319191 | 0.210969 |
| Filters | 10 | 0.137762 | 0.270652 | 0.171286 | 0.092519 |
| Grouping | 25 | 0.749420 | 1.167324 | 1.164302 | 0.772988 |
| Distinct | 5 | 0.057270 | 0.086160 | 0.061021 | 0.039123 |
| Top-K | 9 | 0.326715 | 0.582469 | 0.952195 | 0.458643 |
| Joins | 24 | 1.251469 | 2.326939 | 1.516397 | 1.176036 |
| Sets | 2 | 0.050459 | 0.055772 | 0.047640 | 0.029491 |
| Windows | 1 | 0.011882 | 0.042075 | 0.013599 | 0.014491 |
| Wide scans | 4 | 0.507801 | 0.000722 | 0.692873 | 0.343090 |
| TPC-H | 22 | 2.124840 | 3.277109 | 2.602234 | 1.839798 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.230561 | 0.652872 | 0.473542 | 0.369648 |
| Filters | 10 | 0.145186 | 0.285434 | 0.177922 | 0.098952 |
| Grouping | 25 | 0.821207 | 1.254058 | 1.229683 | 0.842466 |
| Distinct | 5 | 0.060684 | 0.093246 | 0.064036 | 0.042064 |
| Top-K | 9 | 0.334593 | 0.607130 | 0.958796 | 0.464553 |
| Joins | 24 | 1.270109 | 2.362184 | 1.533551 | 1.192314 |
| Sets | 2 | 0.051965 | 0.058706 | 0.048956 | 0.031365 |
| Windows | 1 | 0.012628 | 0.043520 | 0.014317 | 0.015134 |
| Wide scans | 4 | 0.563549 | 0.066744 | 0.748180 | 0.397701 |
| TPC-H | 22 | 2.203922 | 3.385328 | 2.680678 | 1.916258 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014352 | 0.014485 | 0.014597 | 0.014453 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154401 | 0.156242 | 0.156071 | 0.157678 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000884 | 0.000897 | 0.000898 | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169638 | 0.171623 | 0.171566 | 0.173030 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037577 | 0.040152 | 0.038272 | 0.038237 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.914444 | 7.762696 | 7.077309 | 4.609176 | — | — | — |
| Other work inside `collect()` | 0.079553 | 0.198935 | 0.071097 | 0.065556 | — | — | — |
| Public `collect()` | 4.993997 | 7.961631 | 7.148405 | 4.674732 | 2.318495 | — | — |
| Arrow export | 0.227823 | 0.224826 | 0.224223 | 0.234224 | 0.214507 | — | — |
| Execution through Arrow | 5.221820 | 8.186457 | 7.372628 | 4.908956 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.259396 | 8.226609 | 7.410900 | 4.947193 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.429035 | 8.398233 | 7.582466 | 5.120223 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014352 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154401 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000884 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169638 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037577 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.914444 | — | — | — |
| Other work inside `collect()` | 0.079553 | — | — | — |
| Public `collect()` | 4.993997 | 2.318495 | — | — |
| Arrow export | 0.227823 | 0.214507 | — | — |
| Execution through Arrow | 5.221820 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.259396 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.429035 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.302558 | 0.332927 | 0.969631 | 32.7% |
| Direct joins, outer joins and fanout | 22 | 0.977249 | 0.429731 | 0.547518 | 18.5% |
| Wide scans | 4 | 0.563549 | 0.204993 | 0.358556 | 12.1% |
| Repeated inputs and subqueries | 9 | 0.529737 | 0.192092 | 0.337645 | 11.4% |
| Grouping and DISTINCT | 30 | 0.905540 | 0.638792 | 0.266749 | 9.0% |
| Lookups and filters | 19 | 0.375748 | 0.158682 | 0.217066 | 7.3% |
| Decimal and conditional reductions | 2 | 0.205830 | 0.032820 | 0.173010 | 5.8% |
| Top-K | 9 | 0.334593 | 0.263112 | 0.071481 | 2.4% |
| Sets | 2 | 0.051965 | 0.036130 | 0.015835 | 0.5% |
| Windows | 1 | 0.012628 | 0.004359 | 0.008269 | 0.3% |
| **All common answers** | 109 | 5.259396 | 2.293637 | 2.965759 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.19% | 0.003917 | 1.778663 | 0.018929 | 0.001796 | 1.803305 |
| Joins | 24 | 25.47% | 0.003270 | 1.251469 | 0.013889 | 0.001480 | 1.270109 |
| Grouping | 24 | 14.56% | 0.007536 | 0.715752 | 0.014320 | 0.049208 | 0.786815 |
| Wide scans | 4 | 10.33% | 0.005099 | 0.507801 | 0.005452 | 0.045197 | 0.563549 |
| Top-K | 9 | 6.65% | 0.001095 | 0.326715 | 0.006060 | 0.000723 | 0.334593 |
| Filters | 10 | 2.80% | 0.001460 | 0.137762 | 0.005368 | 0.000597 | 0.145186 |
| Lookups | 9 | 1.56% | 0.014164 | 0.076672 | 0.011363 | 0.128362 | 0.230561 |
| Distinct | 5 | 1.17% | 0.000616 | 0.057270 | 0.002513 | 0.000286 | 0.060684 |
| Sets | 2 | 1.03% | 0.000272 | 0.050459 | 0.001115 | 0.000119 | 0.051965 |
| Windows | 1 | 0.24% | 0.000148 | 0.011882 | 0.000542 | 0.000055 | 0.012628 |
| **All common answers** | 109 | 100.00% | 0.037577 | 4.914444 | 0.079553 | 0.227823 | 5.259396 |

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
| Standard (80) | 3.115849 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.803305 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.340242 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.803305 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.270109 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.786815 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.563549 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.334593 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.230561 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.145186 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060684 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051965 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012628 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.803305 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.019252 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.880440 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.737160 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.340242 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262203 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.216795 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.798531 | 5.694406 | -0.104126 |
| Including session setup | 5.970058 | 5.864044 | -0.106014 |

**Retain** on the SQL-through-Arrow total.
