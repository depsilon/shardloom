## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014691 | 0.014316 | 0.014766 | 0.014705 |
| Context creation | 0.159036 | 0.157000 | 0.156307 | 0.158513 |
| Registration | 0.000908 | 0.000892 | 0.000899 | 0.000909 |
| Session setup | 0.174635 | 0.172208 | 0.171971 | 0.174127 |
| SQL declaration | 0.043017 | 0.044479 | 0.042885 | 0.043808 |
| Engine execution | 4.217054 | 7.101664 | 5.676370 | 3.637201 |
| Other work inside `collect()` | 0.084200 | 0.204385 | 0.075199 | 0.069235 |
| Public `collect()` | 4.301254 | 7.306049 | 5.751570 | 3.706436 |
| Arrow export | 0.272551 | 0.271025 | 0.270680 | 0.279820 |
| Execution through Arrow | 4.573806 | 7.577074 | 6.022250 | 3.986256 |
| **SQL through Arrow** | 4.616823 | 7.621553 | 6.065135 | 4.030064 |
| **With session setup** | 4.791457 | 7.793761 | 6.237106 | 4.204191 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077123 | 0.486688 | 0.295291 | 0.198093 |
| Filters | 10 | 0.129040 | 0.266324 | 0.167681 | 0.082826 |
| Grouping | 25 | 0.720447 | 1.178938 | 1.034280 | 0.679425 |
| Distinct | 5 | 0.058704 | 0.089009 | 0.062266 | 0.039117 |
| Top-K | 9 | 0.313292 | 0.575081 | 0.816209 | 0.302979 |
| Joins | 24 | 0.922754 | 1.623771 | 1.128982 | 0.821040 |
| Sets | 2 | 0.049754 | 0.058645 | 0.049018 | 0.029100 |
| Windows | 1 | 0.011782 | 0.043823 | 0.013664 | 0.014468 |
| Wide scans | 4 | 0.296873 | 0.000700 | 0.000420 | 0.130346 |
| TPC-H | 22 | 1.637286 | 2.778686 | 2.108559 | 1.339807 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233111 | 0.659736 | 0.450292 | 0.356986 |
| Filters | 10 | 0.136676 | 0.281139 | 0.174579 | 0.089456 |
| Grouping | 25 | 0.790604 | 1.264825 | 1.101054 | 0.749605 |
| Distinct | 5 | 0.062156 | 0.096189 | 0.065425 | 0.042024 |
| Top-K | 9 | 0.321374 | 0.600092 | 0.822995 | 0.309082 |
| Joins | 24 | 0.941728 | 1.659156 | 1.146697 | 0.837458 |
| Sets | 2 | 0.051285 | 0.061628 | 0.050395 | 0.030944 |
| Windows | 1 | 0.012502 | 0.045283 | 0.014345 | 0.015094 |
| Wide scans | 4 | 0.349998 | 0.067051 | 0.051964 | 0.182389 |
| TPC-H | 22 | 1.717388 | 2.886457 | 2.187387 | 1.417028 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014691 | 0.014316 | 0.014766 | 0.014705 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159036 | 0.157000 | 0.156307 | 0.158513 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000908 | 0.000892 | 0.000899 | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174635 | 0.172208 | 0.171971 | 0.174127 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037896 | 0.039600 | 0.038144 | 0.038446 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.012958 | 6.799168 | 5.401034 | 3.447712 | — | — | — |
| Other work inside `collect()` | 0.081030 | 0.199025 | 0.072264 | 0.066304 | — | — | — |
| Public `collect()` | 4.093988 | 6.998193 | 5.473299 | 3.514016 | 2.318495 | — | — |
| Arrow export | 0.225128 | 0.224933 | 0.222868 | 0.232360 | 0.214507 | — | — |
| Execution through Arrow | 4.319116 | 7.223126 | 5.696166 | 3.746377 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.357012 | 7.262726 | 5.734310 | 3.784823 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.531647 | 7.434934 | 5.906281 | 3.958950 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014691 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159036 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174635 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037896 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.012958 | — | — | — |
| Other work inside `collect()` | 0.081030 | — | — | — |
| Public `collect()` | 4.093988 | 2.318495 | — | — |
| Arrow export | 0.225128 | 0.214507 | — | — |
| Execution through Arrow | 4.319116 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.357012 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.531647 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.022864 | 0.332927 | 0.689938 | 33.4% |
| Direct joins, outer joins and fanout | 22 | 0.745986 | 0.429731 | 0.316255 | 15.3% |
| Repeated inputs and subqueries | 9 | 0.458940 | 0.192092 | 0.266848 | 12.9% |
| Grouping and DISTINCT | 30 | 0.865774 | 0.638792 | 0.226982 | 11.0% |
| Lookups and filters | 19 | 0.369787 | 0.158682 | 0.211105 | 10.2% |
| Wide scans | 4 | 0.349998 | 0.204993 | 0.145005 | 7.0% |
| Decimal and conditional reductions | 2 | 0.158501 | 0.032820 | 0.125681 | 6.1% |
| Top-K | 9 | 0.321374 | 0.263112 | 0.058262 | 2.8% |
| Sets | 2 | 0.051285 | 0.036130 | 0.015155 | 0.7% |
| Windows | 1 | 0.012502 | 0.004359 | 0.008143 | 0.4% |
| **All common answers** | 109 | 4.357012 | 2.293637 | 2.063375 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.56% | 0.003924 | 1.467288 | 0.019380 | 0.001814 | 1.492406 |
| Joins | 24 | 22.99% | 0.003325 | 0.922754 | 0.014162 | 0.001488 | 0.941728 |
| Grouping | 24 | 17.10% | 0.007657 | 0.686349 | 0.014565 | 0.047203 | 0.755775 |
| Top-K | 9 | 7.81% | 0.001123 | 0.313292 | 0.006215 | 0.000744 | 0.321374 |
| Wide scans | 4 | 7.40% | 0.005016 | 0.296873 | 0.005448 | 0.042662 | 0.349998 |
| Filters | 10 | 3.22% | 0.001505 | 0.129040 | 0.005511 | 0.000620 | 0.136676 |
| Lookups | 9 | 1.92% | 0.014322 | 0.077123 | 0.011527 | 0.130139 | 0.233111 |
| Distinct | 5 | 1.46% | 0.000613 | 0.058704 | 0.002549 | 0.000290 | 0.062156 |
| Sets | 2 | 1.24% | 0.000273 | 0.049754 | 0.001142 | 0.000116 | 0.051285 |
| Windows | 1 | 0.29% | 0.000138 | 0.011782 | 0.000530 | 0.000053 | 0.012502 |
| **All common answers** | 109 | 100.00% | 0.037896 | 4.012958 | 0.081030 | 0.225128 | 4.357012 |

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
| Standard (80) | 2.545819 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.492406 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.318787 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.492406 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.941728 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.755775 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.349998 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.321374 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233111 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.136676 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062156 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051285 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012502 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.492406 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.841806 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.716494 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.516258 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.318787 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.260600 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.210661 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.589339 | 4.616823 | 0.027484 |
| Including session setup | 4.757814 | 4.791457 | 0.033644 |

**Drop** on the SQL-through-Arrow total.
