## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014543 | 0.014563 | 0.014503 | 0.014743 |
| Context creation | 0.158258 | 0.160604 | 0.157111 | 0.157933 |
| Registration | 0.000904 | 0.000899 | 0.000893 | 0.000897 |
| Session setup | 0.173706 | 0.176066 | 0.172507 | 0.173574 |
| SQL declaration | 0.043672 | 0.045397 | 0.043402 | 0.043132 |
| Engine execution | 5.086711 | 8.314026 | 7.273956 | 4.654153 |
| Other work inside `collect()` | 0.085498 | 0.208157 | 0.075483 | 0.069692 |
| Public `collect()` | 5.172209 | 8.522183 | 7.349439 | 4.723846 |
| Arrow export | 0.276575 | 0.278444 | 0.277730 | 0.285951 |
| Execution through Arrow | 5.448784 | 8.800627 | 7.627169 | 5.009796 |
| **SQL through Arrow** | 5.492456 | 8.846024 | 7.670571 | 5.052928 |
| **With session setup** | 5.666162 | 9.022090 | 7.843078 | 5.226502 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078019 | 0.489463 | 0.318697 | 0.208267 |
| Filters | 10 | 0.131128 | 0.267541 | 0.159761 | 0.081526 |
| Grouping | 25 | 0.767680 | 1.194867 | 1.167115 | 0.767953 |
| Distinct | 5 | 0.059881 | 0.090145 | 0.062276 | 0.039307 |
| Top-K | 9 | 0.331133 | 0.586499 | 0.960136 | 0.455686 |
| Joins | 24 | 1.207863 | 2.257091 | 1.439318 | 1.087125 |
| Sets | 2 | 0.049931 | 0.056941 | 0.048706 | 0.028483 |
| Windows | 1 | 0.011825 | 0.043919 | 0.013683 | 0.013876 |
| Wide scans | 4 | 0.297806 | 0.000730 | 0.454095 | 0.135743 |
| TPC-H | 22 | 2.151445 | 3.326829 | 2.650171 | 1.836186 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.238492 | 0.664257 | 0.474634 | 0.372664 |
| Filters | 10 | 0.138865 | 0.282719 | 0.166686 | 0.088147 |
| Grouping | 25 | 0.838221 | 1.283737 | 1.234355 | 0.838117 |
| Distinct | 5 | 0.063457 | 0.097416 | 0.065383 | 0.042326 |
| Top-K | 9 | 0.339278 | 0.611488 | 0.966965 | 0.461728 |
| Joins | 24 | 1.227647 | 2.293637 | 1.456812 | 1.103887 |
| Sets | 2 | 0.051477 | 0.059960 | 0.050123 | 0.030443 |
| Windows | 1 | 0.012566 | 0.045388 | 0.014361 | 0.014529 |
| Wide scans | 4 | 0.351136 | 0.069584 | 0.507166 | 0.187674 |
| TPC-H | 22 | 2.231317 | 3.437837 | 2.734084 | 1.913413 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014543 | 0.014563 | 0.014503 | 0.014743 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158258 | 0.160604 | 0.157111 | 0.157933 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000904 | 0.000899 | 0.000893 | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173706 | 0.176066 | 0.172507 | 0.173574 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038816 | 0.040644 | 0.038536 | 0.038338 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.696746 | 7.783161 | 6.797184 | 4.277422 | — | — | — |
| Other work inside `collect()` | 0.082439 | 0.202729 | 0.072537 | 0.066886 | — | — | — |
| Public `collect()` | 4.779185 | 7.985891 | 6.869720 | 4.344308 | 2.318495 | — | — |
| Arrow export | 0.229195 | 0.229808 | 0.225508 | 0.238045 | 0.214507 | — | — |
| Execution through Arrow | 5.008380 | 8.215699 | 7.095229 | 4.582352 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.047196 | 8.256343 | 7.133764 | 4.620690 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.220902 | 8.432409 | 7.306271 | 4.794264 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014543 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158258 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173706 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038816 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.696746 | — | — | — |
| Other work inside `collect()` | 0.082439 | — | — | — |
| Public `collect()` | 4.779185 | 2.318495 | — | — |
| Arrow export | 0.229195 | 0.214507 | — | — |
| Execution through Arrow | 5.008380 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.047196 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.220902 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.327111 | 0.332927 | 0.994184 | 36.1% |
| Direct joins, outer joins and fanout | 22 | 0.925117 | 0.429731 | 0.495386 | 18.0% |
| Repeated inputs and subqueries | 9 | 0.529985 | 0.192092 | 0.337892 | 12.3% |
| Grouping and DISTINCT | 30 | 0.925587 | 0.638792 | 0.286795 | 10.4% |
| Lookups and filters | 19 | 0.377357 | 0.158682 | 0.218675 | 7.9% |
| Decimal and conditional reductions | 2 | 0.207583 | 0.032820 | 0.174764 | 6.3% |
| Wide scans | 4 | 0.351136 | 0.204993 | 0.146143 | 5.3% |
| Top-K | 9 | 0.339278 | 0.263112 | 0.076166 | 2.8% |
| Sets | 2 | 0.051477 | 0.036130 | 0.015347 | 0.6% |
| Windows | 1 | 0.012566 | 0.004359 | 0.008207 | 0.3% |
| **All common answers** | 109 | 5.047196 | 2.293637 | 2.753559 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 38.22% | 0.004052 | 1.795283 | 0.019362 | 0.001901 | 1.820599 |
| Joins | 24 | 25.72% | 0.003511 | 1.207863 | 0.014718 | 0.001554 | 1.227647 |
| Grouping | 24 | 15.63% | 0.007898 | 0.733877 | 0.014948 | 0.046956 | 0.803680 |
| Top-K | 9 | 7.05% | 0.001154 | 0.331133 | 0.006244 | 0.000747 | 0.339278 |
| Wide scans | 4 | 6.34% | 0.005012 | 0.297806 | 0.005495 | 0.042823 | 0.351136 |
| Filters | 10 | 2.79% | 0.001521 | 0.131128 | 0.005583 | 0.000634 | 0.138865 |
| Lookups | 9 | 1.66% | 0.014603 | 0.078019 | 0.011784 | 0.134086 | 0.238492 |
| Distinct | 5 | 1.27% | 0.000640 | 0.059881 | 0.002616 | 0.000319 | 0.063457 |
| Sets | 2 | 1.06% | 0.000277 | 0.049931 | 0.001148 | 0.000121 | 0.051477 |
| Windows | 1 | 0.25% | 0.000146 | 0.011825 | 0.000541 | 0.000054 | 0.012566 |
| **All common answers** | 109 | 100.00% | 0.038816 | 4.696746 | 0.082439 | 0.229195 | 5.047196 |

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
| Standard (80) | 2.880342 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.820599 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.346255 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.820599 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.227647 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.803680 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.351136 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.339278 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.238492 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138865 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063457 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051477 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012566 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.820599 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 0.978342 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.892466 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.527924 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.346255 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263453 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.218157 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.694406 | 5.492456 | -0.201950 |
| Including session setup | 5.864044 | 5.666162 | -0.197882 |

**Retain** on the SQL-through-Arrow total.
