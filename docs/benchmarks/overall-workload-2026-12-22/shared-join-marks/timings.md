## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014710 | 0.014499 | 0.014878 | 0.014787 |
| Context creation | 0.158617 | 0.155958 | 0.158138 | 0.159087 |
| Registration | 0.000904 | 0.000899 | 0.000979 | 0.000910 |
| Session setup | 0.174231 | 0.171355 | 0.173995 | 0.174784 |
| SQL declaration | 0.043507 | 0.045182 | 0.043721 | 0.043788 |
| Engine execution | 5.401006 | 8.640797 | 7.616951 | 4.984454 |
| Other work inside `collect()` | 0.085047 | 0.208481 | 0.075914 | 0.069742 |
| Public `collect()` | 5.486052 | 8.849279 | 7.692865 | 5.054196 |
| Arrow export | 0.279500 | 0.276987 | 0.274791 | 0.287141 |
| Execution through Arrow | 5.765552 | 9.126266 | 7.967656 | 5.341337 |
| **SQL through Arrow** | 5.809059 | 9.171448 | 8.011377 | 5.385125 |
| **With session setup** | 5.983289 | 9.342803 | 8.185371 | 5.559909 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077539 | 0.483739 | 0.321740 | 0.222880 |
| Filters | 10 | 0.141275 | 0.275358 | 0.173222 | 0.091684 |
| Grouping | 25 | 0.758589 | 1.204433 | 1.157135 | 0.768929 |
| Distinct | 5 | 0.057997 | 0.087907 | 0.061728 | 0.038233 |
| Top-K | 9 | 0.331007 | 0.593169 | 0.956533 | 0.457601 |
| Joins | 24 | 1.274668 | 2.394440 | 1.529764 | 1.164424 |
| Sets | 2 | 0.050785 | 0.058297 | 0.048975 | 0.028888 |
| Windows | 1 | 0.012056 | 0.068540 | 0.013714 | 0.014281 |
| Wide scans | 4 | 0.514397 | 0.000736 | 0.699259 | 0.342548 |
| TPC-H | 22 | 2.182692 | 3.474177 | 2.654880 | 1.854985 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.238202 | 0.658281 | 0.473906 | 0.385090 |
| Filters | 10 | 0.148847 | 0.290421 | 0.180191 | 0.098311 |
| Grouping | 25 | 0.827971 | 1.293225 | 1.224926 | 0.839266 |
| Distinct | 5 | 0.061469 | 0.095212 | 0.064861 | 0.041228 |
| Top-K | 9 | 0.339078 | 0.618476 | 0.963343 | 0.463612 |
| Joins | 24 | 1.294014 | 2.430913 | 1.547301 | 1.180854 |
| Sets | 2 | 0.052367 | 0.061406 | 0.050337 | 0.030731 |
| Windows | 1 | 0.012809 | 0.070044 | 0.014389 | 0.014931 |
| Wide scans | 4 | 0.570958 | 0.067148 | 0.756996 | 0.399006 |
| TPC-H | 22 | 2.263344 | 3.586320 | 2.735127 | 1.932096 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014710 | 0.014499 | 0.014878 | 0.014787 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158617 | 0.155958 | 0.158138 | 0.159087 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000904 | 0.000899 | 0.000979 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174231 | 0.171355 | 0.173995 | 0.174784 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038412 | 0.040434 | 0.038750 | 0.038929 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.018571 | 8.107290 | 7.149600 | 4.612277 | — | — | — |
| Other work inside `collect()` | 0.081786 | 0.202969 | 0.072926 | 0.066888 | — | — | — |
| Public `collect()` | 5.100358 | 8.310259 | 7.222526 | 4.679165 | 2.318495 | — | — |
| Arrow export | 0.231481 | 0.226927 | 0.226270 | 0.239221 | 0.214507 | — | — |
| Execution through Arrow | 5.331838 | 8.537186 | 7.448796 | 4.918387 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.370251 | 8.577620 | 7.487546 | 4.957316 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.544482 | 8.748975 | 7.661541 | 5.132101 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014710 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158617 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174231 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038412 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.018571 | — | — | — |
| Other work inside `collect()` | 0.081786 | — | — | — |
| Public `collect()` | 5.100358 | 2.318495 | — | — |
| Arrow export | 0.231481 | 0.214507 | — | — |
| Execution through Arrow | 5.331838 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.370251 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.544482 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.319211 | 0.332927 | 0.986284 | 32.1% |
| Direct joins, outer joins and fanout | 22 | 0.992462 | 0.429731 | 0.562731 | 18.3% |
| Repeated inputs and subqueries | 9 | 0.566195 | 0.192092 | 0.374102 | 12.2% |
| Wide scans | 4 | 0.570958 | 0.204993 | 0.365965 | 11.9% |
| Grouping and DISTINCT | 30 | 0.922813 | 0.638792 | 0.284021 | 9.2% |
| Lookups and filters | 19 | 0.387049 | 0.158682 | 0.228367 | 7.4% |
| Decimal and conditional reductions | 2 | 0.207310 | 0.032820 | 0.174491 | 5.7% |
| Top-K | 9 | 0.339078 | 0.263112 | 0.075967 | 2.5% |
| Sets | 2 | 0.052367 | 0.036130 | 0.016236 | 0.5% |
| Windows | 1 | 0.012809 | 0.004359 | 0.008449 | 0.3% |
| **All common answers** | 109 | 5.370251 | 2.293637 | 3.076614 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.55% | 0.003955 | 1.834125 | 0.019208 | 0.001844 | 1.859133 |
| Joins | 24 | 25.40% | 0.003341 | 1.274668 | 0.014485 | 0.001520 | 1.294014 |
| Grouping | 24 | 14.44% | 0.007747 | 0.724722 | 0.014773 | 0.046134 | 0.793375 |
| Wide scans | 4 | 10.25% | 0.005245 | 0.514397 | 0.005582 | 0.045734 | 0.570958 |
| Top-K | 9 | 6.60% | 0.001124 | 0.331007 | 0.006199 | 0.000748 | 0.339078 |
| Filters | 10 | 2.82% | 0.001464 | 0.141275 | 0.005473 | 0.000635 | 0.148847 |
| Lookups | 9 | 1.55% | 0.014484 | 0.077539 | 0.011807 | 0.134372 | 0.238202 |
| Distinct | 5 | 1.16% | 0.000619 | 0.057997 | 0.002550 | 0.000303 | 0.061469 |
| Sets | 2 | 1.01% | 0.000284 | 0.050785 | 0.001168 | 0.000130 | 0.052367 |
| Windows | 1 | 0.24% | 0.000150 | 0.012056 | 0.000543 | 0.000060 | 0.012809 |
| **All common answers** | 109 | 100.00% | 0.038412 | 5.018571 | 0.081786 | 0.231481 | 5.370251 |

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
| Standard (80) | 3.168763 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.859133 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.342355 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.859133 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.294014 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.793375 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.570958 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.339078 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.238202 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148847 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061469 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052367 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012809 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.859133 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.039407 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.899087 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.746237 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.342355 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262515 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.221517 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.814803 | 5.809059 | -0.005745 |
| Including session setup | 5.986262 | 5.983289 | -0.002973 |

**Retain** on the SQL-through-Arrow total.
