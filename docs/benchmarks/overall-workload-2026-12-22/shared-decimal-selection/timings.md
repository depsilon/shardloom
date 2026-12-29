## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015066 | 0.016087 | 0.014805 | 0.015376 |
| Context creation | 0.162588 | 0.179253 | 0.161773 | 0.166337 |
| Registration | 0.000946 | 0.000975 | 0.000919 | 0.000960 |
| Session setup | 0.178600 | 0.196316 | 0.177496 | 0.182673 |
| SQL declaration | 0.045678 | 0.051525 | 0.045392 | 0.046170 |
| Engine execution | 5.596222 | 8.778905 | 7.756786 | 5.158562 |
| Other work inside `collect()` | 0.089655 | 0.218636 | 0.079891 | 0.074442 |
| Public `collect()` | 5.685877 | 8.997541 | 7.836677 | 5.233003 |
| Arrow export | 0.287847 | 0.298208 | 0.289768 | 0.308006 |
| Execution through Arrow | 5.973724 | 9.295749 | 8.126445 | 5.541010 |
| **SQL through Arrow** | 6.019403 | 9.347274 | 8.171837 | 5.587180 |
| **With session setup** | 6.198003 | 9.543589 | 8.349334 | 5.769853 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079341 | 0.508469 | 0.326863 | 0.236064 |
| Filters | 10 | 0.143302 | 0.313920 | 0.175866 | 0.095290 |
| Grouping | 25 | 0.781842 | 1.256829 | 1.188081 | 0.796217 |
| Distinct | 5 | 0.058923 | 0.094316 | 0.063345 | 0.040070 |
| Top-K | 9 | 0.340993 | 0.608302 | 0.975619 | 0.471081 |
| Joins | 24 | 1.313134 | 2.497108 | 1.548917 | 1.210651 |
| Sets | 2 | 0.051353 | 0.060094 | 0.049676 | 0.031300 |
| Windows | 1 | 0.012310 | 0.044736 | 0.014062 | 0.014899 |
| Wide scans | 4 | 0.528296 | 0.000771 | 0.731398 | 0.360510 |
| TPC-H | 22 | 2.286727 | 3.394360 | 2.682959 | 1.902478 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.242446 | 0.703971 | 0.487341 | 0.412660 |
| Filters | 10 | 0.151188 | 0.331653 | 0.183348 | 0.102354 |
| Grouping | 25 | 0.855545 | 1.350646 | 1.258691 | 0.870246 |
| Distinct | 5 | 0.062728 | 0.102121 | 0.066728 | 0.043294 |
| Top-K | 9 | 0.349343 | 0.634523 | 0.982831 | 0.477969 |
| Joins | 24 | 1.333841 | 2.535156 | 1.567677 | 1.229068 |
| Sets | 2 | 0.052960 | 0.063323 | 0.051257 | 0.033267 |
| Windows | 1 | 0.013083 | 0.046334 | 0.014804 | 0.015625 |
| Wide scans | 4 | 0.586024 | 0.069488 | 0.789949 | 0.418865 |
| TPC-H | 22 | 2.372244 | 3.510058 | 2.769211 | 1.983832 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015066 | 0.016087 | 0.014805 | 0.015376 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.162588 | 0.179253 | 0.161773 | 0.166337 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000946 | 0.000975 | 0.000919 | 0.000960 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.178600 | 0.196316 | 0.177496 | 0.182673 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040698 | 0.046364 | 0.040238 | 0.041250 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.189049 | 8.215284 | 7.264408 | 4.770733 | — | — | — |
| Other work inside `collect()` | 0.086411 | 0.212969 | 0.076854 | 0.071514 | — | — | — |
| Public `collect()` | 5.275460 | 8.428252 | 7.341262 | 4.842247 | 2.318495 | — | — |
| Arrow export | 0.236970 | 0.246944 | 0.236845 | 0.257423 | 0.214507 | — | — |
| Execution through Arrow | 5.512431 | 8.675196 | 7.578107 | 5.099670 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.553129 | 8.721560 | 7.618345 | 5.140920 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.731729 | 8.917876 | 7.795842 | 5.323593 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015066 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.162588 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000946 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.178600 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040698 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.189049 | — | — | — |
| Other work inside `collect()` | 0.086411 | — | — | — |
| Public `collect()` | 5.275460 | 2.318495 | — | — |
| Arrow export | 0.236970 | 0.214507 | — | — |
| Execution through Arrow | 5.512431 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.553129 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.731729 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.418351 | 0.332927 | 1.085424 | 33.3% |
| Direct joins, outer joins and fanout | 22 | 1.030865 | 0.429731 | 0.601134 | 18.4% |
| Wide scans | 4 | 0.586024 | 0.204993 | 0.381031 | 11.7% |
| Repeated inputs and subqueries | 9 | 0.551332 | 0.192092 | 0.359240 | 11.0% |
| Grouping and DISTINCT | 30 | 0.943069 | 0.638792 | 0.304277 | 9.3% |
| Lookups and filters | 19 | 0.393634 | 0.158682 | 0.234952 | 7.2% |
| Decimal and conditional reductions | 2 | 0.214469 | 0.032820 | 0.181650 | 5.6% |
| Top-K | 9 | 0.349343 | 0.263112 | 0.086231 | 2.6% |
| Sets | 2 | 0.052960 | 0.036130 | 0.016829 | 0.5% |
| Windows | 1 | 0.013083 | 0.004359 | 0.008724 | 0.3% |
| **All common answers** | 109 | 5.553129 | 2.293637 | 3.259492 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.89% | 0.004279 | 1.914078 | 0.020802 | 0.002113 | 1.941272 |
| Joins | 24 | 25.31% | 0.003674 | 1.313134 | 0.015301 | 0.001732 | 1.333841 |
| Grouping | 24 | 14.40% | 0.008202 | 0.747318 | 0.015615 | 0.049109 | 0.820245 |
| Wide scans | 4 | 10.18% | 0.005449 | 0.528296 | 0.005774 | 0.046505 | 0.586024 |
| Top-K | 9 | 6.57% | 0.001202 | 0.340993 | 0.006351 | 0.000797 | 0.349343 |
| Filters | 10 | 2.76% | 0.001575 | 0.143302 | 0.005682 | 0.000628 | 0.151188 |
| Lookups | 9 | 1.53% | 0.015140 | 0.079341 | 0.012402 | 0.135563 | 0.242446 |
| Distinct | 5 | 1.14% | 0.000711 | 0.058923 | 0.002759 | 0.000335 | 0.062728 |
| Sets | 2 | 0.99% | 0.000311 | 0.051353 | 0.001166 | 0.000129 | 0.052960 |
| Windows | 1 | 0.24% | 0.000155 | 0.012310 | 0.000559 | 0.000059 | 0.013083 |
| **All common answers** | 109 | 100.00% | 0.040698 | 5.189049 | 0.086411 | 0.236970 | 5.553129 |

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
| Standard (80) | 3.248589 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.941272 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.363268 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.941272 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.333841 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.820245 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.586024 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.349343 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.242446 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.151188 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062728 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052960 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013083 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.941272 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.062225 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.922512 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.768263 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.363268 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.269310 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.226279 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.668800 | 6.019403 | 0.350602 |
| Including session setup | 5.839272 | 6.198003 | 0.358731 |

**Drop** on the SQL-through-Arrow total.
