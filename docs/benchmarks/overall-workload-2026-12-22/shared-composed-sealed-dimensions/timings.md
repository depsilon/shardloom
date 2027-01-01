## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017419 | 0.017591 | 0.017492 | 0.017361 |
| Context creation | 0.183333 | 0.186027 | 0.184775 | 0.183624 |
| Registration | 0.000885 | 0.000909 | 0.000899 | 0.000902 |
| Session setup | 0.201637 | 0.204526 | 0.203167 | 0.201887 |
| SQL declaration | 0.047037 | 0.049103 | 0.046887 | 0.047223 |
| Engine execution | 4.156943 | 7.424378 | 5.522530 | 4.191436 |
| Other work inside `collect()` | 0.161191 | 0.261651 | 0.151645 | 0.149777 |
| Public `collect()` | 4.318134 | 7.686029 | 5.674175 | 4.341213 |
| Arrow export | 0.343555 | 0.364370 | 0.343327 | 0.345964 |
| Execution through Arrow | 4.661688 | 8.050400 | 6.017502 | 4.687177 |
| **SQL through Arrow** | 4.708725 | 8.099503 | 6.064389 | 4.734400 |
| **With session setup** | 4.910362 | 8.304029 | 6.267556 | 4.936286 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.088850 | 0.552746 | 0.341909 | 0.340521 |
| Filters | 10 | 0.138698 | 0.296499 | 0.160533 | 0.083177 |
| Grouping | 25 | 0.757179 | 1.235738 | 1.033801 | 0.733190 |
| Distinct | 5 | 0.058576 | 0.089215 | 0.060941 | 0.038228 |
| Top-K | 9 | 0.331062 | 0.608228 | 0.851996 | 0.320963 |
| Joins | 24 | 0.790022 | 1.558861 | 0.942790 | 0.761018 |
| Sets | 2 | 0.050485 | 0.057698 | 0.048338 | 0.028560 |
| Windows | 1 | 0.011911 | 0.043229 | 0.013575 | 0.014198 |
| Wide scans | 4 | 0.329895 | 0.000779 | 0.000420 | 0.293519 |
| TPC-H | 22 | 1.600264 | 2.981385 | 2.068226 | 1.578062 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.282058 | 0.764641 | 0.536650 | 0.534937 |
| Filters | 10 | 0.146499 | 0.311523 | 0.167471 | 0.089818 |
| Grouping | 25 | 0.841384 | 1.337350 | 1.113735 | 0.814370 |
| Distinct | 5 | 0.062109 | 0.096483 | 0.064079 | 0.041262 |
| Top-K | 9 | 0.339251 | 0.633612 | 0.859147 | 0.327063 |
| Joins | 24 | 0.845350 | 1.619928 | 0.999129 | 0.817351 |
| Sets | 2 | 0.052094 | 0.060710 | 0.049741 | 0.030413 |
| Windows | 1 | 0.012662 | 0.044734 | 0.014263 | 0.014883 |
| Wide scans | 4 | 0.396444 | 0.081092 | 0.065270 | 0.358123 |
| TPC-H | 22 | 1.730875 | 3.149430 | 2.194903 | 1.706179 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.017419 | 0.017591 | 0.017492 | 0.017361 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.183333 | 0.186027 | 0.184775 | 0.183624 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000885 | 0.000909 | 0.000899 | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.201637 | 0.204526 | 0.203167 | 0.201887 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041710 | 0.043467 | 0.041534 | 0.041795 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.942679 | 7.034722 | 5.236002 | 3.963313 | — | — | — |
| Other work inside `collect()` | 0.157669 | 0.255396 | 0.148373 | 0.146613 | — | — | — |
| Public `collect()` | 4.100348 | 7.290118 | 5.384375 | 4.109926 | 2.318495 | — | — |
| Arrow export | 0.284300 | 0.286035 | 0.284278 | 0.286933 | 0.214507 | — | — |
| Execution through Arrow | 4.384647 | 7.576154 | 5.668653 | 4.396859 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.426358 | 7.619621 | 5.710187 | 4.438654 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.627995 | 7.824147 | 5.913354 | 4.640541 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017419 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.183333 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000885 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.201637 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041710 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.942679 | — | — | — |
| Other work inside `collect()` | 0.157669 | — | — | — |
| Public `collect()` | 4.100348 | 2.318495 | — | — |
| Arrow export | 0.284300 | 0.214507 | — | — |
| Execution through Arrow | 4.384647 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.426358 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.627995 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.871099 | 0.332927 | 0.538173 | 25.2% |
| Direct joins, outer joins and fanout | 22 | 0.776179 | 0.429731 | 0.346448 | 16.2% |
| Repeated inputs and subqueries | 9 | 0.499488 | 0.192092 | 0.307396 | 14.4% |
| Grouping and DISTINCT | 30 | 0.918696 | 0.638792 | 0.279904 | 13.1% |
| Lookups and filters | 19 | 0.428557 | 0.158682 | 0.269875 | 12.7% |
| Wide scans | 4 | 0.396444 | 0.204993 | 0.191451 | 9.0% |
| Decimal and conditional reductions | 2 | 0.131889 | 0.032820 | 0.099069 | 4.6% |
| Top-K | 9 | 0.339251 | 0.263112 | 0.076139 | 3.6% |
| Sets | 2 | 0.052094 | 0.036130 | 0.015963 | 0.7% |
| Windows | 1 | 0.012662 | 0.004359 | 0.008303 | 0.4% |
| **All common answers** | 109 | 4.426358 | 2.293637 | 2.132721 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.02% | 0.004143 | 1.420108 | 0.057202 | 0.001901 | 1.483353 |
| Joins | 24 | 20.04% | 0.003428 | 0.790022 | 0.050317 | 0.001582 | 0.845350 |
| Grouping | 24 | 18.34% | 0.008461 | 0.723071 | 0.015202 | 0.059804 | 0.806539 |
| Top-K | 9 | 8.40% | 0.001147 | 0.331062 | 0.006279 | 0.000762 | 0.339251 |
| Wide scans | 4 | 8.37% | 0.005647 | 0.329895 | 0.005946 | 0.054956 | 0.396444 |
| Filters | 10 | 3.52% | 0.001568 | 0.138698 | 0.005593 | 0.000640 | 0.146499 |
| Lookups | 9 | 2.25% | 0.016236 | 0.088850 | 0.012803 | 0.164169 | 0.282058 |
| Distinct | 5 | 1.49% | 0.000646 | 0.058576 | 0.002584 | 0.000302 | 0.062109 |
| Sets | 2 | 1.28% | 0.000283 | 0.050485 | 0.001197 | 0.000128 | 0.052094 |
| Windows | 1 | 0.30% | 0.000150 | 0.011911 | 0.000546 | 0.000054 | 0.012662 |
| **All common answers** | 109 | 100.00% | 0.041710 | 3.942679 | 0.157669 | 0.284300 | 4.426358 |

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
| Standard (80) | 2.590444 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.483353 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.352561 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.483353 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.845350 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.806539 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.396444 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.339251 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.282058 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.146499 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062109 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052094 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012662 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.483353 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.926573 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.605968 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.572488 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.352561 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.268534 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.216881 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.708725 | 0.367062 |
| Including session setup | 4.511398 | 4.910362 | 0.398963 |

**Drop** on the SQL-through-Arrow total.
