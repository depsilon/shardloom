## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014676 | 0.014854 | 0.014704 | 0.014777 |
| Context creation | 0.157536 | 0.158458 | 0.156628 | 0.157172 |
| Registration | 0.000900 | 0.000907 | 0.000890 | 0.000892 |
| Session setup | 0.173112 | 0.174219 | 0.172222 | 0.172841 |
| SQL declaration | 0.043475 | 0.045502 | 0.043361 | 0.043112 |
| Engine execution | 6.151495 | 8.805765 | 8.386431 | 5.816999 |
| Other work inside `collect()` | 0.084740 | 0.205975 | 0.074601 | 0.068993 |
| Public `collect()` | 6.236235 | 9.011740 | 8.461032 | 5.885992 |
| Arrow export | 0.288227 | 0.277189 | 0.279026 | 0.285594 |
| Execution through Arrow | 6.524462 | 9.288929 | 8.740058 | 6.171586 |
| **SQL through Arrow** | 6.567937 | 9.334430 | 8.783419 | 6.214697 |
| **With session setup** | 6.741049 | 9.508650 | 8.955641 | 6.387538 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077668 | 0.475482 | 0.320163 | 0.218565 |
| Filters | 10 | 0.140372 | 0.276135 | 0.171149 | 0.093416 |
| Grouping | 25 | 0.757115 | 1.206407 | 1.158664 | 0.783766 |
| Distinct | 5 | 0.056597 | 0.090388 | 0.061384 | 0.039207 |
| Top-K | 9 | 0.329376 | 0.585395 | 0.956356 | 0.456712 |
| Joins | 24 | 1.272671 | 2.361441 | 1.504657 | 1.176525 |
| Sets | 2 | 0.050466 | 0.057334 | 0.048391 | 0.029699 |
| Windows | 1 | 0.012500 | 0.043545 | 0.013537 | 0.015190 |
| Wide scans | 4 | 0.507303 | 0.000727 | 0.688222 | 0.347334 |
| TPC-H | 22 | 2.947426 | 3.708912 | 3.463907 | 2.656584 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.239631 | 0.649472 | 0.476386 | 0.378436 |
| Filters | 10 | 0.147914 | 0.291256 | 0.177910 | 0.099882 |
| Grouping | 25 | 0.830327 | 1.294940 | 1.229329 | 0.851100 |
| Distinct | 5 | 0.060067 | 0.097571 | 0.064487 | 0.042169 |
| Top-K | 9 | 0.337335 | 0.610256 | 0.963179 | 0.462778 |
| Joins | 24 | 1.291892 | 2.397414 | 1.522109 | 1.193093 |
| Sets | 2 | 0.051995 | 0.060286 | 0.049775 | 0.031602 |
| Windows | 1 | 0.013252 | 0.044984 | 0.014179 | 0.015843 |
| Wide scans | 4 | 0.566465 | 0.067745 | 0.743169 | 0.404908 |
| TPC-H | 22 | 3.029057 | 3.820506 | 3.542896 | 2.734887 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014676 | 0.014854 | 0.014704 | 0.014777 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157536 | 0.158458 | 0.156628 | 0.157172 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000900 | 0.000907 | 0.000890 | 0.000892 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173112 | 0.174219 | 0.172222 | 0.172841 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038437 | 0.040567 | 0.038627 | 0.038289 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.769361 | 8.261970 | 7.916347 | 5.447218 | — | — | — |
| Other work inside `collect()` | 0.081680 | 0.200526 | 0.071701 | 0.066169 | — | — | — |
| Public `collect()` | 5.851041 | 8.462496 | 7.988048 | 5.513387 | 2.318495 | — | — |
| Arrow export | 0.239426 | 0.227076 | 0.231034 | 0.236445 | 0.214507 | — | — |
| Execution through Arrow | 6.090467 | 8.689572 | 8.219081 | 5.749833 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.128903 | 8.730139 | 8.257709 | 5.788121 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.302016 | 8.904359 | 8.429931 | 5.960962 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014676 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157536 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173112 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038437 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.769361 | — | — | — |
| Other work inside `collect()` | 0.081680 | — | — | — |
| Public `collect()` | 5.851041 | 2.318495 | — | — |
| Arrow export | 0.239426 | 0.214507 | — | — |
| Execution through Arrow | 6.090467 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.128903 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.302016 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.112886 | 0.332927 | 1.779959 | 46.4% |
| Direct joins, outer joins and fanout | 22 | 0.992810 | 0.429731 | 0.563079 | 14.7% |
| Wide scans | 4 | 0.566465 | 0.204993 | 0.361472 | 9.4% |
| Repeated inputs and subqueries | 9 | 0.537831 | 0.192092 | 0.345739 | 9.0% |
| Grouping and DISTINCT | 30 | 0.919437 | 0.638792 | 0.280645 | 7.3% |
| Lookups and filters | 19 | 0.387546 | 0.158682 | 0.228864 | 6.0% |
| Decimal and conditional reductions | 2 | 0.209347 | 0.032820 | 0.176528 | 4.6% |
| Top-K | 9 | 0.337335 | 0.263112 | 0.074223 | 1.9% |
| Sets | 2 | 0.051995 | 0.036130 | 0.015865 | 0.4% |
| Windows | 1 | 0.013252 | 0.004359 | 0.008893 | 0.2% |
| **All common answers** | 109 | 6.128903 | 2.293637 | 3.835266 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 45.04% | 0.004047 | 2.598332 | 0.019514 | 0.001892 | 2.623784 |
| Joins | 24 | 22.06% | 0.003372 | 1.272671 | 0.014360 | 0.001489 | 1.291892 |
| Grouping | 24 | 12.55% | 0.007756 | 0.724074 | 0.014684 | 0.050053 | 0.796567 |
| Wide scans | 4 | 8.79% | 0.005038 | 0.507303 | 0.005524 | 0.048600 | 0.566465 |
| Top-K | 9 | 5.71% | 0.001101 | 0.329376 | 0.006123 | 0.000736 | 0.337335 |
| Filters | 10 | 2.43% | 0.001449 | 0.140372 | 0.005469 | 0.000624 | 0.147914 |
| Lookups | 9 | 1.35% | 0.014621 | 0.077668 | 0.011772 | 0.135569 | 0.239631 |
| Distinct | 5 | 0.98% | 0.000628 | 0.056597 | 0.002559 | 0.000282 | 0.060067 |
| Sets | 2 | 0.87% | 0.000284 | 0.050466 | 0.001129 | 0.000117 | 0.051995 |
| Windows | 1 | 0.22% | 0.000142 | 0.012500 | 0.000546 | 0.000064 | 0.013252 |
| **All common answers** | 109 | 100.00% | 0.038437 | 5.769361 | 0.081680 | 0.239426 | 6.128903 |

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
| Standard (80) | 3.156933 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.623784 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.348187 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.623784 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.291892 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.796567 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.566465 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.337335 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.239631 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.147914 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060067 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051995 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013252 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.623784 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.035603 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.898567 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.743319 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.348187 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262224 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217220 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.668800 | 6.567937 | 0.899137 |
| Including session setup | 5.839272 | 6.741049 | 0.901777 |

**Drop** on the SQL-through-Arrow total.
