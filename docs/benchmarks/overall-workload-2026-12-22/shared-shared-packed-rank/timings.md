## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014564 | 0.014679 | 0.014493 | 0.014604 |
| Context creation | 0.157046 | 0.156503 | 0.156925 | 0.157016 |
| Registration | 0.000902 | 0.000887 | 0.000896 | 0.000899 |
| Session setup | 0.172512 | 0.172069 | 0.172315 | 0.172519 |
| SQL declaration | 0.042878 | 0.045024 | 0.042927 | 0.042615 |
| Engine execution | 4.062068 | 6.948437 | 5.510959 | 3.500695 |
| Other work inside `collect()` | 0.084418 | 0.204422 | 0.074382 | 0.068980 |
| Public `collect()` | 4.146486 | 7.152859 | 5.585340 | 3.569675 |
| Arrow export | 0.271995 | 0.271406 | 0.274611 | 0.279451 |
| Execution through Arrow | 4.418481 | 7.424264 | 5.859952 | 3.849126 |
| **SQL through Arrow** | 4.461359 | 7.469288 | 5.902878 | 3.891741 |
| **With session setup** | 4.633871 | 7.641357 | 6.075193 | 4.064259 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078209 | 0.478420 | 0.323150 | 0.202720 |
| Filters | 10 | 0.131045 | 0.267023 | 0.159716 | 0.083257 |
| Grouping | 25 | 0.725462 | 1.168170 | 1.035149 | 0.684786 |
| Distinct | 5 | 0.058799 | 0.088287 | 0.061979 | 0.039063 |
| Top-K | 9 | 0.315001 | 0.573984 | 0.808893 | 0.304143 |
| Joins | 24 | 0.825041 | 1.537818 | 1.026520 | 0.763308 |
| Sets | 2 | 0.050159 | 0.056568 | 0.048635 | 0.030137 |
| Windows | 1 | 0.011949 | 0.042989 | 0.013614 | 0.014375 |
| Wide scans | 4 | 0.299492 | 0.000703 | 0.000409 | 0.131744 |
| TPC-H | 22 | 1.566912 | 2.734476 | 2.032894 | 1.247162 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234070 | 0.651473 | 0.482103 | 0.361450 |
| Filters | 10 | 0.138692 | 0.281961 | 0.166418 | 0.089853 |
| Grouping | 25 | 0.795164 | 1.253793 | 1.101902 | 0.754304 |
| Distinct | 5 | 0.062313 | 0.095387 | 0.065025 | 0.041974 |
| Top-K | 9 | 0.323008 | 0.598927 | 0.815580 | 0.310068 |
| Joins | 24 | 0.844357 | 1.573660 | 1.043598 | 0.779724 |
| Sets | 2 | 0.051682 | 0.059586 | 0.050009 | 0.032013 |
| Windows | 1 | 0.012689 | 0.044470 | 0.014295 | 0.015036 |
| Wide scans | 4 | 0.353167 | 0.066350 | 0.052339 | 0.183431 |
| TPC-H | 22 | 1.646217 | 2.843681 | 2.111611 | 1.323888 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014564 | 0.014679 | 0.014493 | 0.014604 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157046 | 0.156503 | 0.156925 | 0.157016 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000902 | 0.000887 | 0.000896 | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172512 | 0.172069 | 0.172315 | 0.172519 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038089 | 0.040246 | 0.038139 | 0.037834 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.856159 | 6.648164 | 5.237461 | 3.306823 | — | — | — |
| Other work inside `collect()` | 0.081321 | 0.199123 | 0.071444 | 0.066166 | — | — | — |
| Public `collect()` | 3.937481 | 6.847287 | 5.308905 | 3.372989 | 2.318495 | — | — |
| Arrow export | 0.224834 | 0.223540 | 0.226894 | 0.231932 | 0.214507 | — | — |
| Execution through Arrow | 4.162315 | 7.070827 | 5.535798 | 3.604920 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.200404 | 7.111073 | 5.573938 | 3.642754 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.372916 | 7.283142 | 5.746253 | 3.815273 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014564 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157046 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172512 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038089 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.856159 | — | — | — |
| Other work inside `collect()` | 0.081321 | — | — | — |
| Public `collect()` | 3.937481 | 2.318495 | — | — |
| Arrow export | 0.224834 | 0.214507 | — | — |
| Execution through Arrow | 4.162315 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.200404 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.372916 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.860587 | 0.332927 | 0.527661 | 27.7% |
| Direct joins, outer joins and fanout | 22 | 0.736134 | 0.429731 | 0.306403 | 16.1% |
| Repeated inputs and subqueries | 9 | 0.459847 | 0.192092 | 0.267755 | 14.0% |
| Grouping and DISTINCT | 30 | 0.871540 | 0.638792 | 0.232748 | 12.2% |
| Lookups and filters | 19 | 0.372762 | 0.158682 | 0.214080 | 11.2% |
| Wide scans | 4 | 0.353167 | 0.204993 | 0.148174 | 7.8% |
| Decimal and conditional reductions | 2 | 0.158988 | 0.032820 | 0.126169 | 6.6% |
| Top-K | 9 | 0.323008 | 0.263112 | 0.059896 | 3.1% |
| Sets | 2 | 0.051682 | 0.036130 | 0.015552 | 0.8% |
| Windows | 1 | 0.012689 | 0.004359 | 0.008330 | 0.4% |
| **All common answers** | 109 | 4.200404 | 2.293637 | 1.906767 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.17% | 0.003944 | 1.394654 | 0.019264 | 0.001792 | 1.419654 |
| Joins | 24 | 21.40% | 0.003367 | 0.825041 | 0.014424 | 0.001525 | 0.844357 |
| Grouping | 24 | 17.94% | 0.007737 | 0.691811 | 0.014599 | 0.046625 | 0.760772 |
| Top-K | 9 | 8.17% | 0.001111 | 0.315001 | 0.006155 | 0.000741 | 0.323008 |
| Wide scans | 4 | 7.77% | 0.005049 | 0.299492 | 0.005441 | 0.043185 | 0.353167 |
| Filters | 10 | 3.40% | 0.001489 | 0.131045 | 0.005522 | 0.000636 | 0.138692 |
| Lookups | 9 | 2.03% | 0.014348 | 0.078209 | 0.011653 | 0.129860 | 0.234070 |
| Distinct | 5 | 1.52% | 0.000630 | 0.058799 | 0.002587 | 0.000298 | 0.062313 |
| Sets | 2 | 1.30% | 0.000269 | 0.050159 | 0.001137 | 0.000117 | 0.051682 |
| Windows | 1 | 0.31% | 0.000143 | 0.011949 | 0.000540 | 0.000057 | 0.012689 |
| **All common answers** | 109 | 100.00% | 0.038089 | 3.856159 | 0.081321 | 0.224834 | 4.200404 |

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
| Standard (80) | 2.451756 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.419654 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.328994 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.419654 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.844357 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.760772 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353167 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.323008 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234070 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138692 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062313 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051682 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012689 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.419654 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.849064 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.610901 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.519919 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.328994 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.259899 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.211973 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.483146 | 4.461359 | -0.021787 |
| Including session setup | 4.654343 | 4.633871 | -0.020472 |

**Retain** on the SQL-through-Arrow total.
