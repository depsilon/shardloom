## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014837 | 0.014641 | 0.014714 | 0.014685 |
| Context creation | 0.160876 | 0.155856 | 0.156844 | 0.159047 |
| Registration | 0.000910 | 0.000892 | 0.000889 | 0.000906 |
| Session setup | 0.176623 | 0.171388 | 0.172447 | 0.174637 |
| SQL declaration | 0.043787 | 0.044868 | 0.043309 | 0.043166 |
| Engine execution | 4.574243 | 7.919735 | 6.440057 | 3.958365 |
| Other work inside `collect()` | 0.084784 | 0.206986 | 0.074253 | 0.068534 |
| Public `collect()` | 4.659027 | 8.126721 | 6.514310 | 4.026899 |
| Arrow export | 0.278444 | 0.275692 | 0.274443 | 0.283023 |
| Execution through Arrow | 4.937471 | 8.402413 | 6.788753 | 4.309922 |
| **SQL through Arrow** | 4.981257 | 8.447281 | 6.832061 | 4.353088 |
| **With session setup** | 5.157880 | 8.618669 | 7.004509 | 4.527725 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077589 | 0.502384 | 0.320352 | 0.210842 |
| Filters | 10 | 0.133500 | 0.266438 | 0.159634 | 0.082339 |
| Grouping | 25 | 0.725027 | 1.160733 | 1.031245 | 0.675375 |
| Distinct | 5 | 0.057971 | 0.088361 | 0.061877 | 0.038321 |
| Top-K | 9 | 0.315841 | 0.587599 | 0.808519 | 0.305884 |
| Joins | 24 | 0.924440 | 2.099162 | 1.119814 | 0.817614 |
| Sets | 2 | 0.050088 | 0.057900 | 0.049127 | 0.029304 |
| Windows | 1 | 0.012041 | 0.043671 | 0.013678 | 0.014253 |
| Wide scans | 4 | 0.298665 | 0.000739 | 0.454525 | 0.133785 |
| TPC-H | 22 | 1.979081 | 3.112748 | 2.421286 | 1.650649 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234177 | 0.676360 | 0.476323 | 0.374063 |
| Filters | 10 | 0.141188 | 0.281430 | 0.166252 | 0.088742 |
| Grouping | 25 | 0.798471 | 1.249260 | 1.099275 | 0.743629 |
| Distinct | 5 | 0.061444 | 0.095669 | 0.064888 | 0.041209 |
| Top-K | 9 | 0.323908 | 0.612826 | 0.815330 | 0.311893 |
| Joins | 24 | 0.943784 | 2.135289 | 1.137000 | 0.833981 |
| Sets | 2 | 0.051622 | 0.061041 | 0.050469 | 0.031194 |
| Windows | 1 | 0.012760 | 0.045154 | 0.014325 | 0.014900 |
| Wide scans | 4 | 0.354569 | 0.067224 | 0.506282 | 0.185375 |
| TPC-H | 22 | 2.059335 | 3.223028 | 2.501918 | 1.728101 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014837 | 0.014641 | 0.014714 | 0.014685 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160876 | 0.155856 | 0.156844 | 0.159047 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000910 | 0.000892 | 0.000889 | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.176623 | 0.171388 | 0.172447 | 0.174637 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038849 | 0.040091 | 0.038228 | 0.038201 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.261507 | 7.468056 | 6.059567 | 3.666856 | — | — | — |
| Other work inside `collect()` | 0.081641 | 0.201532 | 0.071358 | 0.065636 | — | — | — |
| Public `collect()` | 4.343149 | 7.669588 | 6.130925 | 3.732492 | 2.318495 | — | — |
| Arrow export | 0.230588 | 0.227475 | 0.225265 | 0.234830 | 0.214507 | — | — |
| Execution through Arrow | 4.573737 | 7.897063 | 6.356190 | 3.967323 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.612586 | 7.937153 | 6.394418 | 4.005523 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.789209 | 8.108542 | 6.566865 | 4.180160 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014837 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.160876 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.176623 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038849 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.261507 | — | — | — |
| Other work inside `collect()` | 0.081641 | — | — | — |
| Public `collect()` | 4.343149 | 2.318495 | — | — |
| Arrow export | 0.230588 | 0.214507 | — | — |
| Execution through Arrow | 4.573737 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.612586 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.789209 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.191893 | 0.332927 | 0.858967 | 37.0% |
| Repeated inputs and subqueries | 9 | 0.521850 | 0.192092 | 0.329758 | 14.2% |
| Direct joins, outer joins and fanout | 22 | 0.746830 | 0.429731 | 0.317099 | 13.7% |
| Grouping and DISTINCT | 30 | 0.873710 | 0.638792 | 0.234919 | 10.1% |
| Lookups and filters | 19 | 0.375365 | 0.158682 | 0.216682 | 9.3% |
| Wide scans | 4 | 0.354569 | 0.204993 | 0.149576 | 6.5% |
| Decimal and conditional reductions | 2 | 0.160079 | 0.032820 | 0.127260 | 5.5% |
| Top-K | 9 | 0.323908 | 0.263112 | 0.060797 | 2.6% |
| Sets | 2 | 0.051622 | 0.036130 | 0.015491 | 0.7% |
| Windows | 1 | 0.012760 | 0.004359 | 0.008401 | 0.4% |
| **All common answers** | 109 | 4.612586 | 2.293637 | 2.318949 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.88% | 0.004007 | 1.699522 | 0.019159 | 0.001864 | 1.724552 |
| Joins | 24 | 21.69% | 0.003364 | 0.924440 | 0.014426 | 0.001554 | 0.943784 |
| Grouping | 24 | 16.23% | 0.007816 | 0.691850 | 0.014744 | 0.050173 | 0.764583 |
| Top-K | 9 | 7.41% | 0.001122 | 0.315841 | 0.006206 | 0.000739 | 0.323908 |
| Wide scans | 4 | 7.01% | 0.005309 | 0.298665 | 0.005640 | 0.044955 | 0.354569 |
| Filters | 10 | 3.13% | 0.001519 | 0.133500 | 0.005532 | 0.000636 | 0.141188 |
| Lookups | 9 | 1.82% | 0.014675 | 0.077589 | 0.011729 | 0.130184 | 0.234177 |
| Distinct | 5 | 1.36% | 0.000621 | 0.057971 | 0.002545 | 0.000307 | 0.061444 |
| Sets | 2 | 1.18% | 0.000278 | 0.050088 | 0.001135 | 0.000120 | 0.051622 |
| Windows | 1 | 0.28% | 0.000138 | 0.012041 | 0.000526 | 0.000055 | 0.012760 |
| **All common answers** | 109 | 100.00% | 0.038849 | 4.261507 | 0.081641 | 0.230588 | 4.612586 |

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
| Standard (80) | 2.564442 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.724552 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.323592 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.724552 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.943784 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.764583 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.354569 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.323908 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234177 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.141188 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061444 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051622 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012760 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.724552 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.851771 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.717132 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.522415 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.323592 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.259510 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213615 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.902397 | 4.981257 | 0.078860 |
| Including session setup | 5.072651 | 5.157880 | 0.085229 |

**Drop** on the SQL-through-Arrow total.
