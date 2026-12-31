## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014748 | 0.014715 | 0.014660 | 0.014545 |
| Context creation | 0.156528 | 0.156158 | 0.156656 | 0.157497 |
| Registration | 0.000891 | 0.000887 | 0.000903 | 0.000897 |
| Session setup | 0.172167 | 0.171761 | 0.172219 | 0.172939 |
| SQL declaration | 0.043469 | 0.045209 | 0.043177 | 0.043081 |
| Engine execution | 3.972711 | 6.869328 | 5.375859 | 3.395698 |
| Other work inside `collect()` | 0.085673 | 0.208479 | 0.075407 | 0.069795 |
| Public `collect()` | 4.058384 | 7.077807 | 5.451266 | 3.465493 |
| Arrow export | 0.273479 | 0.273626 | 0.268114 | 0.288600 |
| Execution through Arrow | 4.331864 | 7.351433 | 5.719380 | 3.754093 |
| **SQL through Arrow** | 4.375333 | 7.396643 | 5.762556 | 3.797174 |
| **With session setup** | 4.547499 | 7.568404 | 5.934775 | 3.970113 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079051 | 0.481642 | 0.320921 | 0.194374 |
| Filters | 10 | 0.131077 | 0.262756 | 0.159427 | 0.081034 |
| Grouping | 25 | 0.730532 | 1.156770 | 1.023454 | 0.681632 |
| Distinct | 5 | 0.058861 | 0.086992 | 0.061275 | 0.038699 |
| Top-K | 9 | 0.316536 | 0.574343 | 0.806781 | 0.296888 |
| Joins | 24 | 0.792423 | 1.527858 | 0.948174 | 0.715539 |
| Sets | 2 | 0.049955 | 0.057515 | 0.048673 | 0.028395 |
| Windows | 1 | 0.011925 | 0.043895 | 0.013595 | 0.014115 |
| Wide scans | 4 | 0.299329 | 0.000707 | 0.000420 | 0.133526 |
| TPC-H | 22 | 1.503021 | 2.676851 | 1.993139 | 1.211497 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.236463 | 0.657735 | 0.473439 | 0.363019 |
| Filters | 10 | 0.138818 | 0.278009 | 0.166277 | 0.087768 |
| Grouping | 25 | 0.801476 | 1.245086 | 1.091240 | 0.751795 |
| Distinct | 5 | 0.062358 | 0.094292 | 0.064392 | 0.041652 |
| Top-K | 9 | 0.324649 | 0.599688 | 0.813619 | 0.302829 |
| Joins | 24 | 0.812041 | 1.564107 | 0.965451 | 0.732124 |
| Sets | 2 | 0.051544 | 0.060652 | 0.050053 | 0.030284 |
| Windows | 1 | 0.012678 | 0.045382 | 0.014287 | 0.014767 |
| Wide scans | 4 | 0.352713 | 0.067312 | 0.052705 | 0.184633 |
| TPC-H | 22 | 1.582593 | 2.784379 | 2.071092 | 1.288302 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014748 | 0.014715 | 0.014660 | 0.014545 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156528 | 0.156158 | 0.156656 | 0.157497 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000891 | 0.000887 | 0.000903 | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172167 | 0.171761 | 0.172219 | 0.172939 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038715 | 0.040349 | 0.038426 | 0.038203 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.765979 | 6.567438 | 5.101402 | 3.205150 | — | — | — |
| Other work inside `collect()` | 0.082552 | 0.203004 | 0.072505 | 0.066990 | — | — | — |
| Public `collect()` | 3.848531 | 6.770442 | 5.173906 | 3.272140 | 2.318495 | — | — |
| Arrow export | 0.226398 | 0.229049 | 0.221871 | 0.241100 | 0.214507 | — | — |
| Execution through Arrow | 4.074929 | 6.999491 | 5.395777 | 3.513240 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.113644 | 7.039840 | 5.434203 | 3.551443 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.285810 | 7.211601 | 5.606422 | 3.724382 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014748 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156528 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000891 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172167 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038715 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.765979 | — | — | — |
| Other work inside `collect()` | 0.082552 | — | — | — |
| Public `collect()` | 3.848531 | 2.318495 | — | — |
| Arrow export | 0.226398 | 0.214507 | — | — |
| Execution through Arrow | 4.074929 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.113644 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.285810 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.814314 | 0.332927 | 0.481387 | 26.4% |
| Direct joins, outer joins and fanout | 22 | 0.740843 | 0.429731 | 0.311112 | 17.1% |
| Repeated inputs and subqueries | 9 | 0.451798 | 0.192092 | 0.259705 | 14.3% |
| Grouping and DISTINCT | 30 | 0.876879 | 0.638792 | 0.238088 | 13.1% |
| Lookups and filters | 19 | 0.375280 | 0.158682 | 0.216598 | 11.9% |
| Wide scans | 4 | 0.352713 | 0.204993 | 0.147720 | 8.1% |
| Decimal and conditional reductions | 2 | 0.112946 | 0.032820 | 0.080126 | 4.4% |
| Top-K | 9 | 0.324649 | 0.263112 | 0.061538 | 3.4% |
| Sets | 2 | 0.051544 | 0.036130 | 0.015414 | 0.8% |
| Windows | 1 | 0.012678 | 0.004359 | 0.008319 | 0.5% |
| **All common answers** | 109 | 4.113644 | 2.293637 | 1.820006 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.33% | 0.003991 | 1.330417 | 0.019558 | 0.001809 | 1.355775 |
| Joins | 24 | 21.04% | 0.003378 | 0.792423 | 0.014665 | 0.001575 | 0.812041 |
| Grouping | 24 | 18.49% | 0.007907 | 0.696404 | 0.014831 | 0.047462 | 0.766605 |
| Top-K | 9 | 8.41% | 0.001123 | 0.316536 | 0.006238 | 0.000753 | 0.324649 |
| Wide scans | 4 | 7.95% | 0.005053 | 0.299329 | 0.005493 | 0.042838 | 0.352713 |
| Filters | 10 | 3.48% | 0.001507 | 0.131077 | 0.005592 | 0.000641 | 0.138818 |
| Lookups | 9 | 2.10% | 0.014701 | 0.079051 | 0.011866 | 0.130844 | 0.236463 |
| Distinct | 5 | 1.56% | 0.000620 | 0.058861 | 0.002584 | 0.000294 | 0.062358 |
| Sets | 2 | 1.33% | 0.000289 | 0.049955 | 0.001177 | 0.000123 | 0.051544 |
| Windows | 1 | 0.32% | 0.000147 | 0.011925 | 0.000547 | 0.000059 | 0.012678 |
| **All common answers** | 109 | 100.00% | 0.038715 | 3.765979 | 0.082552 | 0.226398 | 4.113644 |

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
| Standard (80) | 2.432124 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.355775 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.325745 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.355775 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.812041 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.766605 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.352713 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.324649 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.236463 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138818 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062358 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051544 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012678 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.355775 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.854956 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.580045 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.520301 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.325745 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262920 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213901 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.375333 | 0.033670 |
| Including session setup | 4.511398 | 4.547499 | 0.036101 |

**Drop** on the SQL-through-Arrow total.
