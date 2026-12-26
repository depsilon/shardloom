## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014868 | 0.014363 | 0.014609 | 0.014923 |
| Context creation | 0.157888 | 0.156474 | 0.156114 | 0.159100 |
| Registration | 0.000938 | 0.000899 | 0.000894 | 0.000912 |
| Session setup | 0.173694 | 0.171736 | 0.171616 | 0.174935 |
| SQL declaration | 0.042260 | 0.044426 | 0.042159 | 0.042812 |
| Engine execution | 8.271468 | 13.561015 | 12.625089 | 7.732308 |
| Other work inside `collect()` | 0.077753 | 0.191469 | 0.067279 | 0.062152 |
| Public `collect()` | 8.349221 | 13.752485 | 12.692368 | 7.794460 |
| Arrow export | 0.272716 | 0.268176 | 0.271887 | 0.274579 |
| Execution through Arrow | 8.621937 | 14.020661 | 12.964255 | 8.069039 |
| **SQL through Arrow** | 8.664197 | 14.065086 | 13.006414 | 8.111852 |
| **With session setup** | 8.837892 | 14.236822 | 13.178031 | 8.286787 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098550 | 0.553923 | 0.651764 | 0.266378 |
| Filters | 10 | 0.133295 | 0.248971 | 0.186923 | 0.086475 |
| Grouping | 25 | 1.168628 | 1.968097 | 1.645517 | 1.144123 |
| Distinct | 5 | 0.169975 | 0.183988 | 0.210024 | 0.155472 |
| Top-K | 9 | 0.559687 | 1.375533 | 1.792768 | 0.799680 |
| Joins | 24 | 1.336310 | 3.325551 | 1.841017 | 1.266544 |
| Sets | 2 | 0.148010 | 0.155309 | 0.136928 | 0.090496 |
| Windows | 1 | 0.041142 | 0.094419 | 0.041123 | 0.044491 |
| Wide scans | 4 | 0.603431 | 0.001058 | 0.778859 | 0.434544 |
| TPC-H | 22 | 4.012440 | 5.654166 | 5.340165 | 3.444104 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251751 | 0.719005 | 0.799661 | 0.418648 |
| Filters | 10 | 0.140797 | 0.263587 | 0.193537 | 0.092951 |
| Grouping | 25 | 1.235682 | 2.050598 | 1.709223 | 1.208831 |
| Distinct | 5 | 0.173470 | 0.191306 | 0.213077 | 0.158491 |
| Top-K | 9 | 0.567563 | 1.398772 | 1.799402 | 0.805570 |
| Joins | 24 | 1.355252 | 3.361144 | 1.857780 | 1.283126 |
| Sets | 2 | 0.149520 | 0.158098 | 0.138252 | 0.091748 |
| Windows | 1 | 0.041894 | 0.095792 | 0.041747 | 0.045145 |
| Wide scans | 4 | 0.656995 | 0.064746 | 0.832464 | 0.487488 |
| TPC-H | 22 | 4.091272 | 5.762040 | 5.421273 | 3.519853 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014868 | 0.014363 | 0.014609 | 0.014923 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157888 | 0.156474 | 0.156114 | 0.159100 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000938 | 0.000899 | 0.000894 | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173694 | 0.171736 | 0.171616 | 0.174935 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037451 | 0.039745 | 0.037429 | 0.037630 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.864770 | 13.035437 | 12.132306 | 7.324464 | — | — | — |
| Other work inside `collect()` | 0.075668 | 0.187292 | 0.065375 | 0.060258 | — | — | — |
| Public `collect()` | 7.940438 | 13.222728 | 12.197681 | 7.384722 | 2.318495 | — | — |
| Arrow export | 0.224800 | 0.220231 | 0.220713 | 0.227011 | 0.214507 | — | — |
| Execution through Arrow | 8.165238 | 13.442959 | 12.418394 | 7.611733 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.202689 | 13.482704 | 12.455823 | 7.649363 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.376383 | 13.654440 | 12.627439 | 7.824299 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014868 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157888 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000938 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173694 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037451 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.864770 | — | — | — |
| Other work inside `collect()` | 0.075668 | — | — | — |
| Public `collect()` | 7.940438 | 2.318495 | — | — |
| Arrow export | 0.224800 | 0.214507 | — | — |
| Execution through Arrow | 8.165238 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 8.202689 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.376383 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.234692 | 0.332927 | 1.901766 | 32.2% |
| Repeated inputs and subqueries | 9 | 1.342664 | 0.192092 | 1.150572 | 19.5% |
| Grouping and DISTINCT | 30 | 1.459220 | 0.638792 | 0.820428 | 13.9% |
| Direct joins, outer joins and fanout | 22 | 1.060162 | 0.429731 | 0.630431 | 10.7% |
| Wide scans | 4 | 0.656995 | 0.204993 | 0.452002 | 7.6% |
| Top-K | 9 | 0.567563 | 0.263112 | 0.304452 | 5.2% |
| Decimal and conditional reductions | 2 | 0.297430 | 0.032820 | 0.264610 | 4.5% |
| Lookups and filters | 19 | 0.392548 | 0.158682 | 0.233865 | 4.0% |
| Sets | 2 | 0.149520 | 0.036130 | 0.113390 | 1.9% |
| Windows | 1 | 0.041894 | 0.004359 | 0.037535 | 0.6% |
| **All common answers** | 109 | 8.202689 | 2.293637 | 5.909052 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 46.27% | 0.003944 | 3.638807 | 0.019048 | 0.001752 | 3.663551 |
| Joins | 24 | 16.99% | 0.003282 | 1.336310 | 0.014179 | 0.001480 | 1.355252 |
| Grouping | 24 | 14.44% | 0.007529 | 1.135563 | 0.013543 | 0.045260 | 1.201895 |
| Wide scans | 4 | 7.67% | 0.005006 | 0.603431 | 0.004457 | 0.044101 | 0.656995 |
| Top-K | 9 | 7.12% | 0.001107 | 0.559687 | 0.006039 | 0.000729 | 0.567563 |
| Distinct | 5 | 2.16% | 0.000618 | 0.169975 | 0.002579 | 0.000299 | 0.173470 |
| Sets | 2 | 1.88% | 0.000290 | 0.148010 | 0.001095 | 0.000126 | 0.149520 |
| Filters | 10 | 1.69% | 0.001484 | 0.133295 | 0.005392 | 0.000626 | 0.140797 |
| Lookups | 9 | 1.25% | 0.014048 | 0.098550 | 0.008782 | 0.130371 | 0.251751 |
| Windows | 1 | 0.52% | 0.000143 | 0.041142 | 0.000554 | 0.000055 | 0.041894 |
| **All common answers** | 109 | 100.00% | 0.037451 | 7.864770 | 0.075668 | 0.224800 | 8.202689 |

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
| Standard (80) | 4.050691 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 3.663551 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.488448 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 3.663551 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.355252 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.201895 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.656995 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.567563 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.251751 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.173470 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149520 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.140797 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041894 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 3.663551 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.309393 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.098296 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.965208 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488448 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.354355 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.323439 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 8.687353 | 8.664197 | -0.023156 |
| Including session setup | 8.860232 | 8.837892 | -0.022341 |

**Retain** on the SQL-through-Arrow total.
