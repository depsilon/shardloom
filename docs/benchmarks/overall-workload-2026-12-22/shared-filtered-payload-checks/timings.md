## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014721 | 0.014671 | 0.014675 | 0.014755 |
| Context creation | 0.157873 | 0.156653 | 0.156370 | 0.158299 |
| Registration | 0.000901 | 0.000897 | 0.000893 | 0.000899 |
| Session setup | 0.173495 | 0.172220 | 0.171938 | 0.173953 |
| SQL declaration | 0.043240 | 0.045213 | 0.042760 | 0.042666 |
| Engine execution | 4.739865 | 8.155713 | 6.614432 | 4.125995 |
| Other work inside `collect()` | 0.084242 | 0.205833 | 0.074205 | 0.069371 |
| Public `collect()` | 4.824107 | 8.361545 | 6.688637 | 4.195366 |
| Arrow export | 0.279207 | 0.274351 | 0.273506 | 0.282078 |
| Execution through Arrow | 5.103314 | 8.635896 | 6.962143 | 4.477443 |
| **SQL through Arrow** | 5.146554 | 8.681109 | 7.004904 | 4.520109 |
| **With session setup** | 5.320049 | 8.853330 | 7.176842 | 4.694063 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076882 | 0.477910 | 0.316486 | 0.198750 |
| Filters | 10 | 0.130514 | 0.271110 | 0.159087 | 0.081960 |
| Grouping | 25 | 0.730634 | 1.168134 | 1.043869 | 0.688895 |
| Distinct | 5 | 0.058664 | 0.087832 | 0.061444 | 0.039613 |
| Top-K | 9 | 0.318014 | 0.586469 | 0.812113 | 0.306389 |
| Joins | 24 | 0.924744 | 2.109814 | 1.119943 | 0.819132 |
| Sets | 2 | 0.050743 | 0.057426 | 0.048431 | 0.028987 |
| Windows | 1 | 0.011887 | 0.043289 | 0.013644 | 0.014575 |
| Wide scans | 4 | 0.300788 | 0.000718 | 0.454404 | 0.136461 |
| TPC-H | 22 | 2.136995 | 3.353011 | 2.585010 | 1.811233 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235504 | 0.651012 | 0.471328 | 0.361216 |
| Filters | 10 | 0.138065 | 0.286138 | 0.165816 | 0.088529 |
| Grouping | 25 | 0.803464 | 1.256349 | 1.111583 | 0.756650 |
| Distinct | 5 | 0.062160 | 0.095024 | 0.064513 | 0.042542 |
| Top-K | 9 | 0.326058 | 0.611298 | 0.818856 | 0.312363 |
| Joins | 24 | 0.943942 | 2.145788 | 1.137053 | 0.835603 |
| Sets | 2 | 0.052276 | 0.060394 | 0.049784 | 0.030909 |
| Windows | 1 | 0.012605 | 0.044739 | 0.014314 | 0.015223 |
| Wide scans | 4 | 0.354449 | 0.066866 | 0.506343 | 0.187906 |
| TPC-H | 22 | 2.218030 | 3.463501 | 2.665312 | 1.889169 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014721 | 0.014671 | 0.014675 | 0.014755 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157873 | 0.156653 | 0.156370 | 0.158299 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000901 | 0.000897 | 0.000893 | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173495 | 0.172220 | 0.171938 | 0.173953 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038321 | 0.040201 | 0.037874 | 0.037778 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.352334 | 7.631552 | 6.156224 | 3.760586 | — | — | — |
| Other work inside `collect()` | 0.081075 | 0.200454 | 0.071308 | 0.066540 | — | — | — |
| Public `collect()` | 4.433409 | 7.832006 | 6.227532 | 3.827126 | 2.318495 | — | — |
| Arrow export | 0.230481 | 0.226118 | 0.224182 | 0.233419 | 0.214507 | — | — |
| Execution through Arrow | 4.663890 | 8.058124 | 6.451714 | 4.060545 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.702211 | 8.098325 | 6.489588 | 4.098323 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.875705 | 8.270545 | 6.661526 | 4.272277 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014721 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157873 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000901 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173495 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038321 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.352334 | — | — | — |
| Other work inside `collect()` | 0.081075 | — | — | — |
| Public `collect()` | 4.433409 | 2.318495 | — | — |
| Arrow export | 0.230481 | 0.214507 | — | — |
| Execution through Arrow | 4.663890 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.702211 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.875705 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.209899 | 0.332927 | 0.876972 | 36.4% |
| Repeated inputs and subqueries | 9 | 0.528106 | 0.192092 | 0.336013 | 14.0% |
| Direct joins, outer joins and fanout | 22 | 0.750579 | 0.429731 | 0.320848 | 13.3% |
| Grouping and DISTINCT | 30 | 0.888511 | 0.638792 | 0.249719 | 10.4% |
| Lookups and filters | 19 | 0.373569 | 0.158682 | 0.214887 | 8.9% |
| Decimal and conditional reductions | 2 | 0.206159 | 0.032820 | 0.173339 | 7.2% |
| Wide scans | 4 | 0.354449 | 0.204993 | 0.149456 | 6.2% |
| Top-K | 9 | 0.326058 | 0.263112 | 0.062947 | 2.6% |
| Sets | 2 | 0.052276 | 0.036130 | 0.016146 | 0.7% |
| Windows | 1 | 0.012605 | 0.004359 | 0.008246 | 0.3% |
| **All common answers** | 109 | 4.702211 | 2.293637 | 2.408574 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.97% | 0.003949 | 1.783300 | 0.019145 | 0.001866 | 1.808260 |
| Joins | 24 | 21.25% | 0.003335 | 0.924744 | 0.014342 | 0.001521 | 0.943942 |
| Grouping | 24 | 16.01% | 0.007637 | 0.696799 | 0.014633 | 0.049822 | 0.768891 |
| Top-K | 9 | 7.31% | 0.001120 | 0.318014 | 0.006170 | 0.000754 | 0.326058 |
| Wide scans | 4 | 6.91% | 0.005213 | 0.300788 | 0.005480 | 0.042968 | 0.354449 |
| Filters | 10 | 3.00% | 0.001471 | 0.130514 | 0.005464 | 0.000615 | 0.138065 |
| Lookups | 9 | 1.77% | 0.014552 | 0.076882 | 0.011615 | 0.132455 | 0.235504 |
| Distinct | 5 | 1.35% | 0.000617 | 0.058664 | 0.002569 | 0.000310 | 0.062160 |
| Sets | 2 | 1.17% | 0.000288 | 0.050743 | 0.001130 | 0.000116 | 0.052276 |
| Windows | 1 | 0.27% | 0.000140 | 0.011887 | 0.000525 | 0.000053 | 0.012605 |
| **All common answers** | 109 | 100.00% | 0.038321 | 4.352334 | 0.081075 | 0.230481 | 4.702211 |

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
| Standard (80) | 2.571075 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.808260 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.322876 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.808260 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.943942 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.768891 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.354449 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.326058 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235504 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138065 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062160 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052276 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012605 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.808260 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.853323 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.718323 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.520487 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.322876 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.260590 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.218352 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.148153 | 5.146554 | -0.001599 |
| Including session setup | 5.322482 | 5.320049 | -0.002433 |

**Retain** on the SQL-through-Arrow total.
