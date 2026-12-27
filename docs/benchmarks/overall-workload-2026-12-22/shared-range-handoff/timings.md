## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014811 | 0.014575 | 0.014667 | 0.014519 |
| Context creation | 0.159312 | 0.157581 | 0.157006 | 0.157439 |
| Registration | 0.000903 | 0.000897 | 0.000896 | 0.000892 |
| Session setup | 0.175026 | 0.173053 | 0.172569 | 0.172851 |
| SQL declaration | 0.042772 | 0.044171 | 0.042188 | 0.042118 |
| Engine execution | 5.997128 | 10.925469 | 8.878562 | 5.870374 |
| Other work inside `collect()` | 0.078657 | 0.192739 | 0.068651 | 0.062686 |
| Public `collect()` | 6.075785 | 11.118207 | 8.947213 | 5.933060 |
| Arrow export | 0.282425 | 0.281563 | 0.279376 | 0.287937 |
| Execution through Arrow | 6.358210 | 11.399770 | 9.226589 | 6.220997 |
| **SQL through Arrow** | 6.400982 | 11.443941 | 9.268778 | 6.263114 |
| **With session setup** | 6.576008 | 11.616994 | 9.441347 | 6.435965 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079207 | 0.444582 | 0.321410 | 0.218865 |
| Filters | 10 | 0.140561 | 0.241473 | 0.185115 | 0.087860 |
| Grouping | 25 | 0.916671 | 1.694673 | 1.533117 | 0.943303 |
| Distinct | 5 | 0.169382 | 0.182196 | 0.204503 | 0.155370 |
| Top-K | 9 | 0.366590 | 1.378029 | 1.247633 | 0.757097 |
| Joins | 24 | 1.336568 | 3.309283 | 1.783722 | 1.257595 |
| Sets | 2 | 0.049966 | 0.076660 | 0.055281 | 0.029661 |
| Windows | 1 | 0.011902 | 0.067262 | 0.013631 | 0.014625 |
| Wide scans | 4 | 0.609209 | 0.000707 | 0.778960 | 0.434566 |
| TPC-H | 22 | 2.317072 | 3.530604 | 2.755190 | 1.971431 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237264 | 0.615208 | 0.473791 | 0.378893 |
| Filters | 10 | 0.148090 | 0.256486 | 0.191988 | 0.094318 |
| Grouping | 25 | 0.985722 | 1.777452 | 1.600028 | 1.010709 |
| Distinct | 5 | 0.172849 | 0.189307 | 0.207539 | 0.158307 |
| Top-K | 9 | 0.374724 | 1.401485 | 1.254491 | 0.763116 |
| Joins | 24 | 1.355947 | 3.345146 | 1.800961 | 1.273801 |
| Sets | 2 | 0.051530 | 0.079455 | 0.056588 | 0.031587 |
| Windows | 1 | 0.012634 | 0.068659 | 0.014286 | 0.015253 |
| Wide scans | 4 | 0.664570 | 0.064911 | 0.833012 | 0.490380 |
| TPC-H | 22 | 2.397651 | 3.645830 | 2.836093 | 2.046750 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014811 | 0.014575 | 0.014667 | 0.014519 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159312 | 0.157581 | 0.157006 | 0.157439 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000903 | 0.000897 | 0.000896 | 0.000892 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175026 | 0.173053 | 0.172569 | 0.172851 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037955 | 0.039501 | 0.037465 | 0.037471 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.585225 | 10.394905 | 8.394217 | 5.464047 | — | — | — |
| Other work inside `collect()` | 0.076557 | 0.188467 | 0.066719 | 0.060890 | — | — | — |
| Public `collect()` | 5.661782 | 10.583372 | 8.460936 | 5.524937 | 2.318495 | — | — |
| Arrow export | 0.232982 | 0.226507 | 0.228464 | 0.240519 | 0.214507 | — | — |
| Execution through Arrow | 5.894763 | 10.809879 | 8.689400 | 5.765457 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.932719 | 10.849380 | 8.726865 | 5.802927 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.107745 | 11.022433 | 8.899434 | 5.975778 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014811 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159312 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175026 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037955 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.585225 | — | — | — |
| Other work inside `collect()` | 0.076557 | — | — | — |
| Public `collect()` | 5.661782 | 2.318495 | — | — |
| Arrow export | 0.232982 | 0.214507 | — | — |
| Execution through Arrow | 5.894763 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.932719 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.107745 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.408519 | 0.332927 | 1.075592 | 29.6% |
| Direct joins, outer joins and fanout | 22 | 1.008625 | 0.429731 | 0.578894 | 15.9% |
| Grouping and DISTINCT | 30 | 1.200330 | 0.638792 | 0.561539 | 15.4% |
| Wide scans | 4 | 0.664570 | 0.204993 | 0.459577 | 12.6% |
| Repeated inputs and subqueries | 9 | 0.615701 | 0.192092 | 0.423609 | 11.6% |
| Lookups and filters | 19 | 0.385354 | 0.158682 | 0.226672 | 6.2% |
| Decimal and conditional reductions | 2 | 0.210731 | 0.032820 | 0.177911 | 4.9% |
| Top-K | 9 | 0.374724 | 0.263112 | 0.111612 | 3.1% |
| Sets | 2 | 0.051530 | 0.036130 | 0.015400 | 0.4% |
| Windows | 1 | 0.012634 | 0.004359 | 0.008275 | 0.2% |
| **All common answers** | 109 | 5.932719 | 2.293637 | 3.639081 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 34.71% | 0.003924 | 1.938426 | 0.019211 | 0.001793 | 1.963354 |
| Joins | 24 | 23.93% | 0.003377 | 1.336568 | 0.014457 | 0.001545 | 1.355947 |
| Grouping | 24 | 15.82% | 0.007892 | 0.883413 | 0.013641 | 0.046810 | 0.951756 |
| Wide scans | 4 | 10.91% | 0.004928 | 0.609209 | 0.004550 | 0.045883 | 0.664570 |
| Top-K | 9 | 6.56% | 0.001129 | 0.366590 | 0.006244 | 0.000761 | 0.374724 |
| Distinct | 5 | 3.03% | 0.000615 | 0.169382 | 0.002543 | 0.000309 | 0.172849 |
| Filters | 10 | 2.52% | 0.001466 | 0.140561 | 0.005435 | 0.000628 | 0.148090 |
| Lookups | 9 | 1.42% | 0.014186 | 0.079207 | 0.008791 | 0.135079 | 0.237264 |
| Sets | 2 | 0.89% | 0.000288 | 0.049966 | 0.001153 | 0.000123 | 0.051530 |
| Windows | 1 | 0.21% | 0.000150 | 0.011902 | 0.000531 | 0.000051 | 0.012634 |
| **All common answers** | 109 | 100.00% | 0.037955 | 5.585225 | 0.076557 | 0.232982 | 5.932719 |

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
| Standard (80) | 3.573263 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.963354 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.396102 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.963354 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.355947 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.951756 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.664570 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.374724 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237264 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172849 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.148090 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.051530 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012634 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.963354 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.104896 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.073463 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.857622 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.396102 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.295022 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.242260 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.389868 | 6.400982 | 0.011114 |
| Including session setup | 6.562767 | 6.576008 | 0.013241 |

**Drop** on the SQL-through-Arrow total.
